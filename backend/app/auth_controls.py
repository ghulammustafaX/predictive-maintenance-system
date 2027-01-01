"""Shared authentication limits, family revocations, and expiry cleanup."""

from __future__ import annotations

import argparse
import hashlib
import hmac
import ipaddress
import math
import time
from dataclasses import dataclass
from datetime import datetime, timezone

from fastapi import HTTPException, Request
from sqlalchemy import delete, false, select, text, update
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import Session

from app.config import settings
from app.models import EmailVerificationToken, PasswordResetToken, RevokedToken


@dataclass(frozen=True)
class RatePolicy:
    seconds: int
    ip: int
    account: int
    total: int


def now_epoch() -> float:
    return time.time()


def utc_datetime(timestamp: float) -> datetime:
    return datetime.fromtimestamp(timestamp, timezone.utc).replace(tzinfo=None)


def family_marker(claims: dict) -> str:
    return "family:" + claims["family"]


def revoke_family(db: Session, claims: dict) -> None:
    db.add(RevokedToken(jti=family_marker(claims), expires_at=utc_datetime(claims["session_exp"])))


def cleanup_expired(db: Session, *, now: datetime, batch: int = 128) -> dict[str, int]:
    """Delete at most one batch per table, keeping all unexpired security markers."""
    if not 1 <= batch <= 1000:
        raise ValueError("Cleanup batch must be between 1 and 1000")
    counts = {}
    for model, key in (
        (RevokedToken, RevokedToken.jti),
        (EmailVerificationToken, EmailVerificationToken.id),
        (PasswordResetToken, PasswordResetToken.id),
    ):
        expired = select(key).where(model.expires_at <= now).order_by(model.expires_at, key).limit(batch)
        # Recheck the expiry on the delete, including after a conflicting writer.
        statement = delete(model).where(key.in_(expired), model.expires_at <= now)
        counts[model.__tablename__] = db.execute(statement.execution_options(synchronize_session=False)).rowcount
    return counts


def _rate_lock(db: Session) -> None:
    dialect = db.get_bind().dialect.name
    if dialect == "postgresql":
        db.execute(text("SELECT pg_advisory_xact_lock(80702)"))
    elif dialect == "sqlite":
        db.execute(update(RevokedToken).where(false()).values(expires_at=RevokedToken.expires_at))
    else:
        raise HTTPException(503, detail="Authentication temporarily unavailable.")


def _peer(request: Request) -> str:
    try:
        ip = ipaddress.ip_address(request.client.host if request.client else "")
    except ValueError:
        return "unknown"
    if isinstance(ip, ipaddress.IPv6Address):
        if ip.ipv4_mapped:
            return str(ip.ipv4_mapped)
        return str(ipaddress.IPv6Network((ip, 64), strict=False))
    return str(ip)


def _available_slot(db: Session, prefix: str, ceiling: int) -> int | None:
    """Find the first unused contiguous slot with bounded primary-key lookups."""
    if db.get(RevokedToken, prefix + "0") is None:
        return 0
    if ceiling == 1 or db.get(RevokedToken, prefix + str(ceiling - 1)) is not None:
        return None
    low, high = 1, ceiling - 1
    while low < high:
        middle = (low + high) // 2
        if db.get(RevokedToken, prefix + str(middle)) is None:
            high = middle
        else:
            low = middle + 1
    return low


def enforce_limit(
    db: Session, request: Request, action: str, account: str | None = None,
    *, account_only: bool = False,
) -> None:
    """Reserve fixed-window limits before credential or email handling."""
    policy = RatePolicy(*settings.AUTH_RATE_LIMITS[action])
    try:
        _rate_lock(db)
        now = now_epoch()
        window = int(now) // policy.seconds
        end = (window + 1) * policy.seconds
        expiry = utc_datetime(end)
        scopes = []
        if not account_only:
            scopes.extend([("total", "", policy.total), ("ip", _peer(request), policy.ip)])
        if account is not None:
            scopes.append(("account", account.strip().casefold(), policy.account))

        reservations = []
        for scope, identity, ceiling in scopes:
            digest = hmac.digest(settings.JWT_SECRET.encode(), identity.encode(), hashlib.sha256).hex()
            prefix = f"limit:{action}:{policy.seconds}:{window}:{scope}:{digest}:"
            slot = _available_slot(db, prefix, ceiling)
            if slot is None:
                db.commit()
                retry = max(1, math.ceil(end - now))
                raise HTTPException(429, detail="Too many requests. Try again later.",
                                    headers={"Retry-After": str(retry)})
            reservations.append(RevokedToken(jti=prefix + str(slot), expires_at=expiry))
        cleanup_expired(db, now=utc_datetime(now))
        db.add_all(reservations)
        db.commit()
    except SQLAlchemyError:
        try:
            db.rollback()
        except SQLAlchemyError:
            pass
        raise HTTPException(503, detail="Authentication temporarily unavailable.") from None


def main() -> int:
    from app.database import SessionLocal

    parser = argparse.ArgumentParser(description="Delete one bounded batch of expired authentication records.")
    parser.add_argument("--batch", type=int, default=250, choices=range(1, 1001), metavar="1-1000")
    options = parser.parse_args()
    try:
        with SessionLocal.begin() as db:
            counts = cleanup_expired(db, now=utc_datetime(now_epoch()), batch=options.batch)
    except SQLAlchemyError:
        print("Authentication cleanup failed. The transaction was rolled back.")
        return 1
    for table, count in counts.items():
        print(f"{table}: {count} expired records removed")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())