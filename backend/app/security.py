"""
Module 8 — Authentication & RBAC
Sub-modules: Password Security, Token Refresh & Expiry (token creation
side; verification lives in rbac.py).
"""

from __future__ import annotations

import hmac
import re
import uuid
from datetime import datetime, timedelta, timezone
from functools import lru_cache

import jwt
from passlib.context import CryptContext

from app.config import settings

pwd_context = CryptContext(schemes=["bcrypt"], deprecated="auto")

PASSWORD_RULES_DESCRIPTION = (
    f"Password must be at least {settings.PASSWORD_MIN_LENGTH} characters long and "
    "include at least one uppercase letter, one lowercase letter, one digit, "
    "and one special character."
)


class WeakPasswordError(ValueError):
    pass


def validate_password_strength(password: str) -> None:
    """Sub-module: Password Security — enforces a minimum-strength rule
    at registration (and at password change/reset)."""
    if len(password.encode("utf-8")) > 72 or "\x00" in password:
        raise WeakPasswordError("Password must fit within 72 UTF-8 bytes and contain no NUL characters.")
    if len(password) < settings.PASSWORD_MIN_LENGTH:
        raise WeakPasswordError(
            f"Password must be at least {settings.PASSWORD_MIN_LENGTH} characters long."
        )
    if not re.search(r"[A-Z]", password):
        raise WeakPasswordError("Password must include at least one uppercase letter.")
    if not re.search(r"[a-z]", password):
        raise WeakPasswordError("Password must include at least one lowercase letter.")
    if not re.search(r"\d", password):
        raise WeakPasswordError("Password must include at least one digit.")
    if not re.search(r"[^A-Za-z0-9]", password):
        raise WeakPasswordError("Password must include at least one special character.")


def hash_password(password: str) -> str:
    return pwd_context.hash(password)


@lru_cache(maxsize=1)
def dummy_password_hash() -> str:
    """Run bcrypt for unknown and Google-only accounts as well."""
    return hash_password(uuid.uuid4().hex)


def verify_password(plain_password: str, hashed_password: str) -> bool:
    if len(plain_password.encode("utf-8")) > 72 or "\x00" in plain_password:
        return False
    return pwd_context.verify(plain_password, hashed_password)


def credential_stamp(subject: str, password_hash: str | None) -> str:
    """Bind a signed session to the current local password without storing new state."""
    data = f"pms-session-v1\0{subject}\0{password_hash or ''}".encode()
    return hmac.digest(settings.JWT_SECRET.encode(), data, "sha256").hex()


def token_now() -> datetime:
    return datetime.now(timezone.utc)


def new_session_family() -> tuple[str, int]:
    absolute_end = token_now() + timedelta(days=settings.SESSION_MAX_AGE_DAYS)
    return uuid.uuid4().hex, int(absolute_end.timestamp())


def _create_token(
    subject: str, role: str, expires_delta: timedelta, token_type: str,
    password_hash: str | None, family: tuple[str, int] | None,
) -> tuple[str, str]:
    family_id, absolute_end = family if family is not None else new_session_family()
    jti = str(uuid.uuid4())
    now = token_now()
    payload = {
        "sub": subject,
        "role": role,
        "type": token_type,
        "jti": jti,
        "credential": credential_stamp(subject, password_hash),
        "family": family_id,
        "session_exp": absolute_end,
        "iat": int(now.timestamp()),
        "exp": min(int((now + expires_delta).timestamp()), absolute_end),
    }
    token = jwt.encode(payload, settings.JWT_SECRET, algorithm=settings.JWT_ALGORITHM)
    return token, jti


def create_access_token(
    user_id: str, role: str, password_hash: str | None = None, *, family: tuple[str, int] | None = None,
) -> tuple[str, str]:
    return _create_token(
        user_id, role, timedelta(minutes=settings.ACCESS_TOKEN_EXPIRE_MINUTES),
        "access", password_hash, family,
    )


def create_refresh_token(
    user_id: str, role: str, password_hash: str | None = None, *, family: tuple[str, int] | None = None,
) -> tuple[str, str]:
    return _create_token(
        user_id, role, timedelta(days=settings.REFRESH_TOKEN_EXPIRE_DAYS),
        "refresh", password_hash, family,
    )


def decode_token(token: str) -> dict:
    """Verify token type, integrity, and the absolute family deadline."""
    claims = jwt.decode(
        token, settings.JWT_SECRET, algorithms=[settings.JWT_ALGORITHM],
        options={"require": ["sub", "jti", "iat", "exp", "type", "credential", "family", "session_exp"]},
    )
    if (any(not isinstance(claims[key], str) or not claims[key]
            for key in ("sub", "jti", "credential", "family"))
            or not re.fullmatch(r"[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}", claims["jti"])
            or not re.fullmatch(r"[0-9a-f]{64}", claims["credential"])
            or not re.fullmatch(r"[0-9a-f]{32}", claims["family"])
            or claims["type"] not in ("access", "refresh")
            or type(claims["session_exp"]) is not int or type(claims["exp"]) is not int
            or claims["exp"] > claims["session_exp"]):
        raise jwt.InvalidTokenError("Invalid session claims")
    return claims


def generate_opaque_token() -> str:
    """For email verification / password reset links — not a JWT, just
    a high-entropy random string, since these are single-use and looked
    up directly in the DB rather than self-verifying."""
    return uuid.uuid4().hex + uuid.uuid4().hex
