"""
Module 8 — Authentication & RBAC
Centralized settings, loaded from environment variables (.env), with
sane local-dev defaults so the API still boots without every var set.
"""

from __future__ import annotations

import ipaddress
import os
from urllib.parse import urlsplit

from dotenv import load_dotenv

load_dotenv()


def _env(key: str, default: str | None = None) -> str | None:
    return os.getenv(key, default)


# Values are window seconds, requests per peer, per account, and globally.
AUTH_RATE_DEFAULTS = {
    "login": (300, 30, 10, 1000),
    "register": (900, 10, 4, 300),
    "google": (300, 20, 8, 500),
    "forgot_password": (900, 15, 3, 300),
    "reset_password": (900, 25, 8, 500),
    "resend_verification": (900, 15, 3, 300),
    "verify_email": (900, 25, 8, 500),
    "refresh": (60, 90, 30, 1500),
}


def _rate_limits() -> dict[str, tuple[int, int, int, int]]:
    policies = {}
    for action, defaults in AUTH_RATE_DEFAULTS.items():
        key = "AUTH_RATE_" + action.upper()
        raw = _env(key)
        try:
            seconds, peer, account, total = (tuple(map(int, raw.split(","))) if raw else defaults)
            if not (1 <= seconds <= 86400 and 1 <= peer <= total <= 10000 and 1 <= account <= total):
                raise ValueError()
        except ValueError:
            raise RuntimeError(f"Invalid rate policy for {key}. Expected seconds,IP,account,total.") from None
        policies[action] = (seconds, peer, account, total)
    return policies


def _https_url(value: str, *, origin_only: bool = False) -> bool:
    try:
        url = urlsplit(value)
        return (url.scheme == "https" and bool(url.hostname) and "*" not in url.hostname and url.username is None
                and not url.query and not url.fragment and (url.port is None or url.port > 0)
                and (not origin_only or not url.path))
    except ValueError:
        return False


class Settings:
    def __init__(self) -> None:
        self.APP_ENV = (_env("APP_ENV", "development") or "").strip().lower()
        if self.APP_ENV not in {"development", "dev", "test", "testing", "production", "prod", "staging"}:
            raise RuntimeError("Unknown APP_ENV. Select development, test, staging, or production.")
        self.JWT_SECRET = _env("JWT_SECRET", "CHANGE_ME_IN_PRODUCTION") or ""
        placeholders = {"change_me_in_production", "generate_a_random_256_bit_hex_string_here"}
        if not self.JWT_SECRET.strip() or (
            self.APP_ENV in {"production", "prod", "staging"}
            and (len(self.JWT_SECRET.encode()) < 32 or self.JWT_SECRET.strip().lower() in placeholders)
        ):
            raise RuntimeError("Configure a non-placeholder JWT secret of at least 32 bytes in production.")

        self.ACCESS_TOKEN_EXPIRE_MINUTES = int(_env("ACCESS_TOKEN_EXPIRE_MINUTES", "30"))
        self.REFRESH_TOKEN_EXPIRE_DAYS = int(_env("REFRESH_TOKEN_EXPIRE_DAYS", "7"))
        self.SESSION_MAX_AGE_DAYS = int(_env("SESSION_MAX_AGE_DAYS", "7"))
        if not (1 <= self.ACCESS_TOKEN_EXPIRE_MINUTES <= 1440
                and 1 <= self.REFRESH_TOKEN_EXPIRE_DAYS <= 90
                and 1 <= self.SESSION_MAX_AGE_DAYS <= 90):
            raise RuntimeError("Authentication lifetimes are outside the supported range.")

        self.FRONTEND_URL = (_env("FRONTEND_URL", "http://localhost:3000") or "").rstrip("/")
        origins = _env("ALLOWED_ORIGINS")
        self.ALLOWED_ORIGINS = [item.strip() for item in origins.split(",") if item.strip()] if origins else []
        proxy_peers = (_env("FORWARDED_ALLOW_IPS", "") or "").split(",")
        for peer in filter(None, map(str.strip, proxy_peers)):
            try:
                network = ipaddress.ip_network(peer, strict=False)
            except ValueError:
                raise RuntimeError("FORWARDED_ALLOW_IPS must contain only explicit IP addresses or CIDRs.") from None
            if network.prefixlen == 0:
                raise RuntimeError("Trusting every forwarding peer is prohibited.")
        if self.APP_ENV in {"production", "prod", "staging"}:
            if not _https_url(self.FRONTEND_URL):
                raise RuntimeError("Production authentication requires an HTTPS FRONTEND_URL.")
            if not self.ALLOWED_ORIGINS:
                parsed = urlsplit(self.FRONTEND_URL)
                self.ALLOWED_ORIGINS = [f"{parsed.scheme}://{parsed.netloc}"]
            if not all(_https_url(origin, origin_only=True) for origin in self.ALLOWED_ORIGINS):
                raise RuntimeError("Production CORS requires explicit HTTPS origins.")
        elif not self.ALLOWED_ORIGINS:
            self.ALLOWED_ORIGINS = ["*"]
        self.AUTH_RATE_LIMITS = _rate_limits()

    # --- Database ---
    DATABASE_URL: str = _env(
        "DATABASE_URL",
        "postgresql+psycopg2://pms_user:pms_password@postgres:5432/pms_auth",
    )

    # --- JWT ---
    JWT_ALGORITHM: str = "HS256"

    # --- Password policy ---
    PASSWORD_MIN_LENGTH: int = int(_env("PASSWORD_MIN_LENGTH", "8"))

    # --- SMTP (registration confirmation + forgot-password emails) ---
    SMTP_HOST: str | None = _env("SMTP_HOST")
    SMTP_PORT: int = int(_env("SMTP_PORT", "587"))
    SMTP_USER: str | None = _env("SMTP_USER")
    SMTP_PASSWORD: str | None = _env("SMTP_PASSWORD")
    SMTP_FROM: str = _env("SMTP_FROM", "no-reply@predictive-maintenance.local")

    # --- Token TTLs for email-based flows ---
    EMAIL_VERIFICATION_TTL_HOURS: int = 24
    PASSWORD_RESET_TTL_MINUTES: int = 30

    # --- Google OAuth ---
    GOOGLE_CLIENT_ID: str | None = _env("GOOGLE_CLIENT_ID")


settings = Settings()

