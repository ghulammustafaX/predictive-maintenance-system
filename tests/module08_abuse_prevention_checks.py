"""Offline database-backed authentication throttling and cleanup checks."""

from datetime import timedelta

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import event, select
from sqlalchemy.exc import OperationalError
from sqlalchemy.orm import Session

from module08_auth_security_checks import PASSWORD, google_identity, parallel, seed, service
from module08_session_checks import clock
from app import auth_controls
from app.config import Settings, settings
from app.models import AuditLog, EmailVerificationToken, PasswordResetToken, RevokedToken


def policy(monkeypatch, action, values):
    monkeypatch.setattr(settings, "AUTH_RATE_LIMITS", settings.AUTH_RATE_LIMITS | {action: values})


def login_attempt(client, email, **kwargs):
    return client.post("/api/auth/login", json={"email": email, "password": PASSWORD}, **kwargs)


def test_limits_account_and_ip_and_ignore_forwarded_headers(service, clock, monkeypatch):
    client, _, _, _ = service
    policy(monkeypatch, "login", (60, 3, 2, 20))
    with TestClient(client.app, client=("192.0.2.12", 8000)) as different:
        assert login_attempt(client, "One@example.com").status_code == 401
        assert login_attempt(different, "one@example.com").status_code == 401
        result = login_attempt(different, "ONE@example.com")
        assert result.status_code == 429 and result.headers["Retry-After"] == "60"
        assert login_attempt(client, "two@example.com").status_code == 401
        assert login_attempt(client, "three@example.com").status_code == 401
        result = login_attempt(client, "four@example.com", headers={
            "Forwarded": "for=192.0.2.99", "X-Forwarded-For": "192.0.2.99",
            "X-Real-IP": "192.0.2.99",
        })
        assert result.status_code == 429
        assert login_attempt(different, "four@example.com").status_code == 401
        clock(59)
        assert login_attempt(client, "one@example.com").headers["Retry-After"] == "1"
        clock(1)
        assert login_attempt(client, "one@example.com").status_code == 401


def test_concurrent_budget_has_one_winner_and_commits(service, clock, monkeypatch):
    client, engine, _, _ = service
    policy(monkeypatch, "login", (60, 1, 1, 10))
    assert parallel(lambda _: login_attempt(client, "unknown@example.com")) == [401, 429]
    with Session(engine) as db:
        keys = db.scalars(select(RevokedToken.jti)).all()
        assert len(keys) == 3 and all(key.startswith("limit:login:") for key in keys)
        assert all("unknown@example.com" not in key for key in keys)


def test_global_budget_covers_distinct_peers(service, clock, monkeypatch):
    client, _, _, _ = service
    policy(monkeypatch, "login", (60, 1, 1, 2))
    statuses = []
    for index in (1, 2, 3):
        with TestClient(client.app, client=(f"192.0.2.{index}", 8000)) as peer:
            statuses.append(login_attempt(peer, f"account{index}@example.com").status_code)
    assert statuses == [401, 401, 429]


@pytest.mark.parametrize(("action", "route", "payload", "expected"), [
    ("register", "/register", {"email": "new@example.com", "full_name": "New", "password": PASSWORD}, 201),
    ("google", "/google", {"id_token": "fixture"}, 200),
    ("forgot_password", "/forgot-password", {"email": "person@example.com"}, 200),
    ("reset_password", "/reset-password", {"token": "missing", "new_password": PASSWORD}, 400),
    ("resend_verification", "/resend-verification", {"email": "unknown@example.com"}, 200),
    ("verify_email", "/verify-email", {"token": "missing"}, 400),
    ("refresh", "/refresh", {"refresh_token": "invalid"}, 401),
])
def test_each_public_endpoint_limits_requests(service, clock, monkeypatch, action, route, payload, expected):
    client, _, _, identities = service
    identities["fixture"] = google_identity()
    policy(monkeypatch, action, (60, 1, 1, 10))
    assert client.post("/api/auth" + route, json=payload).status_code == expected
    second = client.post("/api/auth" + route, json=payload)
    assert second.status_code == 429 and second.headers["Retry-After"] == "60"


def test_recovery_response_and_email_flooding(service, clock, monkeypatch):
    client, engine, sent, _ = service
    seed(engine)
    policy(monkeypatch, "forgot_password", (300, 20, 1, 100))
    path = "/api/auth/forgot-password"
    found = client.post(path, json={"email": "person@example.com"})
    missing = client.post(path, json={"email": "missing@example.com"})
    assert (found.status_code, found.json()) == (missing.status_code, missing.json())
    assert client.post(path, json={"email": "PERSON@example.com"}).status_code == 429
    assert client.post(path, json={"email": "MISSING@example.com"}).status_code == 429
    assert len(sent["reset"]) == 1
    clock(300)
    assert client.post(path, json={"email": "person@example.com"}).status_code == 200
    assert len(sent["reset"]) == 2
    assert client.post("/api/auth/reset-password", json={
        "token": sent["reset"][0], "new_password": PASSWORD,
    }).status_code == 400


def test_validation_does_not_echo_recovery_secrets(service):
    client, *_ = service
    marker = "fixture-only-recovery-marker"
    reset = client.post("/api/auth/reset-password", json={"token": marker})
    assert reset.status_code == 422 and marker not in reset.text
    oversized = marker * 20
    verify = client.get("/api/auth/verify-email", params={"token": oversized})
    assert verify.status_code == 422 and marker not in verify.text


def test_bounded_cleanup_preserves_active_enforcement_and_audit(service, clock):
    _, engine, _, _ = service
    seed(engine)
    now = auth_controls.utc_datetime(clock(0))
    expired, future = now - timedelta(seconds=1), now + timedelta(seconds=60)
    with Session(engine) as db:
        db.add_all([
            RevokedToken(jti="expired-1", expires_at=expired),
            RevokedToken(jti="expired-2", expires_at=expired),
            RevokedToken(jti="family:active", expires_at=future),
            RevokedToken(jti="limit:active", expires_at=future),
            EmailVerificationToken(user_id="person", token="expired-verification", expires_at=expired),
            EmailVerificationToken(user_id="person", token="active-verification", expires_at=future),
            PasswordResetToken(user_id="person", token="expired-reset", expires_at=expired),
            PasswordResetToken(user_id="person", token="consumed-but-unexpired", expires_at=future, used=True),
            AuditLog(user_id="person", event="kept", detail=None),
        ])
        db.commit()
        assert auth_controls.cleanup_expired(db, now=now, batch=1) == {
            "revoked_tokens": 1, "email_verification_tokens": 1, "password_reset_tokens": 1,
        }
        db.commit()
        assert auth_controls.cleanup_expired(db, now=now, batch=1)["revoked_tokens"] == 1
        db.commit()
        assert all(value == 0 for value in auth_controls.cleanup_expired(db, now=now, batch=1).values())
        assert set(db.scalars(select(RevokedToken.jti)).all()) == {"family:active", "limit:active"}
        assert db.scalars(select(AuditLog.event)).all() == ["kept"]
        assert db.scalars(select(EmailVerificationToken.token)).all() == ["active-verification"]
        assert db.scalars(select(PasswordResetToken.token)).all() == ["consumed-but-unexpired"]


def test_limiter_database_failure_fails_closed_and_rolls_back(service, clock):
    client, engine, sent, _ = service
    seed(engine)

    def broken(conn, cursor, statement, parameters, context, executemany):
        if statement.startswith("INSERT INTO revoked_tokens"):
            raise OperationalError(statement, parameters, RuntimeError("private database detail"))

    event.listen(engine, "before_cursor_execute", broken)
    try:
        response = client.post("/api/auth/forgot-password", json={"email": "person@example.com"})
        assert response.status_code == 503 and "private database detail" not in response.text
        assert not sent
    finally:
        event.remove(engine, "before_cursor_execute", broken)

    with Session(engine) as db:
        assert db.scalars(select(RevokedToken.jti)).all() == []
    assert client.post("/api/auth/forgot-password", json={"email": "person@example.com"}).status_code == 200
    assert len(sent["reset"]) == 1


@pytest.mark.parametrize(("key", "value", "detail"), [
    ("FRONTEND_URL", "http://dashboard.example.com", "HTTPS FRONTEND_URL"),
    ("ALLOWED_ORIGINS", "*", "HTTPS origins"),
    ("FORWARDED_ALLOW_IPS", "*", "explicit IP"),
    ("FORWARDED_ALLOW_IPS", "0.0.0.0/0", "every forwarding peer"),
    ("SESSION_MAX_AGE_DAYS", "0", "lifetimes"),
    ("AUTH_RATE_LOGIN", "60,2,0,20", "AUTH_RATE_LOGIN"),
    ("APP_ENV", "prodution", "APP_ENV"),
])
def test_production_validation(monkeypatch, key, value, detail):
    env = {"APP_ENV": "production", "JWT_SECRET": "x" * 64,
           "FRONTEND_URL": "https://dashboard.example.com/auth",
           "ALLOWED_ORIGINS": "https://dashboard.example.com",
           "FORWARDED_ALLOW_IPS": "192.0.2.10"}
    for name, setting in (env | {key: value}).items():
        monkeypatch.setenv(name, setting)
    with pytest.raises(RuntimeError, match=detail):
        Settings()


def test_valid_production_configuration(monkeypatch):
    monkeypatch.setenv("APP_ENV", "production")
    monkeypatch.setenv("JWT_SECRET", "x" * 64)
    monkeypatch.setenv("FRONTEND_URL", "https://dashboard.example.com/auth")
    monkeypatch.setenv("ALLOWED_ORIGINS", "")
    monkeypatch.setenv("FORWARDED_ALLOW_IPS", "192.0.2.10")
    configured = Settings()
    assert configured.ALLOWED_ORIGINS == ["https://dashboard.example.com"]

def test_cleanup_command_rolls_back_all_tables_on_failure(service, clock, monkeypatch, capsys):
    import sys
    from sqlalchemy.orm import sessionmaker

    from app import database

    _, engine, _, _ = service
    expired = auth_controls.utc_datetime(clock(0) - 1)
    with Session(engine) as db:
        db.add(RevokedToken(jti="expired", expires_at=expired))
        db.commit()

    def broken(conn, cursor, statement, parameters, context, executemany):
        if statement.startswith("DELETE FROM email_verification_tokens"):
            raise OperationalError(statement, parameters, RuntimeError("private database detail"))

    monkeypatch.setattr(database, "SessionLocal", sessionmaker(bind=engine))
    monkeypatch.setattr(sys, "argv", ["auth_controls", "--batch", "1"])
    event.listen(engine, "before_cursor_execute", broken)
    try:
        assert auth_controls.main() == 1
    finally:
        event.remove(engine, "before_cursor_execute", broken)
    assert "private database detail" not in capsys.readouterr().out
    with Session(engine) as db:
        assert db.get(RevokedToken, "expired") is not None
    assert auth_controls.main() == 0
    with Session(engine) as db:
        assert db.get(RevokedToken, "expired") is None
