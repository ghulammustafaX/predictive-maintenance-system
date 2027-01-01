"""Offline security regressions against real PMS authentication and role dependencies."""

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from secrets import token_hex
from threading import Barrier

import jwt
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from google.oauth2 import id_token
from passlib.context import CryptContext
from sqlalchemy import create_engine, select
from sqlalchemy.orm import Session

from module07_detection_checks import IDENTITY  # Shares the backend import setup.
from app import security
from app.config import Settings, settings
from app.database import Base, get_db
from app.models import AuditLog, AuthProvider, PasswordResetToken, User, UserRole
from app.routers import alerts, anomalies, auth

PASSWORD = "Original-Test1!"
REPLACEMENT = "Replacement-Test2!"


@pytest.fixture
def service(tmp_path, monkeypatch):
    engine = create_engine(f"sqlite:///{(tmp_path / 'auth.db').as_posix()}")
    Base.metadata.create_all(engine)
    monkeypatch.setattr(settings, "JWT_SECRET", token_hex(32))
    monkeypatch.setattr(settings, "GOOGLE_CLIENT_ID", "test-client")
    monkeypatch.setattr(security, "pwd_context", CryptContext(schemes=["bcrypt"], bcrypt__default_rounds=4))
    sent = {}
    monkeypatch.setattr(auth, "send_verification_email",
                        lambda email, name, token: sent.setdefault("verify", []).append(token))
    monkeypatch.setattr(auth, "send_password_reset_email",
                        lambda email, name, token: sent.setdefault("reset", []).append(token))
    identities = {}
    monkeypatch.setattr(id_token, "verify_oauth2_token", lambda token, request, audience: identities[token])
    app = FastAPI()
    for router in (auth.router, anomalies.router, alerts.router):
        app.include_router(router)

    def local_session():
        with Session(engine) as db:
            yield db

    app.dependency_overrides[get_db] = local_session
    with TestClient(app) as client:
        yield client, engine, sent, identities
    engine.dispose()


def headers(token):
    return {"Authorization": "Bearer " + token}


def seed(engine, name="person", role=UserRole.VIEWER, *, active=True, provider=AuthProvider.LOCAL):
    with Session(engine) as db:
        db.add(User(
            id=name, email=name + "@example.com", full_name=name, role=role,
            is_active=active, is_verified=True, auth_provider=provider,
            google_id=name if provider != AuthProvider.LOCAL else None,
            hashed_password=None if provider == AuthProvider.GOOGLE else security.hash_password(PASSWORD),
            created_at=datetime.now(timezone.utc).replace(tzinfo=None),
        ))
        db.commit()
    return name


def login(client, name="person", password=PASSWORD):
    return client.post("/api/auth/login", json={"email": name + "@example.com", "password": password})


def google_identity(subject="google-person", email="person@example.com", **changes):
    return {"iss": "https://accounts.google.com", "aud": "test-client", "sub": subject,
            "email": email, "email_verified": True, "name": "Test User", **changes}


def google(client, token):
    return client.post("/api/auth/google", json={"id_token": token})


def credentials(engine, user_id):
    with Session(engine) as db:
        user = db.get(User, user_id)
        return headers(security.create_access_token(user.id, user.role.value, user.hashed_password)[0])


def test_local_registration_verification_login_and_audit(service):
    client, engine, sent, _ = service
    data = {"email": "Person@example.com", "full_name": "Person", "password": PASSWORD, "role": "admin"}
    registered = client.post("/api/auth/register", json=data)
    assert registered.status_code == 201 and registered.json()["role"] == "viewer"
    assert client.post("/api/auth/register", json=data | {"email": "PERSON@example.com"}).status_code == 409
    assert login(client).status_code == 403
    token, = sent["verify"]
    assert client.post("/api/auth/verify-email", json={"token": token}).status_code == 200
    assert client.get("/api/auth/verify-email", params={"token": token}).status_code == 400
    assert login(client, password=REPLACEMENT).status_code == 401
    pair = login(client).json()
    assert client.get("/api/auth/me", headers=headers(pair["access_token"])).status_code == 200
    with Session(engine) as db:
        audit = db.scalars(select(AuditLog)).all()
        assert {row.event for row in audit} == {"register", "email_verified", "login_failed", "login_success"}
        rendered = str([(row.event, row.detail, row.user_id) for row in audit])
        assert all(secret not in rendered for secret in [PASSWORD, token, *pair.values()] if secret != "bearer")


def test_google_creation_subject_based_login_and_conflict(service):
    client, engine, _, identities = service
    identities["first"] = google_identity()
    identities["changed-email"] = google_identity(email="other@example.com")
    identities["different-subject"] = google_identity(subject="different")
    first = google(client, "first")
    assert first.status_code == 200
    original = client.get("/api/auth/me", headers=headers(first.json()["access_token"])).json()
    assert original["auth_provider"] == "google" and original["is_verified"]
    moved = google(client, "changed-email")
    assert moved.status_code == 200
    assert client.get("/api/auth/me", headers=headers(moved.json()["access_token"])).json()["id"] == original["id"]
    assert google(client, "different-subject").status_code == 409
    with Session(engine) as db:
        user, = db.scalars(select(User)).all()
        assert user.google_id == "google-person" and user.email == "person@example.com"


@pytest.mark.parametrize("claim,value", [
    ("email_verified", False), ("email_verified", "true"), ("aud", "another-client"),
    ("iss", "https://example.com"), ("sub", ""), ("email", "invalid"),
])
def test_google_claim_validation(service, claim, value):
    client, engine, _, identities = service
    identities["bad"] = google_identity() | {claim: value}
    rejected = google(client, "bad")
    assert rejected.status_code == 401
    with Session(engine) as db:
        assert db.scalars(select(User)).all() == []


def test_local_account_requires_explicit_google_link(service):
    client, engine, _, identities = service
    seed(engine)
    identities.update(first=google_identity(), other=google_identity(subject="other"))
    assert google(client, "first").status_code == 409
    session = credentials(engine, "person")
    data = {"id_token": "first", "current_password": PASSWORD}
    assert client.post("/api/auth/google/link", json=data).status_code == 401
    assert client.post("/api/auth/google/link", headers=session, json=data | {
        "current_password": REPLACEMENT,
    }).status_code == 403
    assert client.post("/api/auth/google/link", headers=session, json=data).status_code == 200
    assert client.post("/api/auth/google/link", headers=session, json=data | {"id_token": "other"}).status_code == 409
    assert google(client, "first").status_code == 200
    assert google(client, "other").status_code == 409
    with Session(engine) as db:
        linked, = db.scalars(select(AuditLog).where(AuditLog.event == "google_account_linked")).all()
        assert linked.user_id == "person" and linked.detail is None


@pytest.mark.parametrize("provider", [AuthProvider.LOCAL, AuthProvider.BOTH])
def test_set_password_cannot_overwrite_existing_password(service, provider):
    client, engine, _, _ = service
    seed(engine, provider=provider)
    result = client.post("/api/auth/set-password", headers=credentials(engine, "person"),
                         json={"new_password": REPLACEMENT})
    assert result.status_code == 400
    assert login(client).status_code == 200


def test_google_first_password_invalidates_old_sessions(service):
    client, engine, _, _ = service
    seed(engine, provider=AuthProvider.GOOGLE)
    session = credentials(engine, "person")
    assert client.post("/api/auth/set-password", headers=session, json={"new_password": REPLACEMENT}).status_code == 200
    assert client.get("/api/auth/me", headers=session).status_code == 401
    assert login(client, password=REPLACEMENT).status_code == 200


def test_password_change_checks_current_password_and_invalidates_tokens(service):
    client, engine, _, _ = service
    seed(engine)
    tokens = login(client).json()
    session = headers(tokens["access_token"])
    payload = {"current_password": PASSWORD, "new_password": REPLACEMENT}
    assert client.post("/api/auth/change-password", headers=session,
                       json=payload | {"current_password": REPLACEMENT}).status_code == 400
    assert client.post("/api/auth/change-password", headers=session, json=payload).status_code == 200
    assert client.get("/api/auth/me", headers=session).status_code == 401
    assert client.post("/api/auth/refresh", json={"refresh_token": tokens["refresh_token"]}).status_code == 401
    assert login(client, password=REPLACEMENT).status_code == 200


def test_reset_expiry_one_use_and_generic_recovery(service):
    client, engine, sent, _ = service
    seed(engine)
    tokens = login(client).json()
    request = "/api/auth/forgot-password"
    assert client.post(request, json={"email": "person@example.com"}).json() == client.post(
        request, json={"email": "unknown@example.com"},
    ).json()
    first, = sent["reset"]
    with Session(engine) as db:
        record, = db.scalars(select(PasswordResetToken)).all()
        assert record.token != first
        record.expires_at = datetime.now(timezone.utc).replace(tzinfo=None) - timedelta(minutes=5)
        db.commit()
    reset = "/api/auth/reset-password"
    data = {"token": first, "new_password": REPLACEMENT}
    assert client.post(reset, json=data).status_code == 400
    client.post(request, json={"email": "person@example.com"})
    previous = sent["reset"][-1]
    client.post(request, json={"email": "person@example.com"})
    assert client.post(reset, json=data | {"token": previous}).status_code == 400
    data["token"] = sent["reset"][-1]
    assert client.post(reset, json=data).status_code == 200
    assert client.post(reset, json=data).status_code == 400
    assert client.get("/api/auth/me", headers=headers(tokens["access_token"])).status_code == 401
    assert client.post("/api/auth/refresh", json={"refresh_token": tokens["refresh_token"]}).status_code == 401


def test_token_separation_logout_and_refresh_rotation(service):
    client, engine, _, _ = service
    seed(engine)
    tokens = login(client).json()
    assert client.get("/api/auth/me", headers=headers(tokens["refresh_token"])).status_code == 401
    assert client.post("/api/auth/refresh", json={"refresh_token": tokens["access_token"]}).status_code == 401
    payload = {"refresh_token": tokens["refresh_token"]}
    rotated = client.post("/api/auth/refresh", json=payload).json()
    assert client.post("/api/auth/refresh", json=payload).status_code == 401
    assert client.get("/api/auth/me", headers=headers(rotated["access_token"])).status_code == 401
    rotated = login(client).json()
    assert client.post("/api/auth/logout", headers=headers(rotated["access_token"]),
                       json={"refresh_token": rotated["refresh_token"]}).status_code == 200
    assert client.get("/api/auth/me", headers=headers(rotated["access_token"])).status_code == 401
    assert client.post("/api/auth/refresh", json={"refresh_token": rotated["refresh_token"]}).status_code == 401


@pytest.mark.parametrize("missing", ["sub", "jti", "exp", "iat", "credential", "type"])
def test_required_pms_jwt_claims(service, missing):
    client, engine, _, _ = service
    seed(engine)
    claims = security.decode_token(login(client).json()["access_token"])
    claims.pop(missing)
    token = jwt.encode(claims, settings.JWT_SECRET, algorithm=settings.JWT_ALGORITHM)
    assert client.get("/api/auth/me", headers=headers(token)).status_code == 401


def test_disabled_account_paths(service):
    client, engine, _, identities = service
    seed(engine, active=False, provider=AuthProvider.BOTH)
    identities["disabled"] = google_identity(subject="person")
    assert google(client, "disabled").status_code == 403
    assert login(client).status_code == 403
    assert client.get("/api/auth/me", headers=credentials(engine, "person")).status_code == 401


def parallel(call):
    gate = Barrier(2, timeout=10)

    def run(number):
        gate.wait()
        return call(number).status_code

    with ThreadPoolExecutor(max_workers=2) as pool:
        return sorted(pool.map(run, range(2)))


def test_concurrent_google_registration(service):
    client, engine, _, identities = service
    identities["same"] = google_identity()
    assert parallel(lambda _: google(client, "same")) == [200, 200]
    with Session(engine) as db:
        assert len(db.scalars(select(User)).all()) == 1


def test_concurrent_refresh_and_reset_are_single_use(service):
    client, engine, sent, _ = service
    seed(engine)
    tokens = login(client).json()
    assert parallel(lambda _: client.post("/api/auth/refresh", json={
        "refresh_token": tokens["refresh_token"],
    })) == [200, 401]
    assert parallel(lambda _: client.post("/api/auth/forgot-password", json={
        "email": "person@example.com",
    })) == [200, 200]
    with Session(engine) as db:
        remaining, = db.scalars(select(PasswordResetToken).where(PasswordResetToken.used.is_(False))).all()
        active_link = next(token for token in sent["reset"] if auth._token_digest(token) == remaining.token)
    assert parallel(lambda _: client.post("/api/auth/reset-password", json={
        "token": active_link, "new_password": REPLACEMENT,
    })) == [200, 400]


@pytest.mark.parametrize("role", list(UserRole))
def test_real_roles_across_auth_anomaly_and_alert_routes(service, role):
    client, engine, _, _ = service
    seed(engine, role=role)
    session = credentials(engine, "person")
    target = dict(zip(("dataset_id", "unit_id", "run_id"), IDENTITY))
    assert client.get("/api/anomalies", params=target, headers=session).status_code == 200
    assert client.get("/api/alerts", headers=session).status_code == 200
    assert client.get("/api/auth/audit", headers=session).status_code == (200 if role == UserRole.ADMIN else 403)
    writer = role in (UserRole.ADMIN, UserRole.MAINTENANCE_ENGINEER)
    assert client.post("/api/alerts/missing/acknowledge", json={}, headers=session).status_code == (404 if writer else 403)
    assert client.post("/api/alerts/missing/resolve", json={}, headers=session).status_code == (
        404 if role == UserRole.ADMIN else 403
    )
    change = client.patch("/api/auth/users/person/role", headers=session, json={"role": "admin"})
    assert change.status_code == (400 if role == UserRole.ADMIN else 403)


def test_old_tokens_follow_role_changes_and_active_admin_survives(service):
    client, engine, _, _ = service
    seed(engine, "first", UserRole.ADMIN)
    seed(engine, "second", UserRole.ADMIN)
    sessions = [credentials(engine, "first"), credentials(engine, "second")]
    names = ["first", "second"]
    assert parallel(lambda i: client.patch(f"/api/auth/users/{names[1-i]}/role",
                                            headers=sessions[i], json={"role": "viewer"})) == [200, 403]
    assert sorted(client.get("/api/auth/audit", headers=session).status_code for session in sessions) == [200, 403]
    with Session(engine) as db:
        assert len(db.scalars(select(User).where(User.role == UserRole.ADMIN)).all()) == 1
        event, = db.scalars(select(AuditLog).where(AuditLog.event == "role_changed")).all()
        assert db.get(User, event.user_id).role == UserRole.ADMIN


def test_unauthenticated_and_expired_requests(service, monkeypatch):
    client, engine, _, _ = service
    seed(engine)
    with monkeypatch.context() as patch:
        patch.setattr(settings, "ACCESS_TOKEN_EXPIRE_MINUTES", -1)
        expired = credentials(engine, "person")
    assert client.get("/api/alerts").status_code == 401
    assert client.get("/api/alerts", headers=expired).status_code == 401


@pytest.mark.parametrize("secret", [None, "", "generate_a_random_256_bit_hex_string_here", "too short"])
def test_production_requires_real_secret(monkeypatch, secret):
    monkeypatch.setenv("APP_ENV", "production")
    if secret is None:
        monkeypatch.delenv("JWT_SECRET", raising=False)
    else:
        monkeypatch.setenv("JWT_SECRET", secret)
    with pytest.raises(RuntimeError, match="JWT secret"):
        Settings()

def test_invalid_signature_algorithm_is_rejected(service):
    client, engine, _, _ = service
    seed(engine)
    claims = security.decode_token(login(client).json()["access_token"])
    other_algorithm = jwt.encode(claims, token_hex(48), algorithm="HS384")
    wrong_key = jwt.encode(claims, token_hex(32), algorithm=settings.JWT_ALGORITHM)
    for token in (other_algorithm, wrong_key):
        assert client.get("/api/auth/me", headers=headers(token)).status_code == 401


def test_google_verifier_failure_has_generic_response(service, monkeypatch):
    client, _, _, _ = service

    def rejected(*_):
        raise ValueError("external verifier detail")

    monkeypatch.setattr(id_token, "verify_oauth2_token", rejected)
    result = google(client, "unused")
    assert result.status_code == 401
    assert result.json() == {"detail": "Invalid Google identity."}


def test_missing_smtp_does_not_log_recovery_links(monkeypatch, caplog):
    from app.email_utils import send_password_reset_email, send_verification_email

    monkeypatch.setattr(settings, "SMTP_HOST", None)
    marker = token_hex(16)
    send_password_reset_email("person@example.com", "Person", marker)
    send_verification_email("person@example.com", "Person", marker)
    assert len(caplog.records) == 2
    assert marker not in caplog.text
    assert "person@example.com" not in caplog.text


def test_password_change_rolls_back_when_audit_write_fails(service):
    from sqlalchemy import event
    from sqlalchemy.exc import OperationalError

    client, engine, _, _ = service
    seed(engine)
    session = credentials(engine, "person")

    def fail_audit(conn, cursor, statement, parameters, context, executemany):
        if statement.startswith("INSERT INTO audit_logs"):
            raise OperationalError(statement, parameters, RuntimeError("synthetic audit failure"))

    event.listen(engine, "before_cursor_execute", fail_audit)
    try:
        with pytest.raises(OperationalError):
            client.post("/api/auth/change-password", headers=session, json={
                "current_password": PASSWORD, "new_password": REPLACEMENT,
            })
    finally:
        event.remove(engine, "before_cursor_execute", fail_audit)
    assert client.get("/api/auth/me", headers=session).status_code == 200
    assert login(client).status_code == 200


def test_smtp_uses_certificate_verified_starttls(monkeypatch):
    from unittest.mock import MagicMock

    from app import email_utils

    server = MagicMock()
    transport = MagicMock()
    transport.return_value.__enter__.return_value = server
    monkeypatch.setattr(settings, "SMTP_HOST", "smtp.example.invalid")
    monkeypatch.setattr(settings, "SMTP_USER", "fixture")
    monkeypatch.setattr(settings, "SMTP_PASSWORD", token_hex(16))
    monkeypatch.setattr(email_utils.smtplib, "SMTP", transport)
    email_utils.send_password_reset_email("person@example.com", "Person", token_hex(16))
    context = server.starttls.call_args.kwargs["context"]
    assert context.check_hostname and context.verify_mode == email_utils.ssl.CERT_REQUIRED
    assert [call[0] for call in server.method_calls] == ["starttls", "login", "sendmail"]
