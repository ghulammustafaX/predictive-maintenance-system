"""Authentication, credential lifecycle, audit logging and account management."""

from __future__ import annotations

import hashlib
import hmac
import json
import re
from typing import Annotated
from datetime import datetime, timedelta, timezone

import jwt
from fastapi import APIRouter, BackgroundTasks, Depends, HTTPException, Path, Query, Request, Response, status
from fastapi.exceptions import RequestValidationError
from fastapi.routing import APIRoute
from pydantic import validate_email
from sqlalchemy import false, func, or_, select, text, update
from sqlalchemy.exc import IntegrityError, SQLAlchemyError
from sqlalchemy.orm import Session

from app.auth_controls import enforce_limit, family_marker, revoke_family
from app.config import settings
from app.database import get_db
from app.email_utils import send_password_reset_email, send_verification_email
from app.models import (
    AuditLog, AuthProvider, EmailVerificationToken,
    PasswordResetToken, RevokedToken, User, UserRole,
)
from app.rbac import get_current_user, oauth2_scheme, require_role
from app.schemas import (
    AuthConfigResponse, ChangePasswordRequest, ForgotPasswordRequest,
    GoogleLinkRequest, GoogleLoginRequest, LoginRequest, MessageResponse,
    RefreshRequest, ResetPasswordRequest, SetPasswordRequest,
    TokenPair, UserOut, UserRegister, UserListOut, UpdateRoleRequest, VerifyEmailRequest,
)
from app.security import (
    WeakPasswordError, create_access_token, create_refresh_token, decode_token,
    credential_stamp, dummy_password_hash, generate_opaque_token, hash_password, new_session_family, token_now,
    validate_password_strength, verify_password,
)

class AuthRoute(APIRoute):
    def get_route_handler(self):
        handler = super().get_route_handler()

        async def handle(request: Request):
            try:
                return await handler(request)
            except RequestValidationError as exc:
                # Validation input can include an entire credential-bearing body.
                errors = [
                    {"loc": error["loc"], "type": error["type"], "msg": "Invalid authentication input."}
                    for error in exc.errors()
                ]
                raise HTTPException(422, detail=errors) from None

        return handle


router = APIRouter(prefix="/api/auth", tags=["auth"], route_class=AuthRoute)


# ---------------------------------------------------------------------------
# Internal helpers
# ---------------------------------------------------------------------------

def _log_event(
    db: Session,
    event: str,
    user_id: str | None,
    request: Request,
    detail: str | None = None,
) -> None:
    db.add(AuditLog(
        user_id=user_id,
        event=event,
        detail=detail,
        ip_address=request.client.host if request.client else None,
    ))
    db.commit()


def _now() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


def _email_user(db: Session, email: str) -> User | None:
    # Legacy rows may predate normalization. Ambiguous addresses fail closed.
    users = db.scalars(select(User).where(func.lower(User.email) == email).limit(2)).all()
    return users[0] if len(users) == 1 else None


def _locked_user(db: Session, user_id: str) -> User | None:
    if db.get_bind().dialect.name == "sqlite":
        db.execute(update(User).where(User.id == user_id).values(is_active=User.is_active))
    return db.get(User, user_id, populate_existing=True, with_for_update=True)


def _recheck_session(db: Session, user: User, token: str) -> User:
    current = _locked_user(db, user.id)
    if current is None or not current.is_active:
        raise HTTPException(401, detail="Session is no longer active.")
    try:
        claims = decode_token(token)
    except jwt.PyJWTError:
        raise HTTPException(401, detail="Session is no longer active.") from None
    if (not hmac.compare_digest(claims["credential"], credential_stamp(current.id, current.hashed_password))
            or db.get(RevokedToken, claims["jti"])
            or db.get(RevokedToken, family_marker(claims))):
        raise HTTPException(401, detail="Session is no longer active.")
    return current


def _token_digest(token: str) -> str:
    return hashlib.sha256(token.encode()).hexdigest()


def _revoke(db: Session, claims: dict) -> None:
    db.add(RevokedToken(jti=claims["jti"], expires_at=datetime.fromtimestamp(
        claims["exp"], timezone.utc,
    ).replace(tzinfo=None)))


def _issue_tokens(user: User, family: tuple[str, int] | None = None) -> TokenPair:
    family = family if family is not None else new_session_family()
    access_token, _ = create_access_token(user.id, user.role.value, user.hashed_password, family=family)
    refresh_token, _ = create_refresh_token(user.id, user.role.value, user.hashed_password, family=family)
    return TokenPair(access_token=access_token, refresh_token=refresh_token)


# ---------------------------------------------------------------------------
# Public configuration
# ---------------------------------------------------------------------------

@router.get("/config", response_model=AuthConfigResponse)
def get_auth_config():
    """Returns public auth configuration so the frontend doesn't need to
    hardcode values like the Google Client ID."""
    return AuthConfigResponse(google_client_id=settings.GOOGLE_CLIENT_ID)


# ---------------------------------------------------------------------------
# Google Sign-In  (handles registration, login, and account linking)
# ---------------------------------------------------------------------------

def _google_identity(token: str) -> tuple[str, str, str]:
    if not settings.GOOGLE_CLIENT_ID:
        raise HTTPException(503, detail="Google Sign-In is not configured on this server.")
    from google.auth.exceptions import GoogleAuthError, TransportError
    from google.auth.transport.requests import Request as GoogleRequest
    from google.oauth2.id_token import verify_oauth2_token

    try:
        info = verify_oauth2_token(token, GoogleRequest(), settings.GOOGLE_CLIENT_ID)
        if (info.get("iss") not in ("accounts.google.com", "https://accounts.google.com")
                or info.get("aud") != settings.GOOGLE_CLIENT_ID or info.get("email_verified") is not True):
            raise ValueError("Invalid Google identity claims")
        subject = info.get("sub")
        if not isinstance(subject, str) or not subject.strip() or len(subject) > 255:
            raise ValueError("Invalid Google subject")
        _, email = validate_email(info["email"])
    except TransportError:
        raise HTTPException(503, detail="Google Sign-In is temporarily unavailable.") from None
    except (GoogleAuthError, ValueError, KeyError, TypeError):
        raise HTTPException(401, detail="Invalid Google identity.") from None
    name = info.get("name")
    return subject, email.lower(), name[:120] if isinstance(name, str) and name.strip() else email.split("@")[0][:120]


def _checked_google_login(db: Session, user: User, request: Request) -> TokenPair:
    if not user.is_active:
        _log_event(db, "google_login_failed", user.id, request, "disabled account")
        raise HTTPException(403, detail="Account is disabled.")
    tokens = _issue_tokens(user)
    _log_event(db, "google_login", user.id, request)
    return tokens


@router.post("/google", response_model=TokenPair)
def google_login(payload: GoogleLoginRequest, request: Request, db: Session = Depends(get_db)):
    enforce_limit(db, request, "google")
    try:
        subject, email, name = _google_identity(payload.id_token)
    except HTTPException as exc:
        _log_event(db, "google_login_failed", None, request, "identity rejected")
        raise exc
    enforce_limit(db, request, "google", email, account_only=True)
    user = db.scalar(select(User).where(User.google_id == subject))
    if user is not None:
        return _checked_google_login(db, user, request)
    if db.scalar(select(User.id).where(func.lower(User.email) == email).limit(1)):
        _log_event(db, "google_login_failed", None, request, "email already assigned")
        raise HTTPException(409, detail="Sign in with your existing method before linking Google.")
    user = User(email=email, full_name=name, google_id=subject, auth_provider=AuthProvider.GOOGLE,
                role=UserRole.VIEWER, is_verified=True)
    try:
        db.add(user)
        db.flush()
    except IntegrityError:
        db.rollback()
        user = db.scalar(select(User).where(User.google_id == subject))
        if user is not None:
            return _checked_google_login(db, user, request)
        raise HTTPException(409, detail="Sign in with your existing method before linking Google.") from None
    tokens = _issue_tokens(user)
    _log_event(db, "google_register", user.id, request)
    return tokens


@router.post("/google/link", response_model=MessageResponse)
def link_google(
    payload: GoogleLinkRequest, request: Request, db: Session = Depends(get_db),
    user: User = Depends(get_current_user), token: str = Depends(oauth2_scheme),
):
    enforce_limit(db, request, "google", user.email)
    subject, email, _ = _google_identity(payload.id_token)
    user = _recheck_session(db, user, token)
    if (not user.is_verified or not user.hashed_password
            or not verify_password(payload.current_password, user.hashed_password)
            or user.email.lower() != email):
        raise HTTPException(403, detail="Google linking requires a verified matching account and its current password.")
    if user.google_id is not None:
        if user.google_id == subject:
            return {"message": "Google is already linked to this account."}
        raise HTTPException(409, detail="A different Google identity is already linked.")
    if db.scalar(select(User.id).where(User.google_id == subject)):
        raise HTTPException(409, detail="This Google identity is already linked.")
    user.google_id = subject
    user.auth_provider = AuthProvider.BOTH
    try:
        db.flush()
    except IntegrityError:
        db.rollback()
        raise HTTPException(409, detail="This Google identity is already linked.") from None
    _log_event(db, "google_account_linked", user.id, request)
    return {"message": "Google account linked."}


# ---------------------------------------------------------------------------
# Registration + email confirmation
# ---------------------------------------------------------------------------

@router.post("/register", response_model=UserOut, status_code=status.HTTP_201_CREATED)
def register(
    payload: UserRegister,
    request: Request,
    background_tasks: BackgroundTasks,
    db: Session = Depends(get_db),
):
    email = payload.email.lower()
    enforce_limit(db, request, "register", email)
    if db.scalar(select(User.id).where(func.lower(User.email) == email).limit(1)):
        raise HTTPException(
            status.HTTP_409_CONFLICT,
            detail="An account with this email already exists.",
        )

    try:
        validate_password_strength(payload.password)
    except WeakPasswordError as e:
        raise HTTPException(status.HTTP_400_BAD_REQUEST, detail=str(e))

    user = User(
        email=email,
        full_name=payload.full_name,
        hashed_password=hash_password(payload.password),
        auth_provider=AuthProvider.LOCAL,
        role=UserRole.VIEWER,  # Security: always create as viewer. Admins promote manually.
    )
    db.add(user)
    try:
        db.flush()
    except IntegrityError:
        db.rollback()
        raise HTTPException(409, detail="An account with this email already exists.") from None

    token = generate_opaque_token()
    db.add(EmailVerificationToken(
        user_id=user.id,
        token=_token_digest(token),
        expires_at=_now() + timedelta(hours=settings.EMAIL_VERIFICATION_TTL_HOURS),
    ))
    _log_event(db, "register", user.id, request)
    background_tasks.add_task(send_verification_email, user.email, user.full_name, token)
    return user


@router.get("/verify-email", response_model=MessageResponse)
def verify_email(
    token: Annotated[str, Query(max_length=256)], request: Request, db: Session = Depends(get_db),
):
    enforce_limit(db, request, "verify_email", _token_digest(token))
    record = (
        db.query(EmailVerificationToken)
        .filter(EmailVerificationToken.token == _token_digest(token))
        .first()
    )
    if not record or record.used:
        raise HTTPException(
            status.HTTP_400_BAD_REQUEST,
            detail="Invalid or already-used verification link.",
        )
    if record.expires_at < _now():
        raise HTTPException(
            status.HTTP_400_BAD_REQUEST,
            detail="Verification link has expired.",
        )

    user = _locked_user(db, record.user_id)
    record = db.get(EmailVerificationToken, record.id, populate_existing=True)
    if record is None or user is None or not user.is_active or record.used or record.expires_at <= _now():
        raise HTTPException(400, detail="Invalid or already-used verification link.")
    user.is_verified = True
    record.used = True
    _log_event(db, "email_verified", user.id, request)
    return {"message": "Email verified successfully. You can now log in."}


@router.post("/verify-email", response_model=MessageResponse)
def verify_email_body(payload: VerifyEmailRequest, request: Request, db: Session = Depends(get_db)):
    return verify_email(payload.token, request, db)


@router.post("/resend-verification", response_model=MessageResponse)
def resend_verification(
    payload: ForgotPasswordRequest,  # Reuse this schema (has email field)
    request: Request,
    background_tasks: BackgroundTasks,
    db: Session = Depends(get_db),
):
    """Resend email verification link for unverified accounts."""
    enforce_limit(db, request, "resend_verification", payload.email)
    user = _email_user(db, payload.email.lower())
    
    # Generic message to avoid email enumeration
    generic_message = {"message": "If that email is registered and unverified, a new verification link has been sent."}
    
    if user is None:
        return generic_message
    
    user = _locked_user(db, user.id)
    if user is None or not user.is_active:
        return generic_message

    # Already verified - no need to resend
    if user.is_verified:
        return generic_message
    
    # Google accounts are auto-verified
    if user.auth_provider == AuthProvider.GOOGLE:
        return generic_message
    
    # Invalidate old tokens for this user
    old_tokens = (
        db.query(EmailVerificationToken)
        .filter(EmailVerificationToken.user_id == user.id, EmailVerificationToken.used == False)
        .all()
    )
    for old_token in old_tokens:
        old_token.used = True
    
    # Generate new token
    token = generate_opaque_token()
    db.add(EmailVerificationToken(
        user_id=user.id,
        token=_token_digest(token),
        expires_at=_now() + timedelta(hours=settings.EMAIL_VERIFICATION_TTL_HOURS),
    ))
    _log_event(db, "verification_resent", user.id, request)
    background_tasks.add_task(send_verification_email, user.email, user.full_name, token)
    return generic_message


# ---------------------------------------------------------------------------
# Login / Refresh / Logout
# ---------------------------------------------------------------------------

@router.post("/login", response_model=TokenPair)
def login(payload: LoginRequest, request: Request, db: Session = Depends(get_db)):
    enforce_limit(db, request, "login", payload.email)
    user = _email_user(db, payload.email.lower())

    # ── Normal credential check ───────────────────────────────────────
    stored_password = user.hashed_password if user else None
    matches = verify_password(payload.password, stored_password or dummy_password_hash())
    if not stored_password or not matches:
        _log_event(db, "login_failed", user.id if user else None, request, detail="bad credentials")
        raise HTTPException(status.HTTP_401_UNAUTHORIZED, detail="Incorrect email or password.")

    if not user.is_active:
        _log_event(db, "login_failed", user.id, request, detail="disabled account")
        raise HTTPException(status.HTTP_403_FORBIDDEN, detail="Account is disabled.")

    # ── Email verification check ──────────────────────────────────────
    if not user.is_verified:
        _log_event(db, "login_failed", user.id, request, detail="email not verified")
        raise HTTPException(
            status.HTTP_403_FORBIDDEN,
            detail="Please verify your email address before logging in. Check your inbox for the verification link.",
        )

    tokens = _issue_tokens(user)
    _log_event(db, "login_success", user.id, request)
    return tokens


@router.post("/refresh", response_model=TokenPair)
def refresh(payload: RefreshRequest, request: Request, db: Session = Depends(get_db)):
    enforce_limit(db, request, "refresh")
    try:
        claims = decode_token(payload.refresh_token)
    except jwt.PyJWTError:
        raise HTTPException(401, detail="Invalid or expired refresh token.") from None
    if claims["type"] != "refresh":
        raise HTTPException(401, detail="Not a refresh token.")
    enforce_limit(db, request, "refresh", claims["sub"], account_only=True)
    user = _locked_user(db, claims["sub"])
    if (user is None or not user.is_active or db.get(RevokedToken, family_marker(claims))
            or not hmac.compare_digest(claims["credential"], credential_stamp(user.id, user.hashed_password))):
        raise HTTPException(401, detail="Refresh session is no longer active.")
    # A database wait may cross the token deadline. Never use expired tokens as replay evidence.
    if claims["exp"] <= token_now().timestamp():
        raise HTTPException(401, detail="Invalid or expired refresh token.")
    if db.get(RevokedToken, claims["jti"]):
        revoke_family(db, claims)
        _log_event(db, "refresh_replay", user.id, request)
        raise HTTPException(401, detail="Refresh session is no longer active.")
    tokens = _issue_tokens(user, (claims["family"], claims["session_exp"]))
    _revoke(db, claims)
    db.commit()
    return tokens


@router.post("/logout", response_model=MessageResponse)
def logout(
    request: Request, payload: RefreshRequest | None = None, token: str = Depends(oauth2_scheme),
    db: Session = Depends(get_db), user: User = Depends(get_current_user),
):
    # The authenticated access token names the family. Keep the legacy optional body.
    user = _recheck_session(db, user, token)
    claims = decode_token(token)
    revoke_family(db, claims)
    _log_event(db, "logout", user.id, request)
    return {"message": "Logged out successfully."}


@router.get("/me", response_model=UserOut)
def me(user: User = Depends(get_current_user)):
    return user


# ---------------------------------------------------------------------------
# Password management (authenticated)
# ---------------------------------------------------------------------------

@router.post("/set-password", response_model=MessageResponse)
def set_password(
    payload: SetPasswordRequest,
    request: Request,
    db: Session = Depends(get_db),
    user: User = Depends(get_current_user),
    token: str = Depends(oauth2_scheme),
):
    """Allow an authenticated Google-only account to set its initial local password."""
    user = _recheck_session(db, user, token)
    if user.hashed_password is not None or user.auth_provider != AuthProvider.GOOGLE:
        raise HTTPException(
            status.HTTP_400_BAD_REQUEST,
            detail=(
                "Your account already has a local password. "
                "Use the change-password endpoint to update it."
            ),
        )

    try:
        validate_password_strength(payload.new_password)
    except WeakPasswordError as e:
        raise HTTPException(status.HTTP_400_BAD_REQUEST, detail=str(e))

    user.hashed_password = hash_password(payload.new_password)

    # Promote provider so both login paths now work
    if user.auth_provider == AuthProvider.GOOGLE:
        user.auth_provider = AuthProvider.BOTH

    _invalidate_reset_links(db, user.id)
    _log_event(db, "set_password", user.id, request)
    return {"message": "Password set successfully. You can now sign in with email and password too."}


@router.post("/change-password", response_model=MessageResponse)
def change_password(
    payload: ChangePasswordRequest,
    request: Request,
    db: Session = Depends(get_db),
    user: User = Depends(get_current_user),
    token: str = Depends(oauth2_scheme),
):
    """Update an existing local password. Requires the current password."""
    user = _recheck_session(db, user, token)
    if user.auth_provider == AuthProvider.GOOGLE or not user.hashed_password:
        raise HTTPException(
            status.HTTP_400_BAD_REQUEST,
            detail=(
                "Your account does not have a local password yet. "
                "Use the set-password endpoint to create one first."
            ),
        )

    if not verify_password(payload.current_password, user.hashed_password):
        raise HTTPException(status.HTTP_400_BAD_REQUEST, detail="Current password is incorrect.")

    try:
        validate_password_strength(payload.new_password)
    except WeakPasswordError as e:
        raise HTTPException(status.HTTP_400_BAD_REQUEST, detail=str(e))

    user.hashed_password = hash_password(payload.new_password)
    _invalidate_reset_links(db, user.id)
    _log_event(db, "change_password", user.id, request)
    return {"message": "Password updated successfully."}


# ---------------------------------------------------------------------------
# Forgot + Reset password (unauthenticated)
# ---------------------------------------------------------------------------

def _invalidate_reset_links(db: Session, user_id: str) -> None:
    db.execute(update(PasswordResetToken).where(
        PasswordResetToken.user_id == user_id, PasswordResetToken.used.is_(False),
    ).values(used=True))


@router.post("/forgot-password", response_model=MessageResponse)
def forgot_password(
    payload: ForgotPasswordRequest, request: Request, background_tasks: BackgroundTasks,
    db: Session = Depends(get_db),
):
    generic = {"message": "If that email is registered, a reset link has been sent."}
    enforce_limit(db, request, "forgot_password", payload.email)
    user = _email_user(db, payload.email.lower())
    if user is None:
        return generic
    user = _locked_user(db, user.id)
    if user is None or not user.is_active or not user.is_verified or not user.hashed_password:
        return generic
    token = generate_opaque_token()
    _invalidate_reset_links(db, user.id)
    db.add(PasswordResetToken(
        user_id=user.id, token=_token_digest(token),
        expires_at=_now() + timedelta(minutes=settings.PASSWORD_RESET_TTL_MINUTES),
    ))
    _log_event(db, "forgot_password_requested", user.id, request)
    background_tasks.add_task(send_password_reset_email, user.email, user.full_name, token)
    return generic


@router.post("/reset-password", response_model=MessageResponse)
def reset_password(payload: ResetPasswordRequest, request: Request, db: Session = Depends(get_db)):
    enforce_limit(db, request, "reset_password", _token_digest(payload.token))
    record = db.scalar(select(PasswordResetToken).where(
        PasswordResetToken.token == _token_digest(payload.token),
    ))
    invalid = HTTPException(400, detail="Invalid or already-used reset link.")
    if record is None:
        raise invalid
    user = _locked_user(db, record.user_id)
    record = db.get(PasswordResetToken, record.id, populate_existing=True)
    if (record is None or user is None or not user.is_active or not user.is_verified
            or not user.hashed_password or record.used):
        raise invalid
    if record.expires_at <= _now():
        raise HTTPException(400, detail="Reset link has expired.")
    try:
        validate_password_strength(payload.new_password)
    except WeakPasswordError as exc:
        raise HTTPException(400, detail=str(exc)) from None
    user.hashed_password = hash_password(payload.new_password)
    _invalidate_reset_links(db, user.id)
    _log_event(db, "password_reset", user.id, request)
    return {"message": "Password has been reset. You can now log in."}


# ---------------------------------------------------------------------------
# User administration
# ---------------------------------------------------------------------------

class AdminRoute(AuthRoute):
    def get_route_handler(self):
        handler = super().get_route_handler()

        async def handle(request: Request):
            try:
                return await handler(request)
            except (SQLAlchemyError, LookupError):
                raise HTTPException(503, detail="User administration is temporarily unavailable.") from None

        return handle


require_admin = require_role(UserRole.ADMIN)
admin_router = APIRouter(dependencies=[Depends(require_admin)], route_class=AdminRoute)
ROLE_AUDIT_PREFIX = "role-change-v1:"
ROLE_VALUES = tuple(role.value for role in UserRole)
MAX_ADMIN_OFFSET = 10_000
AUDIT_TARGET_EVENTS = {
    "register", "login_failed", "google_login_failed", "forgot_password_requested",
    "verification_resent", "email_verified", "password_reset",
}
AUDIT_REASONS = {
    "login_failed": {"bad credentials", "disabled account", "email not verified",
                     "password attempt on google-only account"},
    "google_login_failed": {"disabled account", "identity rejected", "email already assigned"},
}


def _set_page_header(response: Response, take: int, offset: int, size: int) -> None:
    response.headers["X-Has-More"] = str(size > take and offset + take <= MAX_ADMIN_OFFSET).lower()
    response.headers["Cache-Control"] = "no-store"


@admin_router.get("/users", response_model=list[UserListOut])
def list_users(
    response: Response,
    db: Session = Depends(get_db),
    q: Annotated[str | None, Query(max_length=120)] = None,
    role: UserRole | None = None,
    is_active: bool | None = None,
    is_verified: bool | None = None,
    auth_provider: AuthProvider | None = None,
    limit: Annotated[int, Query(ge=1, le=200)] = 50,
    offset: Annotated[int, Query(ge=0, le=MAX_ADMIN_OFFSET)] = 0,
):
    """Search the directory without selecting any credential columns."""
    columns = (User.id, User.email, User.full_name, User.role, User.is_active,
               User.is_verified, User.auth_provider, User.created_at)
    query = select(*columns)
    if q and (term := q.strip()):
        query = query.where(or_(User.full_name.icontains(term, autoescape=True),
                                User.email.icontains(term, autoescape=True)))
    for column, value in ((User.role, role), (User.is_active, is_active),
                          (User.is_verified, is_verified), (User.auth_provider, auth_provider)):
        if value is not None:
            query = query.where(column == value)
    rows = db.execute(query.order_by(User.created_at, User.id).offset(offset).limit(limit + 1)).mappings().all()
    _set_page_header(response, limit, offset, len(rows))
    return rows[:limit]


def _role_change(row: AuditLog) -> dict | None:
    if row.event != "role_changed" or not (row.detail or "").startswith(ROLE_AUDIT_PREFIX):
        return None
    try:
        data = json.loads(row.detail[len(ROLE_AUDIT_PREFIX):])
    except ValueError:
        return None
    if (not isinstance(data, dict) or not row.user_id
            or not isinstance(data.get("target_user_id"), str)
            or not re.fullmatch(r"[A-Za-z0-9_-]{1,128}", data["target_user_id"])
            or data.get("old_role") not in ROLE_VALUES or data.get("new_role") not in ROLE_VALUES):
        return None
    return data


def _audit_out(row: AuditLog, actor_email: str | None) -> dict:
    change = _role_change(row)
    actor = row.user_id
    detail = row.detail if row.detail in AUDIT_REASONS.get(row.event, ()) else None
    attribution = "recorded"
    target = None
    if row.event in AUDIT_TARGET_EVENTS:
        target, actor = actor, None
        attribution = "account_only"
    if row.event == "role_changed":
        if change is None:
            # Earlier implementations sometimes used user_id for the target.
            actor = actor_email = None
            detail = "Legacy role change. Actor and target are unverified."
            attribution = "legacy_unverified"
        else:
            target = change["target_user_id"]
            detail = f'{change["old_role"]} -> {change["new_role"]}'
    return {
        "id": row.id, "user_id": row.user_id, "actor_user_id": actor, "target_user_id": target,
        "actor_email": actor_email if change else None, "attribution": attribution,
        "event": row.event, "detail": detail, "ip_address": row.ip_address,
        "timestamp": row.timestamp.isoformat() if row.timestamp else None,
    }


@admin_router.get("/audit")
def list_audit_log(
    response: Response,
    db: Session = Depends(get_db),
    event: Annotated[str | None, Query(max_length=64)] = None,
    actor_user_id: Annotated[str | None, Query(max_length=128)] = None,
    limit: Annotated[int, Query(ge=1, le=200)] = 50,
    offset: Annotated[int, Query(ge=0, le=MAX_ADMIN_OFFSET)] = 0,
):
    """Return bounded audit results; do not pass stored free text through to clients."""
    query = select(AuditLog, User.email).outerjoin(User, AuditLog.user_id == User.id)
    if event:
        query = query.where(AuditLog.event == event)
    if actor_user_id:
        query = query.where(
            AuditLog.user_id == actor_user_id,
            AuditLog.event.not_in(AUDIT_TARGET_EVENTS),
            or_(AuditLog.event != "role_changed", AuditLog.detail.startswith(ROLE_AUDIT_PREFIX)),
        )
    rows = db.execute(query.order_by(AuditLog.timestamp.desc(), AuditLog.id.desc())
                      .offset(offset).limit(limit + 1)).all()
    _set_page_header(response, limit, offset, len(rows))
    rendered = [_audit_out(row, email) for row, email in rows[:limit]]
    return [item for item in rendered if actor_user_id is None or item["actor_user_id"] == actor_user_id]


@admin_router.patch("/users/{user_id}/role", response_model=UserOut)
def update_user_role(
    user_id: Annotated[str, Path(pattern=r"^[A-Za-z0-9_-]{1,128}$")],
    payload: UpdateRoleRequest,
    request: Request,
    db: Session = Depends(get_db),
    admin: User = Depends(require_admin),
    token: str = Depends(oauth2_scheme),
):
    """Serialize administrator decisions and commit each change with its audit entry."""
    try:
        if db.get_bind().dialect.name == "postgresql":
            db.execute(text("SELECT pg_advisory_xact_lock(80701)"))
        elif db.get_bind().dialect.name == "sqlite":
            db.execute(update(User).where(false()).values(is_active=User.is_active))
        else:
            raise HTTPException(503, detail="User administration is temporarily unavailable.")
        admin = _recheck_session(db, admin, token)
        if admin.role != UserRole.ADMIN:
            raise HTTPException(403, detail="Administrator role required.")
        target = _locked_user(db, user_id)
        if target is None:
            raise HTTPException(404, detail="User not found.")
        if target.id == admin.id:
            raise HTTPException(400, detail="You cannot change your own role.")
        if target.role == payload.role:
            return UserOut.model_validate(target)
        if target.is_active and target.role == UserRole.ADMIN and payload.role != UserRole.ADMIN:
            admin_count = db.scalar(select(func.count()).select_from(User).where(
                User.role == UserRole.ADMIN, User.is_active.is_(True),
            ))
            if admin_count <= 1:
                raise HTTPException(400, detail="Cannot demote the only remaining Administrator.")

        detail = json.dumps({"target_user_id": target.id, "old_role": target.role.value,
                             "new_role": payload.role.value}, separators=(",", ":"))
        target.role = payload.role
        result = UserOut.model_validate(target)
        _log_event(db, "role_changed", admin.id, request, ROLE_AUDIT_PREFIX + detail)
        return result
    except SQLAlchemyError:
        try:
            db.rollback()
        except SQLAlchemyError:
            pass
        raise HTTPException(503, detail="User administration is temporarily unavailable.") from None


router.include_router(admin_router)
