"""
Module 9 — Alerting and Notifications
Persisted, role-restricted alert management API.

Alert lifecycle:
  open  →  acknowledged  →  resolved

RBAC:
  - All authenticated roles: read alerts and history.
  - MAINTENANCE_ENGINEER and ADMIN: acknowledge alerts.
  - ADMIN only: resolve alerts. Admin and maintenance engineers can manually trigger.
  - VIEWER: HTTP 403 on any state-change endpoint.

Deduplication:
  - Each alert has a `dedup_key` (hash of dataset_id|unit_id|run_id|type).
  - Creating an alert for a key that already has an open alert is a no-op.
  - Cooldown: a resolved alert for the same key will not re-open for
    COOLDOWN_MINUTES. Critical escalation can bypass a warning.
"""

from __future__ import annotations

import os
import re
from contextlib import asynccontextmanager
from threading import Event, Thread
from datetime import datetime, timezone
from typing import Annotated, Any, Literal

from fastapi import APIRouter, Depends, HTTPException, Query, Request
from pydantic import BaseModel, ConfigDict, Field
from sqlalchemy import update
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import Session

from app.anomaly_alert_bridge import promote_anomaly
from app import rul_alerts
from app.alert_email import notifications
from app.alert_stream import listen
from app.anomaly_event_logger import EventPersistenceError, lock_anomaly_runs
from app.database import SessionLocal, get_db
from app.models import Alert, AlertAudit, AnomalyRecord, User, UserRole
from app.rbac import require_role


@asynccontextmanager
async def alert_lifespan(app):
    stop = Event()
    servers = os.getenv("ALERT_KAFKA_SERVERS")
    with notifications(SessionLocal):
        if servers:
            subscriber = Thread(target=listen, args=(servers, SessionLocal, stop),
                                name="rul-alerts", daemon=True)
            subscriber.start()
        try:
            yield
        finally:
            stop.set()
            if servers:
                subscriber.join(timeout=5)


router = APIRouter(tags=["alerts"], lifespan=alert_lifespan)

MAX_PAGE = 200
DEFAULT_PAGE = 50


# ---------------------------------------------------------------------------
# Schemas
# ---------------------------------------------------------------------------

class AcknowledgeRequest(BaseModel):
    note: str | None = None


class ResolveRequest(BaseModel):
    note: str | None = None


class ManualRulEvalRequest(BaseModel):
    dataset_id: str
    unit_id: str
    run_id: str
    cycle: int = Field(strict=True, ge=1, le=2147483647)
    predicted_rul: float = Field(strict=True, ge=0, allow_inf_nan=False)
    timestamp: str | None = None


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _now() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


def _alert_out(a: Alert) -> dict[str, Any]:
    return {
        "id": a.id,
        "alert_type": a.alert_type,
        "severity": a.severity,
        "dataset_id": a.dataset_id,
        "unit_id": a.unit_id,
        "run_id": a.run_id,
        "cycle": a.cycle,
        "message": a.message,
        "status": a.status,
        "source_event_id": a.source_event_id,
        "created_at": a.created_at.isoformat() if a.created_at else None,
        "acknowledged_at": a.acknowledged_at.isoformat() if a.acknowledged_at else None,
        "acknowledged_by": a.acknowledged_by,
        "resolved_at": a.resolved_at.isoformat() if a.resolved_at else None,
    }


# ---------------------------------------------------------------------------
# Alert READ endpoints (all roles)
# ---------------------------------------------------------------------------

class HistoryPage(BaseModel):
    model_config = ConfigDict(extra="forbid")
    limit: int = Field(default=DEFAULT_PAGE, ge=1, le=MAX_PAGE)
    offset: int = Field(default=0, ge=0, le=100_000)


class ScopedPage(HistoryPage):
    dataset_id: str | None = Field(None, pattern=r"^[A-Za-z0-9_.-]{1,64}$")
    unit_id: str | None = Field(None, pattern=r"^[1-9][0-9]{0,18}(?:\.0+)?$", max_length=32)
    run_id: str | None = Field(None, pattern=r"^[A-Za-z0-9_.-]{1,128}$")


class AlertFilters(ScopedPage):
    status: Literal["open", "acknowledged", "resolved"] | None = None
    severity: Literal["low", "medium", "high", "critical", "warning"] | None = None
    alert_type: Literal["rul_low", "anomaly"] | None = None


def _unique_parameters(request: Request):
    if len(request.query_params.multi_items()) != len(request.query_params):
        raise HTTPException(422, detail="Repeated history parameter")


@router.get("/api/alerts", dependencies=[Depends(_unique_parameters)])
def list_alerts(
    filters: Annotated[AlertFilters, Query()],
    db: Session = Depends(get_db),
    user: User = Depends(require_role(UserRole.ADMIN, UserRole.MAINTENANCE_ENGINEER, UserRole.FLOOR_OPERATOR, UserRole.VIEWER)),
) -> dict[str, Any]:
    limit, offset = filters.limit, filters.offset
    criteria = filters.model_dump(exclude={"limit", "offset"}, exclude_none=True)
    q = db.query(Alert).filter_by(**criteria)
    total = q.count()
    rows = q.order_by(Alert.created_at.desc(), Alert.id.asc()).offset(offset).limit(limit).all()
    return {
        "total": total,
        "offset": offset,
        "limit": limit,
        "alerts": [_alert_out(a) for a in rows],
    }


@router.get("/api/alerts/{alert_id}")
def get_alert(
    alert_id: str,
    db: Session = Depends(get_db),
    user: User = Depends(require_role(UserRole.ADMIN, UserRole.MAINTENANCE_ENGINEER, UserRole.FLOOR_OPERATOR, UserRole.VIEWER)),
) -> dict[str, Any]:
    a = db.get(Alert, alert_id)
    if not a:
        raise HTTPException(status_code=404, detail="Alert not found")
    return _alert_out(a)


def _audit_detail(row):
    if not row.action.startswith("email_"):
        return row.detail
    if row.action == "email_result" and re.fullmatch(
        r"accepted=[0-9]{1,10} failed=[0-9]{1,10} unknown=[0-9]{1,10}", row.detail or ""
    ):
        return row.detail
    return None


@router.get("/api/alerts/{alert_id}/audit", dependencies=[Depends(_unique_parameters)])
def get_alert_audit(
    alert_id: str,
    page: Annotated[ScopedPage, Query()],
    db: Session = Depends(get_db),
    user: User = Depends(require_role(UserRole.ADMIN, UserRole.MAINTENANCE_ENGINEER, UserRole.FLOOR_OPERATOR, UserRole.VIEWER)),
) -> dict[str, Any]:
    scope = page.model_dump(exclude={"limit", "offset"}, exclude_none=True)
    if db.query(Alert.id).filter_by(id=alert_id, **scope).first() is None:
        raise HTTPException(status_code=404, detail="Alert not found")
    rows = (
        db.query(AlertAudit)
        .filter(AlertAudit.alert_id == alert_id)
        .order_by(AlertAudit.timestamp, AlertAudit.id)
        .offset(page.offset).limit(page.limit)
        .all()
    )
    return {
        "alert_id": alert_id,
        "audit": [
            {
                "action": r.action,
                "user_id": r.user_id,
                "detail": _audit_detail(r),
                "timestamp": r.timestamp.isoformat() if r.timestamp else None,
            }
            for r in rows
        ],
    }


# ---------------------------------------------------------------------------
# Alert STATE-CHANGE endpoints (restricted roles)
# ---------------------------------------------------------------------------

def _transition(db, alert_id, actor, target, note):
    now = _now()
    if target == "acknowledged":
        sources = ("open",)
        fields = {"acknowledged_at": now, "acknowledged_by": actor}
    else:
        sources = ("open", "acknowledged")
        fields = {"resolved_at": now}
    try:
        # The database checks the source state when it obtains the row lock.
        row = db.scalar(update(Alert).where(
            Alert.id == alert_id, Alert.status.in_(sources),
        ).values(status=target, **fields).returning(Alert)
            .execution_options(populate_existing=True, synchronize_session=False))
        if row is None:
            exists = db.get(Alert, alert_id, populate_existing=True) is not None
            db.rollback()
            if not exists:
                raise HTTPException(404, detail="Alert not found")
            raise HTTPException(409, detail=f"Alert cannot transition to {target}.")
        db.add(AlertAudit(alert_id=alert_id, user_id=actor, action=target,
                          detail=note, timestamp=now))
        output = _alert_out(row)
        db.commit()
        return output
    except SQLAlchemyError as exc:
        db.rollback()
        raise HTTPException(503, detail="Alert state change failed") from exc


@router.post("/api/alerts/{alert_id}/acknowledge")
def acknowledge_alert(
    alert_id: str,
    payload: AcknowledgeRequest,
    db: Session = Depends(get_db),
    user: User = Depends(require_role(UserRole.ADMIN, UserRole.MAINTENANCE_ENGINEER)),
) -> dict[str, Any]:
    """VIEWER → HTTP 403. MAINTENANCE_ENGINEER and ADMIN → allowed."""
    return _transition(db, alert_id, user.id, "acknowledged", payload.note)


@router.post("/api/alerts/{alert_id}/resolve")
def resolve_alert(
    alert_id: str,
    payload: ResolveRequest,
    db: Session = Depends(get_db),
    user: User = Depends(require_role(UserRole.ADMIN)),
) -> dict[str, Any]:
    """ADMIN only."""
    return _transition(db, alert_id, user.id, "resolved", payload.note)


# ---------------------------------------------------------------------------
# Alert CREATION endpoints
# ---------------------------------------------------------------------------

@router.post("/api/alerts/evaluate-rul")
def evaluate_rul_and_alert(
    payload: ManualRulEvalRequest,
    db: Session = Depends(get_db),
    user: User = Depends(require_role(UserRole.ADMIN, UserRole.MAINTENANCE_ENGINEER)),
) -> dict[str, Any]:
    """Evaluate a known RUL prediction against thresholds and create an
    alert if warranted. Idempotent — safe to call multiple times."""
    try:
        values = rul_alerts.prediction({**payload.model_dump(), "rul": payload.predicted_rul})
    except ValueError as exc:
        raise HTTPException(422, detail="Invalid RUL prediction") from exc
    try:
        alert, reason = rul_alerts.evaluate(db, *values)
        output = _alert_out(alert) if alert else None
        db.commit()
    except (SQLAlchemyError, EventPersistenceError) as exc:
        db.rollback()
        raise HTTPException(503, detail="RUL alert persistence failed") from exc
    if reason == "healthy":
        return {"triggered": False, "message": (
            f"RUL {payload.predicted_rul:.1f} cycles is healthy "
            f"(warning threshold: {rul_alerts.WARNING}, critical: {rul_alerts.CRITICAL})."
        )}
    if not output:
        return {"triggered": False, "message": "Alert suppressed by cycle, dedup or cooldown."}
    return {"triggered": True, "alert": output}


@router.post("/api/alerts/from-anomaly/{event_id}")
def alert_from_anomaly(
    event_id: str,
    db: Session = Depends(get_db),
    user: User = Depends(require_role(UserRole.ADMIN, UserRole.MAINTENANCE_ENGINEER)),
) -> dict[str, Any]:
    """Promote a persisted anomaly using the same run lock and policy as detection."""
    try:
        anomaly = db.get(AnomalyRecord, event_id)
        if anomaly is None:
            raise HTTPException(status_code=404, detail="Anomaly event not found")
        lock_anomaly_runs(db, [(anomaly.dataset_id, anomaly.unit_id, anomaly.run_id)])
        anomaly = db.get(AnomalyRecord, event_id, populate_existing=True)
        if anomaly is None:
            raise HTTPException(status_code=404, detail="Anomaly event not found")
        result = promote_anomaly(db, anomaly, user_id=user.id)
        if result.outcome == "existing":
            response = {
                "triggered": False, "message": "Alert already exists for this anomaly.",
                "alert": _alert_out(result.alert),
            }
        elif result.outcome == "created":
            response = {"triggered": True, "alert": _alert_out(result.alert)}
        else:
            response = {"triggered": False, "message": "Alert suppressed by dedup/cooldown."}
        db.commit()
        return response
    except (SQLAlchemyError, EventPersistenceError) as exc:
        try:
            db.rollback()
        except SQLAlchemyError:
            pass
        raise HTTPException(status_code=503, detail="Anomaly alert persistence failed") from exc
