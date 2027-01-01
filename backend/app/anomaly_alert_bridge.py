"""Promote persisted anomaly events using the existing alert tables."""

from __future__ import annotations

import hashlib
import os
import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone

from sqlalchemy import or_, select
from sqlalchemy.orm import Session

from app.anomaly_detector import AnomalyEvent, SEVERITIES
from app.models import Alert, AlertAudit, AnomalyRecord

COOLDOWN_MINUTES = int(os.getenv("ALERT_COOLDOWN_MINUTES", "60"))
AUTO_ALERT_SEVERITIES = {"high", "critical"}


def alert_dedup_key(dataset_id: str, unit_id: str, run_id: str, alert_type: str) -> str:
    raw = f"{dataset_id}|{unit_id}|{run_id}|{alert_type}"
    return hashlib.sha256(raw.encode()).hexdigest()[:32]


@dataclass(frozen=True)
class Promotion:
    outcome: str
    alert: Alert | None = None


def promote_anomaly(
    db: Session, anomaly: AnomalyRecord, *, user_id: str | None = None,
) -> Promotion:
    """Stage an alert and its audit under the caller's transaction and run lock."""
    existing = db.scalar(select(Alert).where(
        Alert.alert_type == "anomaly", Alert.source_event_id == anomaly.event_id,
    ).order_by(Alert.created_at, Alert.id).limit(1))
    if existing is not None:
        return Promotion("existing", existing)

    now = datetime.now(timezone.utc).replace(tzinfo=None)
    cutoff = now - timedelta(minutes=COOLDOWN_MINUTES)
    key = alert_dedup_key(anomaly.dataset_id, anomaly.unit_id, anomaly.run_id, "anomaly")
    blockers = select(Alert.id).where(
        Alert.dedup_key == key, Alert.alert_type == "anomaly",
        Alert.dataset_id == anomaly.dataset_id, Alert.unit_id == anomaly.unit_id,
        Alert.run_id == anomaly.run_id,
        or_(
            Alert.status.in_(("open", "acknowledged")),
            (Alert.status == "resolved") & (Alert.resolved_at >= cutoff),
        ),
    )
    # An active or recently resolved lower-severity alert cannot block critical escalation.
    if anomaly.severity == "critical":
        blockers = blockers.where(Alert.severity == "critical")
    if db.scalar(blockers.limit(1)) is not None:
        return Promotion("dedup_or_cooldown")

    message = (
        f"Anomaly detected on {anomaly.sensor} for engine "
        f"{anomaly.dataset_id}-{anomaly.unit_id} (run {anomaly.run_id}), "
        f"cycle {anomaly.cycle}. Method: {anomaly.detection_method}. "
        f"Observed: {anomaly.observed_value:.4f} (score: {anomaly.score:.4f}). "
        f"Severity: {anomaly.severity}."
    )
    alert = Alert(
        id=str(uuid.uuid5(uuid.NAMESPACE_URL, f"pms:anomaly-alert:{anomaly.event_id}")),
        dedup_key=key, alert_type="anomaly", severity=anomaly.severity,
        dataset_id=anomaly.dataset_id, unit_id=anomaly.unit_id, run_id=anomaly.run_id,
        cycle=anomaly.cycle, message=message, status="open",
        source_event_id=anomaly.event_id, created_at=now,
    )
    db.add(alert)
    db.flush()
    db.add(AlertAudit(
        alert_id=alert.id, user_id=user_id, action="created", detail=message[:500], timestamp=now,
    ))
    return Promotion("created", alert)


def promote_new_anomalies(db: Session, events: list[AnomalyEvent]) -> list[dict[str, str]]:
    """Process automatically eligible events in severity order within the batch."""
    eligible = sorted(
        (event for event in events if event["status"] == "open"
         and event["severity"] in AUTO_ALERT_SEVERITIES),
        key=lambda event: (-SEVERITIES.index(event["severity"]), event["cycle"], event["event_id"]),
    )
    outcomes = []
    for event in eligible:
        anomaly = db.execute(select(AnomalyRecord).where(
            AnomalyRecord.event_id == event["event_id"],
        )).scalar_one()
        promotion = promote_anomaly(db, anomaly)
        outcome = {"event_id": anomaly.event_id, "outcome": promotion.outcome}
        if promotion.alert is not None:
            outcome["alert_id"] = promotion.alert.id
        outcomes.append(outcome)
    return outcomes