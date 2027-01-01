"""Module 09 threshold policy shared by the API and prediction subscriber."""
import math
import os
import re
import uuid
from datetime import datetime, timedelta, timezone

from sqlalchemy import or_, select

from app.anomaly_alert_bridge import COOLDOWN_MINUTES, alert_dedup_key
from app.anomaly_detector import evaluate_rul_alert
from app.anomaly_event_logger import lock_anomaly_runs
from app.models import Alert, AlertAudit

CRITICAL = float(os.getenv("ALERT_RUL_CRITICAL", "30"))
WARNING = float(os.getenv("ALERT_RUL_WARNING", "60"))
if not 0 <= CRITICAL < WARNING < math.inf or COOLDOWN_MINUTES < 0:
    raise ValueError("Require 0 <= critical < warning, finite thresholds and nonnegative cooldown")


def prediction(data):
    if not isinstance(data, dict):
        raise ValueError("Invalid prediction")
    dataset, unit, run, cycle, rul = (data.get(k) for k in
                                      ("dataset_id", "unit_id", "run_id", "cycle", "rul"))
    if (not all(isinstance(s, str) and s.strip() and "\x00" not in s for s in (dataset, run))
            or not re.fullmatch(r"[1-9][0-9]*(?:\.0+)?", str(unit))
            or type(cycle) is not int or not 1 <= cycle <= 2147483647
            or type(rul) not in (float, int) or not 0 <= rul < math.inf):
        raise ValueError("Invalid prediction identity, cycle or RUL")
    try:
        return (dataset, str(unit), run), cycle, float(rul)
    except OverflowError as exc:
        raise ValueError("Invalid RUL") from exc


def evaluate(db, identity, cycle, rul):
    """Return (new alert, reason). The caller owns the commit."""
    dataset, unit, run = identity
    now = datetime.now(timezone.utc).replace(tzinfo=None)
    result = evaluate_rul_alert(run, dataset, unit, cycle, rul, now.isoformat(), CRITICAL, WARNING)
    if result is None:
        return None, "healthy"

    lock_anomaly_runs(db, [identity])
    key = alert_dedup_key(*identity, "rul_low")
    previous = select(Alert.id).where(
        Alert.dedup_key == key, Alert.alert_type == "rul_low", Alert.dataset_id == dataset,
        Alert.unit_id == unit, Alert.run_id == run,
    )
    # A critical crossing may escalate a warning but never replay a stale cycle.
    if db.scalar(previous.where(Alert.cycle >= cycle).limit(1)):
        return None, "stale"
    if result["severity"] == "critical":
        previous = previous.where(Alert.severity == "critical")
    cutoff = now - timedelta(minutes=COOLDOWN_MINUTES)
    if db.scalar(previous.where(or_(
        Alert.status.in_(("open", "acknowledged")),
        (Alert.status == "resolved") & (Alert.resolved_at >= cutoff),
    )).limit(1)):
        return None, "suppressed"

    alert = Alert(id=str(uuid.uuid4()), dedup_key=key, alert_type="rul_low",
                  severity=result["severity"], dataset_id=dataset, unit_id=unit, run_id=run,
                  cycle=cycle, status="open", created_at=now,
                  message=result["message"].replace("below ", "at or below "))
    db.add(alert)
    db.flush()
    db.add(AlertAudit(alert_id=alert.id, action="created", detail=alert.message[:500], timestamp=now))
    return alert, "created"
