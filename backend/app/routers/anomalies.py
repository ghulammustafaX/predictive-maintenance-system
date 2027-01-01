"""
Module 7 — Anomaly Detection API
Authenticated endpoints for anomaly history query and
on-demand detection against stored InfluxDB telemetry.
"""

from __future__ import annotations

import logging
import os
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from typing import Any

from fastapi import APIRouter, Depends, HTTPException, Query
from influxdb_client import InfluxDBClient
from sqlalchemy import func
from sqlalchemy.orm import Session

from app.anomaly_alert_bridge import promote_new_anomalies
from app.anomaly_detector import AnomalyEvent, SEVERITIES, detect_anomalies, ZSCORE_SENSORS
from app.anomaly_event_logger import EventPersistenceError, Signal, SuppressionPolicy, log_anomaly_events
from app.database import get_db
from app.models import AnomalyRecord, User, UserRole
from app.rbac import require_role

router = APIRouter(tags=["anomalies"])
logger = logging.getLogger(__name__)
SUPPRESSION_POLICY = SuppressionPolicy(
    debounce_cycles=int(os.getenv("ANOMALY_DEBOUNCE_CYCLES", "3")),
    cooldown_cycles=int(os.getenv("ANOMALY_COOLDOWN_CYCLES", "10")),
    recovery_cycles=int(os.getenv("ANOMALY_RECOVERY_CYCLES", "3")),
    escalation_steps=int(os.getenv("ANOMALY_ESCALATION_STEPS", "1")),
)

INFLUXDB_URL   = os.getenv("INFLUXDB_URL",   "http://influxdb:8086")
INFLUXDB_TOKEN = os.getenv("INFLUXDB_TOKEN")
INFLUXDB_ORG   = os.getenv("INFLUXDB_ORG",   "pms-org")
INFLUXDB_BUCKET = os.getenv("INFLUXDB_BUCKET", "sensor-data")

ENGINE_MEASUREMENT = "sensor_telemetry"
MAX_HISTORY = 500
DEFAULT_HISTORY = 100


def _get_influx() -> InfluxDBClient:
    if not INFLUXDB_TOKEN:
        raise HTTPException(status_code=500, detail="INFLUXDB_TOKEN not configured")
    return InfluxDBClient(url=INFLUXDB_URL, token=INFLUXDB_TOKEN, org=INFLUXDB_ORG)


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


def _flux_time(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def _fetch_telemetry(
    client: InfluxDBClient,
    dataset_id: str,
    unit_id: str,
    run_id: str,
    start: datetime,
    stop: datetime,
    limit: int = 500,
) -> list[dict[str, Any]]:
    """Pivot sensor telemetry from InfluxDB into logical records."""
    sensors_filter = " or ".join(
        f'r._field == "{s}"' for s in (sorted(ZSCORE_SENSORS) + ["time_cycles"])
    )
    query = f'''from(bucket: "{INFLUXDB_BUCKET}")
  |> range(start: {_flux_time(start)}, stop: {_flux_time(stop)})
  |> filter(fn: (r) => r._measurement == "{ENGINE_MEASUREMENT}"
       and r.dataset_id == selectedDataset
       and r.unit_id == selectedUnit
       and r.run_id == selectedRun
       and ({sensors_filter}))
  |> pivot(rowKey: ["_time", "dataset_id", "unit_id", "run_id", "cycle"],
           columnKey: ["_field"], valueColumn: "_value")
  |> sort(columns: ["_time"])
  |> limit(n: {limit})'''

    records = []
    parameters = {"selectedDataset": dataset_id, "selectedUnit": unit_id, "selectedRun": run_id}
    for table in client.query_api().query(query, params=parameters):
        for rec in table.records:
            row = dict(rec.values)
            row["timestamp"] = rec.get_time().astimezone(timezone.utc).isoformat()
            records.append(row)
    return records


# ---------------------------------------------------------------------------
# Endpoints
# ---------------------------------------------------------------------------

@router.get("/api/anomalies")
def list_anomalies(
    dataset_id: str = Query(...),
    unit_id: str = Query(...),
    run_id: str | None = Query(default=None),
    limit: int = Query(default=DEFAULT_HISTORY, ge=1, le=MAX_HISTORY),
    offset: int = Query(default=0, ge=0),
    severity: str | None = Query(default=None),
    detection_method: str | None = Query(default=None),
    status: str | None = Query(default=None),
    db: Session = Depends(get_db),
    user: User = Depends(require_role(UserRole.ADMIN, UserRole.MAINTENANCE_ENGINEER, UserRole.FLOOR_OPERATOR, UserRole.VIEWER)),
) -> dict[str, Any]:
    q = db.query(AnomalyRecord).filter(
        AnomalyRecord.dataset_id == dataset_id,
        AnomalyRecord.unit_id == unit_id,
    )
    if run_id:
        q = q.filter(AnomalyRecord.run_id == run_id)
    if severity:
        q = q.filter(AnomalyRecord.severity == severity)
    if detection_method:
        q = q.filter(AnomalyRecord.detection_method == detection_method)
    if status:
        q = q.filter(AnomalyRecord.status == status)
    grouped = dict(q.with_entities(AnomalyRecord.severity, func.count())
                   .group_by(AnomalyRecord.severity).all())
    rows = q.order_by(AnomalyRecord.cycle.desc(), AnomalyRecord.event_id.asc()).offset(offset).limit(limit).all()
    return {
        "total": sum(grouped.values()),
        "severity_counts": {level: grouped.get(level, 0) for level in SEVERITIES},
        "offset": offset,
        "limit": limit,
        "anomalies": [_anomaly_out(r) for r in rows],
    }


@router.post("/api/anomalies/detect")
def detect_and_persist(
    dataset_id: str = Query(...),
    unit_id: str = Query(...),
    run_id: str = Query(...),
    lookback_hours: float = Query(default=48.0, ge=0.5, le=720.0),
    db: Session = Depends(get_db),
    user: User = Depends(require_role(UserRole.ADMIN, UserRole.MAINTENANCE_ENGINEER)),
) -> dict[str, Any]:
    """Fetch stored telemetry for the given engine/run, run anomaly detection,
    persist new events, and return a summary."""
    stop  = _utc_now() + timedelta(hours=24)   # cover future-dated test data
    start = stop - timedelta(hours=lookback_hours + 24)

    client = _get_influx()
    try:
        records = _fetch_telemetry(client, dataset_id, unit_id, run_id, start, stop)
    finally:
        client.close()

    if not records:
        return {"message": "No telemetry found for the given parameters.", "new_events": 0, "anomalies": []}

    healthy: dict[Signal, set[int]] = defaultdict(set)

    def record_healthy(sensor: str, method: str, cycle: int) -> None:
        healthy[dataset_id, unit_id, run_id, sensor, method].add(cycle)

    events = detect_anomalies(records, dataset_id, unit_id, run_id, on_healthy=record_healthy)
    alert_outcomes: list[dict[str, str]] = []

    def bridge(created: list[AnomalyEvent]) -> None:
        alert_outcomes.extend(promote_new_anomalies(db, created))

    try:
        result = log_anomaly_events(
            db, events, policy=SUPPRESSION_POLICY, healthy_cycles=healthy, on_created=bridge,
        )
    except EventPersistenceError as exc:
        logger.error("Anomaly event transaction failed (%s)", type(exc.__cause__).__name__)
        raise HTTPException(status_code=503, detail="Anomaly event persistence failed") from exc
    except ValueError as exc:
        logger.error("Anomaly detector produced invalid event data")
        raise HTTPException(status_code=500, detail="Invalid anomaly event data") from exc

    new_count = len(result.created)
    return {
        "message": f"Detection complete. {new_count} new anomaly events persisted.",
        "new_events": new_count,
        "total_detected": len(events),
        "anomalies": result.created[:50],
        "existing_events": len(result.existing),
        "conflicting_events": len(result.conflicts),
        "conflicting_event_ids": result.conflicts,
        "suppressed_events": len(result.suppressed),
        "suppressed": result.suppressed,
        "alerts_created": sum(item["outcome"] == "created" for item in alert_outcomes),
        "alert_promotions": alert_outcomes,
    }


@router.get("/api/anomalies/{event_id}")
def get_anomaly(
    event_id: str,
    db: Session = Depends(get_db),
    user: User = Depends(require_role(UserRole.ADMIN, UserRole.MAINTENANCE_ENGINEER, UserRole.FLOOR_OPERATOR, UserRole.VIEWER)),
) -> dict[str, Any]:
    rec = db.get(AnomalyRecord, event_id)
    if not rec:
        raise HTTPException(status_code=404, detail="Anomaly event not found")
    return _anomaly_out(rec)


def _anomaly_out(rec: AnomalyRecord) -> dict[str, Any]:
    return {
        "event_id": rec.event_id,
        "dataset_id": rec.dataset_id,
        "unit_id": rec.unit_id,
        "run_id": rec.run_id,
        "cycle": rec.cycle,
        "timestamp": rec.timestamp,
        "sensor": rec.sensor,
        "detection_method": rec.detection_method,
        "observed_value": rec.observed_value,
        "severity": rec.severity,
        "score": rec.score,
        "status": rec.status,
        "created_at": rec.created_at.isoformat() if rec.created_at else None,
    }
