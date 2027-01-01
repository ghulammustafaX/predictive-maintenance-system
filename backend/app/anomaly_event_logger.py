"""Transactional persistence and episode-based suppression for anomaly events."""

from __future__ import annotations

import hashlib
import json
from bisect import bisect_left
from collections import defaultdict
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime, timezone
from sys import float_info

from sqlalchemy import false, select, text, update
from sqlalchemy.dialects.postgresql import insert as postgres_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import Session

from app.anomaly_detector import AnomalyEvent, IDENTITY_FIELDS, SEVERITIES, anomaly_event_id
from app.models import AnomalyRecord

RunIdentity = tuple[str, str, str]
Signal = tuple[str, str, str, str, str]


class EventPersistenceError(RuntimeError):
    """The event transaction did not complete successfully."""


@dataclass(frozen=True)
class SuppressionPolicy:
    debounce_cycles: int = 3
    cooldown_cycles: int = 10
    recovery_cycles: int = 3
    escalation_steps: int = 1

    def __post_init__(self) -> None:
        if (any(type(value) is not int for value in (
                self.debounce_cycles, self.cooldown_cycles,
                self.recovery_cycles, self.escalation_steps))
                or not 0 <= self.debounce_cycles <= self.cooldown_cycles
                or self.recovery_cycles < 1
                or not 1 <= self.escalation_steps < len(SEVERITIES)):
            raise ValueError("Invalid anomaly suppression policy")


@dataclass
class EventLogResult:
    created: list[AnomalyEvent] = field(default_factory=list)
    existing: list[str] = field(default_factory=list)
    conflicts: list[str] = field(default_factory=list)
    suppressed: list[dict[str, str | int]] = field(default_factory=list)


def _utc_timestamp(value: str) -> str:
    parsed = datetime.fromisoformat(value)
    if parsed.utcoffset() is None:
        raise ValueError("Anomaly timestamp requires a timezone")
    return parsed.astimezone(timezone.utc).isoformat()


def _validate(event: AnomalyEvent) -> AnomalyEvent:
    if not isinstance(event, dict) or set(event) != AnomalyEvent.__required_keys__:
        raise ValueError("Anomaly event must contain the required fields")
    for key in (*IDENTITY_FIELDS, "sensor"):
        value = event[key]
        if not isinstance(value, str) or not value.strip() or "\x00" in value:
            raise ValueError(f"Invalid anomaly {key}")
    if type(event["cycle"]) is not int or not 1 <= event["cycle"] <= 2_147_483_647:
        raise ValueError("Invalid anomaly cycle")
    if event["detection_method"] not in ("zscore", "threshold", "isolation_forest"):
        raise ValueError("Invalid anomaly detection method")
    if event["severity"] not in SEVERITIES or event["status"] not in ("open", "resolved"):
        raise ValueError("Invalid anomaly severity or status")
    for key in ("observed_value", "score"):
        value = event[key]
        if (type(value) not in (int, float) or not -float_info.max <= value <= float_info.max
                or (key == "score" and value < 0)):
            raise ValueError(f"Invalid anomaly {key}")
    expected_id = anomaly_event_id(
        _identity(event), event["cycle"], event["sensor"], event["detection_method"],
    )
    if event["event_id"] != expected_id:
        raise ValueError("Anomaly event ID does not match its identity")
    try:
        timestamp = _utc_timestamp(event["timestamp"])
    except (TypeError, ValueError, OverflowError) as exc:
        raise ValueError("Invalid anomaly timestamp") from exc
    return {**event, "timestamp": timestamp}


def _identity(event: AnomalyEvent) -> RunIdentity:
    return event["dataset_id"], event["unit_id"], event["run_id"]


def _matches(existing: AnomalyRecord, event: AnomalyEvent) -> bool:
    # Status can change as part of the existing event lifecycle.
    try:
        timestamp = _utc_timestamp(existing.timestamp)
    except (TypeError, ValueError, OverflowError):
        return False
    return timestamp == event["timestamp"] and all(
        getattr(existing, key) == value
        for key, value in event.items()
        if key not in ("status", "timestamp")
    )


def _recovered(healthy_cycles: list[int], start: int, stop: int, required: int) -> bool:
    previous = start
    consecutive = 0
    for cycle in healthy_cycles[bisect_left(healthy_cycles, start + 1):]:
        if cycle >= stop:
            break
        consecutive = consecutive + 1 if cycle == previous + 1 else 1
        if consecutive >= required:
            return True
        previous = cycle
    return False


def _suppression_reason(
    event: AnomalyEvent,
    anchors: list[tuple[int, str, str]],
    healthy: list[int],
    policy: SuppressionPolicy,
) -> str | None:
    cycle, severity = event["cycle"], event["severity"]
    position = bisect_left(anchors, (cycle, "", ""))
    if position:
        previous_cycle, previous_severity, _ = anchors[position - 1]
        recovered = _recovered(healthy, previous_cycle, cycle, policy.recovery_cycles)
        critical_escalation = severity == "critical" and previous_severity != "critical"
        if not critical_escalation:
            distance = cycle - previous_cycle
            if distance < policy.debounce_cycles:
                return "debounce"
            if distance < policy.cooldown_cycles:
                return "cooldown"
            escalation = SEVERITIES.index(severity) - SEVERITIES.index(previous_severity)
            if not recovered and escalation < policy.escalation_steps:
                return "persistent_anomaly"
    if position < len(anchors):
        next_cycle, next_severity, _ = anchors[position]
        if (SEVERITIES.index(severity) <= SEVERITIES.index(next_severity)
                and not _recovered(healthy, cycle, next_cycle, policy.recovery_cycles)):
            return "historical_repeat"
    return None


def lock_anomaly_runs(db: Session, identities: list[RunIdentity]):
    dialect = db.get_bind().dialect.name
    if dialect == "postgresql":
        # Sort the lock keys to prevent deadlocks for batches spanning multiple runs.
        keys = {
            int.from_bytes(hashlib.sha256(json.dumps(identity).encode()).digest()[:8],
                           byteorder="big", signed=True)
            for identity in identities
        }
        for key in sorted(keys):
            db.execute(text("SELECT pg_advisory_xact_lock(:key)"), {"key": key})
        return postgres_insert
    if dialect == "sqlite":
        # Acquire the database's write lock before reading episode anchors.
        # A no-op UPDATE also works inside an existing session transaction.
        db.execute(update(AnomalyRecord).where(false()).values(status=AnomalyRecord.status))
        return sqlite_insert
    raise EventPersistenceError("Unsupported anomaly database dialect")


def log_anomaly_events(
    db: Session,
    events: list[AnomalyEvent],
    *,
    policy: SuppressionPolicy = SuppressionPolicy(),
    healthy_cycles: dict[Signal, set[int]] | None = None,
    on_created: Callable[[list[AnomalyEvent]], None] | None = None,
) -> EventLogResult:
    """Validate and persist a batch in one transaction owned by this operation.

    Recovery evidence comes from the configured detector evaluating persisted
    telemetry. Unknown or unevaluated cycles must be omitted from healthy_cycles.
    on_created can stage dependent writes in this same transaction.
    """
    result = EventLogResult()
    pending: dict[str, AnomalyEvent] = {}
    ambiguous = set()
    for raw in events:
        event = _validate(raw)
        event_id = event["event_id"]
        if event_id in pending and pending[event_id] != event:
            ambiguous.add(event_id)
        pending[event_id] = event
    result.conflicts.extend(sorted(ambiguous))
    ordered = sorted(
        (event for key, event in pending.items() if key not in ambiguous),
        key=lambda event: (*_identity(event), event["cycle"], event["event_id"]),
    )
    if not ordered:
        return result
    identities = sorted({_identity(event) for event in ordered})
    healthy = {signal: sorted(cycles) for signal, cycles in (healthy_cycles or {}).items()}
    anchors: dict[Signal, list[tuple[int, str, str]]] = defaultdict(list)
    try:
        insert = lock_anomaly_runs(db, identities)
        for dataset, unit, run in identities:
            previous = db.scalars(select(AnomalyRecord).where(
                AnomalyRecord.dataset_id == dataset, AnomalyRecord.unit_id == unit,
                AnomalyRecord.run_id == run,
            ).order_by(AnomalyRecord.cycle, AnomalyRecord.severity, AnomalyRecord.event_id))
            for record in previous:
                signal = (dataset, unit, run, record.sensor, record.detection_method)
                anchors[signal].append((record.cycle, record.severity, record.event_id))

        for event in ordered:
            event_id = event["event_id"]
            existing = db.get(AnomalyRecord, event_id, populate_existing=True)
            if existing is not None:
                (result.existing if _matches(existing, event) else result.conflicts).append(event_id)
                continue
            signal = (*_identity(event), event["sensor"], event["detection_method"])
            signal_anchors = anchors[signal]
            reason = _suppression_reason(event, signal_anchors, healthy.get(signal, []), policy)
            if reason:
                result.suppressed.append({
                    "event_id": event_id, "sensor": event["sensor"], "cycle": event["cycle"],
                    "detection_method": event["detection_method"], "severity": event["severity"],
                    "reason": reason,
                })
                continue

            statement = insert(AnomalyRecord).values(**event).on_conflict_do_nothing(
                index_elements=[AnomalyRecord.event_id],
            ).returning(AnomalyRecord.event_id)
            if db.execute(statement).scalar_one_or_none() is None:
                existing = db.get(AnomalyRecord, event_id, populate_existing=True)
                (result.existing if existing is not None and _matches(existing, event)
                 else result.conflicts).append(event_id)
                continue
            anchor = (event["cycle"], event["severity"], event_id)
            signal_anchors.insert(bisect_left(signal_anchors, anchor), anchor)
            result.created.append(event)
        if on_created is not None and result.created:
            on_created(result.created)
        db.commit()
    except (SQLAlchemyError, EventPersistenceError) as exc:
        try:
            db.rollback()
        except SQLAlchemyError:
            # The dependency closes this session even if the connection was lost.
            pass
        raise EventPersistenceError("Anomaly event persistence failed") from exc
    return result