"""Offline integration checks for the Module 07 event transaction."""

from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
from unittest.mock import MagicMock

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlalchemy import create_engine, event as sqlalchemy_event, select
from sqlalchemy.exc import OperationalError
from sqlalchemy.orm import Session

from module07_detection_checks import IDENTITY
from app.anomaly_detector import AnomalyEvent, anomaly_event_id
from app.anomaly_event_logger import EventPersistenceError, log_anomaly_events
from app.models import Alert, AlertAudit, AnomalyRecord, UserRole
from app.rbac import get_current_user
from app.routers import anomalies


@pytest.fixture
def event_db(tmp_path):
    engine = create_engine(f"sqlite:///{(tmp_path / 'events.db').as_posix()}")
    AnomalyRecord.__table__.create(engine)
    Alert.__table__.create(engine)
    AlertAudit.__table__.create(engine)
    try:
        yield engine
    finally:
        engine.dispose()


def candidate(
    cycle=1, *, identity=IDENTITY, sensor="sensor_2", method="threshold", severity="low",
) -> AnomalyEvent:
    dataset, unit, run = identity
    return {
        "event_id": anomaly_event_id(identity, cycle, sensor, method),
        "dataset_id": dataset, "unit_id": unit, "run_id": run, "cycle": cycle,
        "timestamp": "2026-01-02T00:00:00+00:00", "sensor": sensor,
        "detection_method": method, "severity": severity,
        "observed_value": 660.0, "score": 0.3, "status": "open",
    }


def write(engine, events, **kwargs):
    with Session(engine) as db:
        return log_anomaly_events(db, events, **kwargs)


def stored(engine):
    with Session(engine) as db:
        return list(db.scalars(select(AnomalyRecord).order_by(AnomalyRecord.cycle)))


def parallel(engine, first, second):
    barrier = Barrier(2, timeout=10)

    def submit(event):
        with Session(engine) as db:
            barrier.wait()
            return log_anomaly_events(db, [event])

    with ThreadPoolExecutor(max_workers=2) as executor:
        jobs = [executor.submit(submit, record) for record in (first, second)]
        return [job.result(timeout=15) for job in jobs]


def test_insert_and_idempotent_replay(event_db):
    sample = candidate()
    result = write(event_db, [sample, sample])
    assert result.created == [sample]
    assert not result.existing and not result.conflicts and not result.suppressed
    result = write(event_db, [sample])
    assert result.existing == [sample["event_id"]] and not result.created
    record, = stored(event_db)
    assert all(getattr(record, field) == value for field, value in sample.items())


def test_conflicts_do_not_overwrite_existing_rows(event_db):
    sample = candidate()
    write(event_db, [sample])
    changed = dict(sample, observed_value=800)
    result = write(event_db, [changed])
    assert result.conflicts == [sample["event_id"]]
    record, = stored(event_db)
    assert record.observed_value == sample["observed_value"]


def test_ambiguous_unstored_duplicate_rejects_both_candidates(event_db):
    sample = candidate()
    result = write(event_db, [sample, dict(sample, severity="high")])
    assert result.conflicts == [sample["event_id"]]
    assert stored(event_db) == []


def test_concurrent_duplicate_insertion(event_db):
    sample = candidate()
    results = parallel(event_db, sample, sample)
    assert sorted(len(result.created) for result in results) == [0, 1]
    assert sorted(len(result.existing) for result in results) == [0, 1]
    assert len(stored(event_db)) == 1


def test_concurrent_conflict_preserves_one_writer(event_db):
    sample = candidate()
    results = parallel(event_db, sample, dict(sample, observed_value=900))
    assert sorted(len(result.created) for result in results) == [0, 1]
    assert sorted(len(result.conflicts) for result in results) == [0, 1]
    record, = stored(event_db)
    assert record.observed_value in (660, 900)


@pytest.mark.parametrize("invalid", [
    {"cycle": 0}, {"event_id": "invalid"}, {"timestamp": "2026-01-02T00:00:00"},
    {"timestamp": "broken"}, {"observed_value": float("nan")}, {"score": float("inf")},
    {"score": -1}, {"run_id": ""}, {"status": "unknown"}, {"severity": "warning"},
    {"detection_method": "unknown"}, {"sensor": "bad\x00sensor"}, {"cycle": True},
])
def test_invalid_event_rejects_batch(event_db, invalid):
    with pytest.raises(ValueError):
        write(event_db, [candidate(), dict(candidate(2), **invalid)])
    assert stored(event_db) == []


def test_database_failure_rolls_back_prior_inserts(event_db):
    inserts = 0

    def fail_second_insert(conn, cursor, statement, parameters, context, executemany):
        nonlocal inserts
        if statement.startswith("INSERT INTO anomaly_records"):
            inserts += 1
            if inserts == 2:
                raise OperationalError(statement, parameters, RuntimeError("test failure"))

    sqlalchemy_event.listen(event_db, "before_cursor_execute", fail_second_insert)
    records = [candidate(), candidate(sensor="sensor_3")]
    with pytest.raises(EventPersistenceError):
        write(event_db, records)
    assert inserts == 2 and stored(event_db) == []
    sqlalchemy_event.remove(event_db, "before_cursor_execute", fail_second_insert)
    assert len(write(event_db, records).created) == 2


def test_connection_failure_rolls_back_session(tmp_path):
    engine = create_engine(f"sqlite:///{(tmp_path / 'missing' / 'events.db').as_posix()}")
    try:
        with Session(engine) as db, pytest.raises(EventPersistenceError) as failure:
            try:
                log_anomaly_events(db, [candidate()])
            finally:
                assert not db.in_transaction()
        assert isinstance(failure.value.__cause__, OperationalError)
    finally:
        engine.dispose()


def test_utc_timestamp_and_lifecycle_status(event_db):
    sample = candidate()
    equivalent = dict(sample, timestamp="2026-01-02T05:00:00+05:00")
    assert write(event_db, [equivalent]).created == [sample]
    with Session(event_db) as db:
        db.get(AnomalyRecord, sample["event_id"]).status = "resolved"
        db.commit()
    result = write(event_db, [sample])
    assert result.existing == [sample["event_id"]]
    record, = stored(event_db)
    assert (record.timestamp, record.status) == (sample["timestamp"], "resolved")


@pytest.fixture
def anomaly_api(event_db, monkeypatch):
    api = FastAPI()
    api.include_router(anomalies.router)

    def local_db():
        with Session(event_db) as db:
            yield db

    user = MagicMock(role=UserRole.MAINTENANCE_ENGINEER)
    api.dependency_overrides[anomalies.get_db] = local_db
    api.dependency_overrides[get_current_user] = lambda: user
    monkeypatch.setattr(anomalies, "_get_influx", lambda: MagicMock())
    monkeypatch.setattr(anomalies, "_fetch_telemetry", lambda *_: [
        {"cycle": cycle, "sensor_2": 720, "timestamp": "2026-01-02T00:00:00Z"}
        for cycle in (1, 2)
    ])
    with TestClient(api) as client:
        yield client, user


def detect_request(client):
    return client.post("/api/anomalies/detect", params=dict(zip(
        ("dataset_id", "unit_id", "run_id"), IDENTITY,
    )))


def test_api_compatibility_rbac_and_repeat_requests(anomaly_api):
    client, user = anomaly_api
    first = detect_request(client)
    assert first.status_code == 200
    body = first.json()
    assert {"message", "new_events", "total_detected", "anomalies"} <= body.keys()
    assert (body["new_events"], body["total_detected"], body["suppressed_events"]) == (1, 2, 1)
    assert body["suppressed"][0]["reason"] == "debounce"
    assert body["suppressed"][0]["severity"] == "critical"
    event, = body["anomalies"]
    second = detect_request(client).json()
    assert second["new_events"] == 0 and second["existing_events"] == 1
    user.role = UserRole.VIEWER
    assert detect_request(client).status_code == 403
    listed = client.get("/api/anomalies", params={"dataset_id": "FD001", "unit_id": "1"}).json()
    assert listed["total"] == 1
    fetched = client.get(f"/api/anomalies/{event['event_id']}").json()
    assert all(fetched[key] == value for key, value in event.items())
    assert "created_at" in fetched


def test_api_database_failure_is_reported(anomaly_api, event_db):
    client, _ = anomaly_api
    AnomalyRecord.__table__.drop(event_db)
    response = detect_request(client)
    assert response.status_code == 503
    assert response.json() == {"detail": "Anomaly event persistence failed"}

def test_api_recovers_from_replayed_healthy_telemetry(anomaly_api, monkeypatch):
    client, _ = anomaly_api
    monkeypatch.setattr(anomalies, "SUPPRESSION_POLICY", anomalies.SuppressionPolicy(
        debounce_cycles=1, cooldown_cycles=4, recovery_cycles=3,
    ))
    assert detect_request(client).json()["new_events"] == 1

    def recovered_telemetry(*_):
        return [
            {"cycle": cycle, "sensor_2": reading, "timestamp": "2026-01-02T00:00:00Z"}
            for cycle, reading in [(2, 720), (3, 600), (4, 600), (5, 600), (6, 720)]
        ]

    monkeypatch.setattr(anomalies, "_fetch_telemetry", recovered_telemetry)
    recovered = detect_request(client).json()
    assert recovered["new_events"] == 1
    assert [event["cycle"] for event in recovered["anomalies"]] == [6]
    assert detect_request(client).json()["existing_events"] == 1


def test_api_reports_conflicting_replay(anomaly_api, monkeypatch):
    client, _ = anomaly_api
    original, = detect_request(client).json()["anomalies"]
    monkeypatch.setattr(anomalies, "_fetch_telemetry", lambda *_: [
        {"cycle": 1, "sensor_2": 900, "timestamp": "2026-01-02T00:00:00Z"},
    ])
    result = detect_request(client).json()
    assert result["new_events"] == result["existing_events"] == 0
    assert result["conflicting_events"] == 1
    assert result["conflicting_event_ids"] == [original["event_id"]]
    fetched = client.get(f"/api/anomalies/{original['event_id']}").json()
    assert fetched["observed_value"] == original["observed_value"]
