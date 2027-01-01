"""Offline verification of automatic and manual anomaly promotion."""

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from threading import Barrier
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
from fastapi import FastAPI, HTTPException
from fastapi.testclient import TestClient
from sqlalchemy import select
from sqlalchemy.orm import Session

from module07_event_logging_checks import candidate, event_db, stored, write
from app.anomaly_alert_bridge import promote_new_anomalies
from app.models import Alert, AlertAudit, UserRole
from app.rbac import get_current_user
from app.routers import alerts, anomalies


def automatic(engine, events):
    outcomes = []
    with Session(engine) as db:
        from app.anomaly_event_logger import log_anomaly_events

        result = log_anomaly_events(
            db, events, on_created=lambda rows: outcomes.extend(promote_new_anomalies(db, rows)),
        )
    return result, outcomes


def manual(engine, event_id):
    with Session(engine) as db:
        return alerts.alert_from_anomaly(event_id, db=db, user=SimpleNamespace(id="maintainer"))


def read(engine, model):
    with Session(engine) as db:
        return list(db.scalars(select(model)))


def test_automatic_severity_priority_and_provenance(event_db):
    low = candidate(sensor="sensor_3")
    high = candidate(sensor="sensor_4", severity="high")
    critical = candidate(sensor="sensor_7", severity="critical")
    result, outcomes = automatic(event_db, [low, high, critical])
    assert len(result.created) == 3
    assert [item["outcome"] for item in outcomes] == ["created", "dedup_or_cooldown"]
    alert, = read(event_db, Alert)
    audit, = read(event_db, AlertAudit)
    assert (alert.source_event_id, alert.severity, alert.status) == (critical["event_id"], "critical", "open")
    assert (alert.alert_type, alert.dataset_id, alert.unit_id, alert.run_id, alert.cycle) == (
        "anomaly", "FD001", "1", "run-a", 1,
    )
    assert "sensor_7" in alert.message and "threshold" in alert.message
    assert (audit.alert_id, audit.action, audit.user_id) == (alert.id, "created", None)
    result, outcomes = automatic(event_db, [low, high, critical])
    assert len(result.existing) == 3 and not outcomes
    assert manual(event_db, critical["event_id"])["alert"]["id"] == alert.id
    assert len(read(event_db, AlertAudit)) == 1


def test_critical_escalation_and_duplicate_critical(event_db):
    high = candidate(1, severity="high")
    critical = candidate(2, severity="critical")
    second = candidate(3, sensor="sensor_3", severity="critical")
    assert automatic(event_db, [high])[1][0]["outcome"] == "created"
    assert automatic(event_db, [critical])[1][0]["outcome"] == "created"
    assert automatic(event_db, [second])[1][0]["outcome"] == "dedup_or_cooldown"
    assert {row.severity for row in read(event_db, Alert)} == {"high", "critical"}
    assert len(read(event_db, AlertAudit)) == 2


def test_stage2_suppressed_event_cannot_promote(event_db):
    first = candidate(1, severity="critical")
    suppressed = candidate(2, severity="critical")
    result, outcomes = automatic(event_db, [first, suppressed])
    assert result.suppressed[0]["event_id"] == suppressed["event_id"]
    assert [item["event_id"] for item in outcomes] == [first["event_id"]]
    with pytest.raises(HTTPException) as error:
        manual(event_db, suppressed["event_id"])
    assert error.value.status_code == 404


@pytest.mark.parametrize("identity", [("FD002", "1", "run-a"), ("FD001", "2", "run-a"), ("FD001", "1", "run-b")])
def test_automatic_run_isolation(event_db, identity):
    events = [candidate(severity="high"), candidate(identity=identity, severity="high")]
    assert all(item["outcome"] == "created" for item in automatic(event_db, events)[1])
    assert len(read(event_db, Alert)) == 2


def test_manual_legacy_promotion_and_resolved_cooldown(event_db, monkeypatch):
    monkeypatch.setattr("app.anomaly_alert_bridge.COOLDOWN_MINUTES", 60)
    first = candidate()
    second = candidate(sensor="sensor_3")
    write(event_db, [first, second])
    initial = manual(event_db, first["event_id"])
    assert initial["triggered"]
    assert not manual(event_db, second["event_id"])["triggered"]
    with Session(event_db) as db:
        alert = db.get(Alert, initial["alert"]["id"])
        alert.status = "resolved"
        alert.resolved_at = datetime.now(timezone.utc).replace(tzinfo=None)
        db.commit()
    repeated = manual(event_db, first["event_id"])
    assert not repeated["triggered"] and repeated["alert"]["status"] == "resolved"
    assert not manual(event_db, second["event_id"])["triggered"]
    with Session(event_db) as db:
        alert = db.get(Alert, initial["alert"]["id"])
        alert.resolved_at -= timedelta(minutes=61)
        db.commit()
    assert manual(event_db, second["event_id"])["triggered"]
    assert {entry.user_id for entry in read(event_db, AlertAudit)} == {"maintainer"}


@pytest.mark.parametrize("same_event", [True, False])
def test_concurrent_manual_promotions(event_db, same_event):
    first = candidate()
    second = first if same_event else candidate(sensor="sensor_3")
    write(event_db, [first, second])
    ready = Barrier(2, timeout=10)

    def submit(event_id):
        ready.wait()
        return manual(event_db, event_id)

    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(submit, (first["event_id"], second["event_id"])))
    assert sorted(result["triggered"] for result in results) == [False, True]
    assert len(read(event_db, Alert)) == len(read(event_db, AlertAudit)) == 1


def test_failed_audit_rolls_back_automatic_events_and_alerts(event_db):
    from app.anomaly_event_logger import EventPersistenceError

    sample = candidate(severity="high")
    AlertAudit.__table__.drop(event_db)
    with pytest.raises(EventPersistenceError):
        automatic(event_db, [sample])
    assert stored(event_db) == [] and read(event_db, Alert) == []
    AlertAudit.__table__.create(event_db)
    assert automatic(event_db, [sample])[1][0]["outcome"] == "created"


def test_failed_manual_audit_keeps_source_event(event_db):
    sample = candidate()
    write(event_db, [sample])
    AlertAudit.__table__.drop(event_db)
    with pytest.raises(HTTPException) as error:
        manual(event_db, sample["event_id"])
    assert error.value.status_code == 503
    assert len(stored(event_db)) == 1 and read(event_db, Alert) == []


def test_detection_and_manual_http_routes_share_bridge(event_db, monkeypatch):
    app = FastAPI()
    app.include_router(anomalies.router)
    app.include_router(alerts.router)

    def session():
        with Session(event_db) as db:
            yield db

    user = SimpleNamespace(id="maintainer", role=UserRole.MAINTENANCE_ENGINEER)
    app.dependency_overrides[anomalies.get_db] = session
    app.dependency_overrides[get_current_user] = lambda: user
    monkeypatch.setattr(anomalies, "_get_influx", lambda: MagicMock())
    monkeypatch.setattr(anomalies, "_fetch_telemetry", lambda *_: [
        {"cycle": 1, "sensor_2": 720, "timestamp": "2026-01-02T00:00:00Z"},
    ])
    params = {"dataset_id": "FD001", "unit_id": "1", "run_id": "run-a"}
    with TestClient(app) as client:
        response = client.post("/api/anomalies/detect", params=params)
        assert response.status_code == 200
        payload = response.json()
        assert payload["alerts_created"] == payload["new_events"] == 1
        promotion, = payload["alert_promotions"]
        endpoint = f"/api/alerts/from-anomaly/{promotion['event_id']}"
        manual_result = client.post(endpoint).json()
        assert not manual_result["triggered"]
        assert manual_result["alert"]["id"] == promotion["alert_id"]
        replay = client.post("/api/anomalies/detect", params=params).json()
        assert replay["alerts_created"] == replay["new_events"] == 0
        user.role = UserRole.VIEWER
        assert client.post(endpoint).status_code == 403
        assert client.get("/api/alerts").json()["total"] == 1

def test_manual_and_automatic_compete_for_same_run(event_db):
    previous = candidate(sensor="sensor_3", severity="high")
    incoming = candidate(sensor="sensor_4", severity="high")
    write(event_db, [previous])
    ready = Barrier(2, timeout=10)

    def auto_task():
        ready.wait()
        return automatic(event_db, [incoming])

    def manual_task():
        ready.wait()
        return manual(event_db, previous["event_id"])

    with ThreadPoolExecutor(max_workers=2) as pool:
        auto_job = pool.submit(auto_task)
        manual_job = pool.submit(manual_task)
        logged, promotions = auto_job.result(timeout=15)
        manually_created = manual_job.result(timeout=15)["triggered"]
    assert len(logged.created) == 1
    assert manually_created != (promotions[0]["outcome"] == "created")
    assert len(read(event_db, Alert)) == len(read(event_db, AlertAudit)) == 1


def test_existing_rul_route_deduplicates_independently(event_db):
    payload = alerts.ManualRulEvalRequest(
        dataset_id="FD001", unit_id="1", run_id="run-a", cycle=1, predicted_rul=1.0,
    )
    with Session(event_db) as db:
        assert alerts.evaluate_rul_and_alert(payload, db=db, user=None)["triggered"]
        assert not alerts.evaluate_rul_and_alert(payload, db=db, user=None)["triggered"]
    sample = candidate(severity="high")
    assert automatic(event_db, [sample])[1][0]["outcome"] == "created"
    assert {record.alert_type for record in read(event_db, Alert)} == {"anomaly", "rul_low"}
