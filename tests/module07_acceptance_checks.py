"""Module 07 acceptance against the real ASGI routes and authorization dependencies."""

from datetime import datetime, timezone
from secrets import token_hex
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlalchemy.orm import Session

from module07_event_logging_checks import candidate, event_db, write
from app.config import settings
from app.models import AnomalyRecord, RevokedToken, User, UserRole
from app.routers import alerts, anomalies
from app.security import create_access_token

TARGET = {"dataset_id": "FD001", "unit_id": "1", "run_id": "run-a"}


@pytest.fixture
def workflow(event_db, monkeypatch):
    User.__table__.create(event_db)
    RevokedToken.__table__.create(event_db)
    monkeypatch.setattr(settings, "JWT_SECRET", token_hex(32))
    monkeypatch.setattr(anomalies, "SUPPRESSION_POLICY",
                        anomalies.SuppressionPolicy())
    users = {role: role.value for role in UserRole}
    with Session(event_db) as db:
        for role, name in users.items():
            db.add(User(
                id=name, email=name + "@example.invalid", full_name=name, role=role,
                created_at=datetime(2026, 1, 2),
            ))
        db.commit()
    headers = {
        role: {"Authorization": "Bearer " + create_access_token(name, role.value)[0]}
        for role, name in users.items()
    }
    telemetry = []
    influx = MagicMock()

    def query(_flux, *, params):
        assert params == {
            "selectedDataset": TARGET["dataset_id"], "selectedUnit": TARGET["unit_id"],
            "selectedRun": TARGET["run_id"],
        }
        return [SimpleNamespace(records=[
            SimpleNamespace(values=row, get_time=lambda: datetime(2026, 1, 2, tzinfo=timezone.utc))
            for row in telemetry
        ])]

    influx.query_api.return_value.query.side_effect = query
    monkeypatch.setattr(anomalies, "_get_influx", lambda: influx)
    app = FastAPI()
    app.include_router(anomalies.router)
    app.include_router(alerts.router)

    def local_db():
        with Session(event_db) as db:
            yield db

    app.dependency_overrides[anomalies.get_db] = local_db
    with TestClient(app) as client:
        yield client, headers, telemetry


def test_filtered_statistics_pagination_and_event_detail(workflow, event_db):
    client, headers, _ = workflow
    viewer = headers[UserRole.VIEWER]
    records = [
        candidate(2, sensor="sensor_2", severity="high"),
        candidate(2, sensor="sensor_3", severity="high"),
        candidate(2, sensor="sensor_4", severity="medium"),
        candidate(2, sensor="sensor_5", severity="low", method="zscore"),
        candidate(2, identity=("FD001", "1", "second-run"), severity="critical"),
        candidate(2, identity=("FD002", "1", "run-a"), severity="critical"),
        candidate(2, identity=("FD001", "2", "run-a"), severity="critical"),
    ]
    write(event_db, records)
    with Session(event_db) as db:
        db.get(AnomalyRecord, records[2]["event_id"]).status = "resolved"
        db.commit()
    filters = {**TARGET, "detection_method": "threshold", "status": "open", "severity": "high", "limit": 1}
    page_one = client.get("/api/anomalies", params=filters, headers=viewer).json()
    page_two = client.get("/api/anomalies", params=filters | {"offset": 1}, headers=viewer).json()
    assert page_one["total"] == page_two["total"] == 2
    assert page_one["severity_counts"] == {"low": 0, "medium": 0, "high": 2, "critical": 0}
    ids = [page["anomalies"][0]["event_id"] for page in (page_one, page_two)]
    assert ids == sorted([records[0]["event_id"], records[1]["event_id"]])
    response = client.get("/api/anomalies/" + ids[0], headers=viewer)
    assert response.status_code == 200 and response.json()["event_id"] == ids[0]
    stats = client.get("/api/anomalies", params=TARGET, headers=viewer).json()
    assert stats["severity_counts"] == {"low": 1, "medium": 1, "high": 2, "critical": 0}
    resolved = client.get("/api/anomalies", params=TARGET | {"status": "resolved"}, headers=viewer).json()
    assert resolved["total"] == 1
    assert client.get("/api/anomalies/missing", headers=viewer).status_code == 404


def test_detect_escalate_acknowledge_resolve_and_deduplicate(workflow):
    client, headers, rows = workflow
    admin = headers[UserRole.ADMIN]
    engineer = headers[UserRole.MAINTENANCE_ENGINEER]
    rows.append({"cycle": 1, "sensor_2": 690})
    high = client.post("/api/anomalies/detect", params=TARGET, headers=engineer).json()
    assert high["alerts_created"] == 1
    initial_id = high["alert_promotions"][0]["alert_id"]
    rows.extend([{"cycle": 2, "sensor_2": 720}, {"cycle": 3, "sensor_2": 720}])
    critical = client.post("/api/anomalies/detect", params=TARGET, headers=engineer).json()
    assert critical["alerts_created"] == critical["suppressed_events"] == 1
    assert critical["suppressed"][0]["reason"] == "debounce"
    critical_id = critical["alert_promotions"][0]["alert_id"]
    replay = client.post("/api/anomalies/detect", params=TARGET, headers=engineer).json()
    assert replay["alerts_created"] == replay["new_events"] == 0
    listing = client.get("/api/alerts", headers=admin).json()
    assert {item["severity"] for item in listing["alerts"]} == {"high", "critical"}
    assert listing["total"] == 2
    assert all(item["alert_type"] == "anomaly" and item["source_event_id"] for item in listing["alerts"])
    first = client.post(f"/api/alerts/{initial_id}/acknowledge", json={}, headers=engineer)
    assert first.status_code == 200 and first.json()["acknowledged_at"]
    assert client.post(f"/api/alerts/{initial_id}/acknowledge", json={}, headers=engineer).status_code == 409
    last = client.post(f"/api/alerts/{initial_id}/resolve", json={}, headers=admin)
    assert last.status_code == 200 and last.json()["resolved_at"]
    assert client.get(f"/api/alerts/{critical_id}", headers=admin).json()["status"] == "open"


@pytest.mark.parametrize("severity", ["low", "medium"])
def test_manual_promotion_visible_and_idempotent(workflow, event_db, severity):
    client, headers, _ = workflow
    sample = candidate(severity=severity)
    write(event_db, [sample])
    engineer = headers[UserRole.MAINTENANCE_ENGINEER]
    path = "/api/alerts/from-anomaly/" + sample["event_id"]
    first = client.post(path, headers=engineer).json()
    replay = client.post(path, headers=engineer).json()
    assert first["triggered"] and not replay["triggered"]
    assert first["alert"] == replay["alert"]
    assert first["alert"]["source_event_id"] == sample["event_id"]
    assert client.get("/api/alerts", headers=engineer).json()["total"] == 1


@pytest.mark.parametrize("role", list(UserRole))
def test_real_role_permissions(workflow, event_db, role):
    client, headers, _ = workflow
    user = headers[role]
    sample = candidate()
    write(event_db, [sample])
    assert client.get("/api/anomalies", headers=user, params=TARGET).status_code == 200
    assert client.get("/api/anomalies/" + sample["event_id"], headers=user).status_code == 200
    assert client.get("/api/alerts", headers=user).status_code == 200
    writer = role in (UserRole.ADMIN, UserRole.MAINTENANCE_ENGINEER)
    assert client.post("/api/anomalies/detect", headers=user, params=TARGET).status_code == (200 if writer else 403)
    path = "/api/alerts/from-anomaly/" + sample["event_id"]
    admin = headers[UserRole.ADMIN]
    promotion = client.post(path, headers=user)
    assert promotion.status_code == (200 if writer else 403)
    alert = promotion.json()["alert"] if writer else client.post(path, headers=admin).json()["alert"]
    ack = client.post(f"/api/alerts/{alert['id']}/acknowledge", headers=user, json={})
    assert ack.status_code == (200 if writer else 403)
    resolve = client.post(f"/api/alerts/{alert['id']}/resolve", headers=user, json={})
    assert resolve.status_code == (200 if role is UserRole.ADMIN else 403)


def test_missing_and_expired_credentials(workflow, monkeypatch):
    client, _, _ = workflow
    with monkeypatch.context() as config:
        config.setattr(settings, "ACCESS_TOKEN_EXPIRE_MINUTES", -1)
        expired, _ = create_access_token(UserRole.ADMIN.value, UserRole.ADMIN.value)
    assert client.get("/api/anomalies", params=TARGET).status_code == 401
    assert client.get("/api/alerts", headers={"Authorization": "Bearer " + expired}).status_code == 401