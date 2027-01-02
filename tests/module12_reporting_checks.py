"""Authenticated reporting over temporary SQLite and mocked InfluxDB."""
from datetime import datetime
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
from fastapi.testclient import TestClient
from sqlalchemy.exc import OperationalError

from module10_work_order_checks import service, auth, UserRole, User, AnomalyRecord, create, WorkOrder
from app.database import get_db
from app.rbac import get_current_user
from app.routers import reports as api
from app.work_orders import WorkOrderHistory
from reporting import app

BASE = "/api/reports/"
DATES = {"start": "2025-01-01T03:00:00+03:00", "end": "2025-01-02T00:00:00Z"}


@pytest.fixture
def client(service, tmp_path, monkeypatch):
    monkeypatch.setenv("PMS_EVALUATION_DIR", str(tmp_path))
    monkeypatch.setitem(app.dependency_overrides, get_db, service[0].app.dependency_overrides[get_db])
    return TestClient(app, headers=auth())


@pytest.mark.parametrize("route", ["summary", "rul-trends", "anomalies", "maintenance", "model-performance"])
def test_authentication(client, route, monkeypatch):
    assert TestClient(app).get(BASE+route).status_code == 401
    for role in (UserRole.FLOOR_OPERATOR, UserRole.VIEWER):
        assert client.get(BASE+route, headers=auth(role.value)).status_code == 403
    monkeypatch.setitem(app.dependency_overrides, get_current_user, lambda: SimpleNamespace(role="other"))
    assert client.get(BASE+route).status_code == 403


@pytest.mark.parametrize("role", [UserRole.ADMIN, UserRole.MAINTENANCE_ENGINEER])
def test_summary(client, role):
    result = client.get(BASE+"summary", headers=auth(role.value), params=DATES)
    assert result.status_code == 200, result.text
    body = result.json()
    assert not body["model_performance"]["available"]
    assert not body["rul"]["available"] and body["rul"]["series"] == []
    assert body["maintenance"]["completion_rate"] is None
    assert body["anomalies"]["total"] == 1


@pytest.mark.parametrize("query", ["start=bad", "end=1700000000", "end=2025-01-01", "limit=501", "offset=-1",
                                   "offset=5001", "limit=0", "run_id=%22", "dataset_id=FD005",
                                   "unit_id=1", "engine_id=FD001-0", "unknown=1", "limit=2&limit=3",
                                   "engine_id=FD001-1&dataset_id=FD002",
                                   "start=2025-01-01T00:00:00Z&end=2025-03-01T00:00:00Z",
                                   "start=2025-01-01T00:00:00Z&end=2025-01-01T00:00:00Z"])
def test_invalid(client, query):
    assert client.get(BASE+"summary?"+query).status_code == 422


def test_anomalies(client, service):
    with service[1].begin() as db:
        for i, changes in enumerate([{}, {"timestamp": DATES["end"]}, {"unit_id": "2"},
                                     {"run_id": "b"}, {"dataset_id": "FD002"}]):
            db.add(AnomalyRecord(**(dict(event_id=str(i), dataset_id="FD001", unit_id="1",
                run_id="run-a", cycle=i+1, timestamp="2025-01-01T10:00:00+00:00", sensor="sensor_2",
                detection_method="threshold", observed_value=99, severity="low", score=2,
                status="resolved") | changes)))
    params = DATES | dict(engine_id="FD001-001", run_id="run-a")
    data = client.get(BASE+"anomalies", params=params).json()
    assert data["total"] == 2 and data["resolved"] == data["unresolved"] == 1
    assert data["severity"] == {"high": 1, "low": 1}
    assert data["sensor"] == {"sensor_2": 2} and data["detection_method"] == {"threshold": 2}
    assert data["weekly"] == {"2024-12-30": 2} and data["daily"] == {"2025-01-01": 2}
    assert data["engine"] == {"FD001-001": 2}
    assert client.get(BASE+"anomalies", params=DATES).json()["total"] == 5


def test_maintenance(client, service):
    for index, state in enumerate(api.STATES):
        order = create(service, title=f"engine maintenance {index}").json()
        with service[1].begin() as db:
            row = db.get(WorkOrder, order["id"])
            row.status = state
            row.assigned_engineer_id = "maintenance_engineer"
            row.completion = {"duration_minutes": 20 if state == "completed" else 40}
            row.created_at = datetime(2025, 1, 1)
            if state == "verified":
                row.completed_by, row.reviewed_by = "maintenance_engineer", "admin"
                db.add(WorkOrderHistory(order_id=row.id, version=1, sequence=99, actor_id="admin",
                                        occurred_at=row.created_at, action="rejected", details={}))
    data = client.get(BASE+"maintenance", params=DATES).json()
    assert data["total"] == 6 and data["eligible"] == 5
    assert data["status"] == dict.fromkeys(api.STATES, 1)
    assert data["completion_rate"] == .4 and data["verification_rate"] == .5
    assert data["average_duration_minutes"] == 30 and data["duration_count"] == 2
    assert data["engineer_workload"] == {"maintenance_engineer": 3}
    assert data["priority"] == {"low": 6} and data["rejected_reviews"] == 1
    assert client.get(BASE+"maintenance", params=DATES | dict(run_id="other")).json()["total"] == 0


def test_prediction_bounds(client, monkeypatch):
    params = DATES | dict(engine_id="FD001-1", run_id="a")
    assert client.get(BASE+"rul-trends", params=params).status_code == 200
    query = api.rul._rows.call_args.args[1]
    for part in ('r.dataset_id == "FD001"', 'r.unit_id == "001"', 'r.run_id == "a"',
                 '2025-01-01T00:00:00Z', 'group()', 'limit(n: 5001)'):
        assert part in query
    api.rul._rows.return_value = [{}] * 5000
    assert client.get(BASE+"rul-trends", params={"limit": 1}).status_code == 200
    api.rul._rows.return_value = [{}] * 5001
    for suffix in ("", "/export.csv", "/export.pdf"):
        response = client.get(BASE+"rul-trends"+suffix, params={"limit": 1},
                              headers={"Origin": "https://example.test"})
        assert response.status_code == 422
        assert response.headers["X-Report-Source-Limit"] == "5000"
        assert "X-Report-Source-Limit" in response.headers["access-control-expose-headers"]
        assert "Page size does not change" in response.json()["detail"]
    monkeypatch.setattr(api, "CAP", 0)
    assert client.get(BASE+"anomalies", params=DATES).status_code == 422


def test_failures(client, monkeypatch):
    api.rul.get_client.side_effect = RuntimeError("secret")
    result = client.get(BASE+"summary")
    assert result.status_code == 503 and "secret" not in result.text
    db = MagicMock()
    db.execute.side_effect = OperationalError("secret", None, Exception())
    monkeypatch.setitem(app.dependency_overrides, get_db, lambda: db)
    monkeypatch.setitem(app.dependency_overrides, get_current_user, lambda: User(role=UserRole.ADMIN))
    result = client.get(BASE+"maintenance")
    assert result.status_code == 503 and "secret" not in result.text


def test_openapi_preserves_routes_and_bearer_auth(client):
    paths = app.openapi()["paths"]
    assert "/api/work-orders" in paths and "/api/fleet/status" in paths
    routes = [v for k, v in paths.items() if k.startswith(BASE)]
    assert len(routes) == 6
    assert all(set(route) == {"get"} and route["get"]["security"] for route in routes)


def test_utc_prediction_page(client):
    base = dict(dataset_id="FD004", unit_id="1.0", run_id="run-a", cycle=3, rul=7.5)
    api.rul._rows.return_value = [
        base | dict(timestamp="2025-01-01T01:00:00+01:00"),
        base | dict(timestamp="2025-01-01T02:01:00Z", cycle=4, rul=5),
        base | dict(timestamp=DATES["end"]),
        base | dict(timestamp=DATES["start"], run_id="other")]
    params = DATES | dict(dataset_id="FD004", unit_id="1", run_id="run-a", offset=1, limit=1)
    data = client.get(BASE+"rul-trends", params=params).json()
    assert data["observations"]["total"] == 2
    latest, = data["observations"]["items"]
    assert latest["change"] == -2.5 and latest["model_version"] is None
    assert data["series"][0]["average"] == 6.25


def test_cancelled_and_missing_duration(client, service):
    order_id = create(service).json()["id"]
    with service[1].begin() as db:
        db.get(WorkOrder, order_id).status = "cancelled"
    result = client.get(BASE+"maintenance").json()
    assert result["eligible"] == 0 and result["completion_rate"] is None
    assert result["verification_rate"] is None and result["average_duration_minutes"] is None
    with service[1].begin() as db:
        row = db.get(WorkOrder, order_id)
        row.status, row.completion = "completed", {"duration_minutes": -20}
    result = client.get(BASE+"maintenance").json()
    assert result["completion_rate"] == 1 and result["verification_rate"] == 0
    assert result["duration_count"] == 0 and result["average_duration_minutes"] is None


def test_distinct_event_ids(client, monkeypatch):
    event = SimpleNamespace(event_id="same", dataset_id="FD004", unit_id="1.0",
                            timestamp=DATES["start"], severity="low", sensor="sensor_3",
                            status="open", detection_method="threshold")
    monkeypatch.setattr(api, "records", lambda *_: [event, event])
    data = client.get(BASE+"anomalies", params=DATES).json()
    assert data["total"] == 1 and data["engine"] == {"FD004-001": 1}


def test_uc10_reference_cohort(client, service):
    """UT-45 and UT-47 with the selected engine, twenty predictions and five events."""
    with service[1].begin() as db:
        for i in range(5):
            db.add(AnomalyRecord(event_id=f"engine5-{i}", dataset_id="FD001", unit_id="5",
                                 run_id="sample", cycle=i+1, timestamp=DATES["start"],
                                 sensor="sensor_2", detection_method="threshold",
                                 observed_value=100, severity="high", score=3))
    api.rul._rows.return_value = [
        dict(dataset_id="FD001", unit_id="5", run_id="sample", cycle=i+1, rul=100-i,
             timestamp=f"2025-01-01T00:{i:02d}:00Z", model_version="lstm_raw_sample")
        for i in range(20)]
    data = client.get(BASE+"summary", params=DATES | dict(engine_id="FD001-005")).json()
    assert data["rul"]["series"][0]["average"] == 90.5
    assert data["anomalies"]["total"] == 5


def test_fractional_anomaly_boundaries(client, service):
    with service[1].begin() as db:
        row = db.get(AnomalyRecord, "event")
        row.timestamp = "2025-01-01T00:00:00.500000+00:00"
    half = "2025-01-01T00:00:00.500000Z"
    before = client.get(BASE+"anomalies", params=DATES | dict(end=half)).json()
    after = client.get(BASE+"anomalies", params=DATES | dict(start=half)).json()
    assert not before["available"] and after["total"] == 1


def test_full_application_auth_inventory_and_anonymous_requests():
    from module08_rbac_checks import REPORTS, WORK_ORDERS, check_inventory

    check_inventory(app, WORK_ORDERS | REPORTS)
    anonymous = TestClient(app)
    for method, template in sorted(WORK_ORDERS | REPORTS):
        path = template.format(work_order_id="missing", report_type="summary", file_format="csv")
        response = anonymous.request(method, path, params=DATES)
        assert response.status_code == 401, (method, template)
        assert response.headers["WWW-Authenticate"] == "Bearer"
