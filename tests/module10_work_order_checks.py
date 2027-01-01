"""Offline HTTP checks using real PMS bearer authentication and file SQLite."""
import os
import secrets
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Barrier
from unittest.mock import MagicMock

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlalchemy import create_engine, event, select
from sqlalchemy.exc import OperationalError
from sqlalchemy.orm import sessionmaker

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "backend"))
from app.config import settings
from app.database import Base, get_db
from app.models import AnomalyRecord, User, UserRole
from app.routers import work_orders as api
from app.security import create_access_token
from app.work_orders import WorkOrder

PATH = "/api/work-orders"
TASK = dict(dataset_id="FD001", unit_id="001", run_id="run-a", title="Inspect bearings",
            description="Check bearing temperature", category="inspection", planned_date="2099-01-01")


def auth(name="admin"):
    token, _ = create_access_token(name, name)
    return {"Authorization": "Bearer " + token}


@pytest.fixture
def service(tmp_path, monkeypatch):
    monkeypatch.setattr(settings, "JWT_SECRET", secrets.token_urlsafe(48))
    engine = create_engine("sqlite:///" + (tmp_path / "orders.db").as_posix(),
                           connect_args={"check_same_thread": False})
    @event.listens_for(engine, "connect")
    def enable_keys(conn, _):
        conn.execute("PRAGMA foreign_keys=ON")

    Base.metadata.create_all(engine)
    sessions = sessionmaker(engine, autoflush=False)
    with sessions.begin() as db:
        for role in UserRole:
            db.add(User(id=role.value, full_name="Test", email=role.value+"@example.test",
                        role=role, is_verified=True))
        db.add(AnomalyRecord(event_id="event", dataset_id="FD001", unit_id="1", run_id="run-a",
                             cycle=20, timestamp="2025-01-01T00:00:00Z", sensor="sensor_2",
                             detection_method="threshold", observed_value=700, severity="high", score=3))

    def connection():
        with sessions() as db:
            yield db

    app = FastAPI()
    app.include_router(api.router)
    app.dependency_overrides[get_db] = connection
    monkeypatch.setattr(api.rul, "get_client", MagicMock())
    monkeypatch.setattr(api.rul, "_rows", MagicMock(return_value=[]))
    with TestClient(app) as client:
        yield client, sessions
    engine.dispose()


def create(service, **changes):
    return service[0].post(PATH, headers=auth(), json=TASK | changes)


def test_create_and_sources(service):
    result = create(service, anomaly_event_id="event", assigned_engineer_id="maintenance_engineer")
    assert result.status_code == 201, result.text
    data = result.json()
    assert data["priority"] == "high" and data["status"] == "planned"
    assert data["anomaly_event_id"] == "event" and data["prediction"] is None
    assert data["unit_id"] == "1" and data["created_at"] == data["updated_at"]
    assert service[0].get(PATH+"/"+data["id"], headers=auth()).json() == data


@pytest.mark.parametrize("field", ["unit_id", "dataset_id", "run_id", "title", "description",
                                   "category", "planned_date"])
def test_required_fields(service, field):
    data = TASK.copy()
    del data[field]
    assert service[0].post(PATH, headers=auth(), json=data).status_code == 422


@pytest.mark.parametrize("bad", [dict(unit_id=0), dict(dataset_id="FD999"), dict(title="   "),
                                 dict(run_id="bad run"), dict(description=""), dict(priority="critical"),
                                 dict(planned_date="2000-01-01"), dict(assigned_engineer_id="viewer"),
                                 dict(assigned_engineer_id="missing"), dict(anomaly_event_id="missing"),
                                 dict(anomaly_event_id="event", unit_id="2"),
                                 dict(anomaly_event_id="event", as_of_cycle=19),
                                 dict(use_prediction=True), dict(as_of_cycle=True)])
def test_reject_invalid(service, bad):
    assert create(service, **bad).status_code == 422


def test_duplicate_and_identity_filters(service):
    assert create(service).status_code == 201
    assert create(service, unit_id="1.0", title=" INSPECT   BEARINGS ").status_code == 409
    for change in (dict(dataset_id="FD002"), dict(unit_id="2"), dict(run_id="run-b")):
        assert create(service, **change).status_code == 201
    client = service[0]
    query = dict(dataset_id="FD001", unit_id="001", run_id="run-a", status="planned", priority="low")
    result = client.get(PATH, headers=auth(), params=query)
    assert result.status_code == 200 and result.json()["total"] == 1, result.text
    pages = [client.get(PATH, headers=auth(), params={"limit": 2, "offset": n}).json()
             for n in (0, 2, 0)]
    assert pages[0] == pages[2]
    assert len({x["id"] for page in pages for x in page["work_orders"]}) == 4
    for bad in ("limit=201", "offset=-1", "status=other", "priority=urgent", "bad=param"):
        assert client.get(PATH+"?"+bad, headers=auth()).status_code == 422


@pytest.mark.parametrize("role", list(UserRole))
def test_permissions(service, role):
    client = service[0]
    item = create(service, assigned_engineer_id="maintenance_engineer").json()
    path = PATH+"/"+item["id"]
    headers = auth(role.value)
    allowed = role in (UserRole.ADMIN, UserRole.MAINTENANCE_ENGINEER)
    assert client.get(PATH, headers=headers).status_code == 200
    assert client.get(path, headers=headers).status_code == 200
    assert client.post(PATH, headers=headers, json=TASK | {"unit_id": 2}).status_code == (201 if allowed else 403)
    assert client.patch(path, headers=headers, json={"status": "in_progress"}).status_code == (200 if allowed else 403)
    assert client.patch(path, headers=headers, json={"priority": "medium"}).status_code == (200 if role == UserRole.ADMIN else 403)


def test_unassigned_and_terminal(service):
    client = service[0]
    path = PATH+"/"+create(service).json()["id"]
    assert client.patch(path, headers=auth("maintenance_engineer"), json={"status":"cancelled"}).status_code == 403
    assert client.patch(path, headers=auth(), json={"status":"completed"}).status_code == 409
    assert client.patch(path, headers=auth(), json={"status":"cancelled"}).status_code == 200
    assert client.patch(path, headers=auth(), json={"description":"change"}).status_code == 409
    assert create(service).status_code == 201


def test_auth_required(service):
    client = service[0]
    path = PATH+"/"+create(service).json()["id"]
    for response in (client.get(PATH), client.get(path), client.post(PATH, json=TASK),
                     client.patch(path, json={"description":"change"})):
        assert response.status_code == 401


def test_concurrent_duplicate(service):
    ready = Barrier(2)
    def submit():
        ready.wait(timeout=10)
        return create(service).status_code
    with ThreadPoolExecutor(max_workers=2) as pool:
        results = [pool.submit(submit) for _ in range(2)]
        assert sorted(t.result() for t in results) == [201, 409]
    with service[1]() as db:
        assert len(list(db.scalars(select(WorkOrder)))) == 1


def test_rollback_after_insert(service):
    def fail(*args):
        raise OperationalError("write failure", None, None)
    event.listen(WorkOrder, "after_insert", fail)
    try:
        assert create(service).status_code == 503
    finally:
        event.remove(WorkOrder, "after_insert", fail)
    with service[1]() as db:
        assert db.scalar(select(WorkOrder)) is None
    assert create(service).status_code == 201


def test_backend_entrypoint():
    # Isolate application registration from legacy route inventory tests.
    subprocess.run(
        [sys.executable, "-B", "-c", """
from maintenance import app
paths = app.openapi()["paths"]
for path, methods in [("/api/work-orders", ("post", "get")),
                      ("/api/work-orders/{work_order_id}", ("get", "patch"))]:
    for method in methods:
        assert paths[path][method]["security"]
"""], cwd=Path(__file__).resolve().parents[1] / "backend", check=True,
        env=dict(os.environ, DATABASE_URL="sqlite://", APP_ENV="development",
                 SMTP_HOST="", ALERT_KAFKA_SERVERS=""), timeout=90)
