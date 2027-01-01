"""Module 09 state transitions against the actual router and temporary SQLite."""
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta
from threading import Barrier
from types import SimpleNamespace

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlalchemy import select

from module09_rul_alert_checks import sessions, feed, rows
from app import rul_alerts
from app.database import get_db
from app.models import Alert, AlertAudit, UserRole
from app.rbac import get_current_user
from app.routers import alerts


@pytest.fixture
def api(sessions):
    actor = SimpleNamespace(id="actor", role=UserRole.ADMIN)

    def override():
        with sessions() as db:
            yield db

    app = FastAPI()
    app.include_router(alerts.router)
    app.dependency_overrides[get_db] = override
    app.dependency_overrides[get_current_user] = lambda: actor
    client = TestClient(app)
    yield client, actor
    client.close()


@pytest.fixture
def path(sessions):
    feed(sessions, {})
    return "/api/alerts/" + rows(sessions)[0].id


@pytest.mark.parametrize("role", list(UserRole))
@pytest.mark.parametrize("action", ["acknowledge", "resolve"])
def test_roles(api, path, sessions, role, action):
    client, actor = api
    actor.role = role
    allowed = role == UserRole.ADMIN or (
        action == "acknowledge" and role == UserRole.MAINTENANCE_ENGINEER)
    result = client.post(path + "/" + action, json={"note": "checked"})
    assert result.status_code == (200 if allowed else 403)
    events = rows(sessions, AlertAudit)
    assert len(events) == 1 + int(allowed)
    if allowed:
        entry, = [e for e in events if e.action != "created"]
        assert (entry.action, entry.user_id, entry.detail) == (action + "d", actor.id, "checked")
        assert result.json()["status"] == entry.action


def test_invalid_transitions_and_missing(api, path, sessions):
    client, _ = api
    for action, code in [("acknowledge", 200), ("acknowledge", 409), ("resolve", 200),
                         ("resolve", 409), ("acknowledge", 409)]:
        assert client.post(path + "/" + action, json={}).status_code == code
    assert client.post("/api/alerts/missing/resolve", json={}).status_code == 404
    assert len(rows(sessions, AlertAudit)) == 3
    assert rows(sessions)[0].status == "resolved"


@pytest.mark.parametrize("action", ["acknowledge", "resolve"])
def test_failed_audit_rolls_back(api, path, sessions, action):
    AlertAudit.__table__.drop(sessions.kw["bind"])
    assert api[0].post(path + "/" + action, json={}).status_code == 503
    alert, = rows(sessions)
    assert (alert.status, alert.acknowledged_at, alert.resolved_at) == ("open", None, None)


def test_concurrent_acknowledgement(api, path, sessions):
    ready = Barrier(2)

    def post():
        ready.wait(timeout=5)
        return api[0].post(path + "/acknowledge", json={}).status_code

    with ThreadPoolExecutor(max_workers=2) as pool:
        tasks = [pool.submit(post) for _ in range(2)]
        assert sorted(t.result() for t in tasks) == [200, 409]
    assert len(rows(sessions, AlertAudit)) == 2


def test_cooldown_boundary_and_escalation(sessions, monkeypatch):
    now = datetime(2026, 1, 1, 12)
    monkeypatch.setattr(rul_alerts, "datetime", SimpleNamespace(now=lambda tz: now))
    monkeypatch.setattr(rul_alerts, "COOLDOWN_MINUTES", 10)
    feed(sessions, {})
    with sessions.begin() as db:
        alert = db.scalar(select(Alert))
        alert.status, alert.resolved_at = "resolved", now - timedelta(minutes=10)
    assert feed(sessions, {}, cycle=43) == "suppressed"
    now += timedelta(microseconds=1)
    assert feed(sessions, {}, cycle=43) == "created"
    assert feed(sessions, {}, cycle=43) == "stale"
    assert feed(sessions, {}, cycle=44, rul=1) == "created"
    assert feed(sessions, {}, cycle=45, rul=1) == "suppressed"
    assert len(rows(sessions)) == 3
