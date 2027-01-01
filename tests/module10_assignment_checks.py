"""Offline assignment and workload checks."""
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from threading import Barrier

import pytest
from module10_work_order_checks import PATH, User, UserRole, auth, create, service

ENGINEER = "maintenance_engineer"


def add_engineer(service, name="second", active=True):
    with service[1].begin() as db:
        db.add(User(id=name, email=name+"@example.test", full_name="Test",
                    role=UserRole.MAINTENANCE_ENGINEER, is_active=active, is_verified=True))


def order(service, **fields):
    result = create(service, **fields)
    assert result.status_code == 201, result.text
    return PATH + "/" + result.json()["id"]


def update(service, path, actor="admin", **fields):
    return service[0].patch(path, headers=auth(actor), json=fields)


def log(service, path):
    return service[0].get(path+"/history", headers=auth()).json()["history"]


def race(service, path, first, second):
    ready = Barrier(2)

    def run(data):
        ready.wait(timeout=10)
        return update(service, path, expected_version=1, **data).status_code

    with ThreadPoolExecutor(2) as pool:
        assert sorted(pool.map(run, (first, second))) == [200, 409]


def test_assignment(service):
    add_engineer(service)
    path = order(service)
    assigned = update(service, path, assigned_engineer_id=ENGINEER).json()
    assert assigned["status"] == "assigned" and assigned["assigned_at"]
    assert assigned["assigned_by"] == "admin"
    assert update(service, path, assigned_engineer_id=ENGINEER).json() == assigned
    changed = update(service, path, assigned_engineer_id="second").json()
    assert changed["assigned_engineer_id"] == "second"
    assert update(service, path, ENGINEER, status="in_progress").status_code == 403
    assert [e["action"] for e in log(service, path)] == ["created","assigned","status","reassigned"]
    assert update(service, path, assigned_engineer_id=None).json()["status"] == "planned"


@pytest.mark.parametrize("name", ["disabled", "admin", "viewer", "floor_operator", "absent"])
def test_invalid_assignment(service, name):
    add_engineer(service, "disabled", False)
    path = order(service)
    assert update(service, path, assigned_engineer_id=name).status_code == 422
    assert len(log(service, path)) == 1


@pytest.mark.parametrize("actor", ["viewer", "floor_operator", ENGINEER])
def test_cannot_claim(service, actor):
    path = order(service)
    assert update(service, path, actor, assigned_engineer_id=ENGINEER).status_code == 403


def test_concurrent_reassignment(service):
    add_engineer(service)
    add_engineer(service, "third")
    path = order(service, assigned_engineer_id=ENGINEER)
    race(service, path, {"assigned_engineer_id":"second"}, {"assigned_engineer_id":"third"})
    assert sum(e["action"] == "reassigned" for e in log(service, path)) == 1


def test_workload(service):
    today = datetime.now(timezone.utc).date().isoformat()
    for fields in ({}, {"dataset_id":"FD002"}, {"unit_id":"2"}, {"run_id":"other"}):
        order(service, assigned_engineer_id=ENGINEER, planned_date=today, **fields)
    path = order(service, assigned_engineer_id=ENGINEER, title="Other")
    update(service, path, ENGINEER, status="in_progress")
    scope = dict(dataset_id="FD001", unit_id="1", run_id="run-a", assigned_engineer_id=ENGINEER)
    def get(suffix="", **params):
        return service[0].get(PATH+suffix, headers=auth(), params=scope | params)
    assert get(pending=True, upcoming_days=0).json()["total"] == 1
    assert get(status="in_progress").json()["total"] == 1
    counts = get("/workload").json()["engineers"][0]
    assert counts["planned"] == counts["in_progress"] == 1
    assert get("/workload", offset=1).json()["engineers"] == []
    assert get("/workload", limit=201).status_code == 422
