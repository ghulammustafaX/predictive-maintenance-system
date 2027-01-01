"""History integrity and concurrency."""
from sqlalchemy import event
from sqlalchemy.exc import OperationalError

from module10_work_order_checks import service, auth, PATH, create
from module10_assignment_checks import ENGINEER, order, update, log, race
from module10_lifecycle_checks import started, finish, APPROVE
from app.work_orders import WorkOrderHistory


def test_history(service):
    path = started(service)
    update(service, path, priority="high")
    finish(service, path)
    update(service, path, review=APPROVE)
    entries = log(service, path)
    actors = {e["action"]: e["actor_id"] for e in entries}
    assert actors["completed"] == ENGINEER
    assert actors["verified"] == actors["created"] == actors["priority"] == "admin"
    assert all(e["occurred_at"] and "email" not in str(e) for e in entries)
    page = service[0].get(path+"/history?offset=1&limit=2", headers=auth("viewer")).json()
    assert page["history"] == entries[1:3] and page["total"] == len(entries)


def test_atomic_rollback(service):
    path = order(service)
    def fail(*args):
        raise OperationalError("synthetic", None, None)
    event.listen(WorkOrderHistory, "after_insert", fail)
    try:
        assert update(service, path, assigned_engineer_id=ENGINEER).status_code == 503
        assert create(service, unit_id="2").status_code == 503
    finally:
        event.remove(WorkOrderHistory, "after_insert", fail)
    assert len(log(service, path)) == 1
    assert service[0].get(path, headers=auth()).json()["assigned_engineer_id"] is None
    assert service[0].get(PATH, headers=auth()).json()["total"] == 1


def test_concurrent_updates(service):
    path = order(service)
    race(service, path, {"priority":"high"}, {"description":"changed"})
    assert len(log(service, path)) == 2
