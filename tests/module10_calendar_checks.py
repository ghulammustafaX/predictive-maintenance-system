"""Calendar rendering in jsdom and real API date update tests on SQLite."""
from datetime import timedelta, datetime, timezone

import pytest

from module10_dashboard_checks import browser
from module10_assignment_checks import ENGINEER, order, update, log
from module10_work_order_checks import PATH, auth, service, WorkOrder


@pytest.mark.parametrize("mode", ["views", "late", "done", "reschedule", "decline", "conflict", "viewer", "empty"])
def test_calendar(mode):
    browser(mode, "maintenance-calendar")


def test_reschedule(service):
    path = order(service, assigned_engineer_id=ENGINEER)
    update(service, path, priority="critical")
    result = update(service, path, ENGINEER, planned_date="2099-02-11", expected_version=2)
    assert result.status_code == 200
    assert result.json()["priority"] == "critical" and result.json()["approved_by"] == "admin"
    event = log(service, path)[-1]
    assert event["actor_id"] == ENGINEER and event["occurred_at"]
    assert event["details"] == {"from":"2099-01-01", "to":"2099-02-11"}
    assert update(service, path, expected_version=2, planned_date="2099-02-12").status_code == 409
    for role in ("viewer", "floor_operator"):
        assert update(service, path, role, planned_date="2099-02-12").status_code == 403
    for bad in ("2099-02-29", "2099-01-01T10:15", "2000-01-01"):
        assert update(service, path, planned_date=bad).status_code == 422
    assert update(service, path, ENGINEER, status="in_progress").status_code == 200
    assert update(service, path, planned_date="2099-02-12").status_code == 409


def test_overdue(service):
    path = order(service)
    with service[1].begin() as db:
        db.get(WorkOrder, path.split("/")[-1]).planned_date = datetime.now(timezone.utc).date()-timedelta(days=1)
    def overdue():
        return service[0].get(PATH+"?overdue=true", headers=auth()).json()["total"]
    assert overdue() == 1
    assert update(service, path, status="cancelled").status_code == 200
    assert overdue() == 0
