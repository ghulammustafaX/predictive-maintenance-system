"""Completion and independent review."""
import pytest
from module10_work_order_checks import service, User, UserRole
from module10_assignment_checks import ENGINEER, order, update, log

REPORT = dict(work_performed="Inspected", findings="Wear", recommendations="Monitor",
              duration_minutes=25, parts_replaced="Bearing")
APPROVE = dict(outcome="approved", notes="Checked findings")


def started(service):
    path = order(service)
    assert update(service, path, assigned_engineer_id=ENGINEER).json()["status"] == "assigned"
    assert update(service, path, ENGINEER, status="in_progress").status_code == 200
    return path


def finish(service, path):
    result = update(service, path, ENGINEER, status="completed", completion=REPORT)
    assert result.status_code == 200, result.text
    assert result.json()["completed_by"] == ENGINEER and result.json()["completed_at"]
    assert result.json()["completion"] == REPORT


def test_return_and_verify(service):
    path = started(service)
    finish(service, path)
    rejected = update(service, path, review=dict(outcome="rejected", notes="Repeat")).json()
    assert rejected["status"] == "in_progress"
    finish(service, path)
    result = update(service, path, status="verified", review=APPROVE).json()
    assert result["status"] == "verified" and result["reviewed_by"] == "admin"
    assert result["reviewed_at"] and result["review"] == APPROVE
    assert update(service, path, status="cancelled").status_code == 409
    assert "rejected" in [e["action"] for e in log(service, path)]


@pytest.mark.parametrize("status", ["assigned","in_progress","completed","verified","planned"])
def test_invalid_transition(service, status):
    assert update(service, order(service), status=status).status_code == 409


@pytest.mark.parametrize("bad", [None, {}, REPORT | {"duration_minutes":0},
                                 REPORT | {"findings":" "}, REPORT | {"work_performed":None}])
def test_completion_required(service, bad):
    path = started(service)
    assert update(service, path, ENGINEER, status="completed", completion=bad).status_code == 422
    assert update(service, path, status="completed", completion=REPORT).status_code == 403


@pytest.mark.parametrize("role", ["viewer","floor_operator",ENGINEER])
def test_review_authorization(service, role):
    path = started(service)
    finish(service, path)
    assert update(service, path, role, review=APPROVE).status_code == 403
    assert update(service, path, status="verified").status_code == 409


def test_promoted_completer_cannot_approve(service):
    path = started(service)
    finish(service, path)
    with service[1].begin() as db:
        db.get(User, ENGINEER).role = UserRole.ADMIN
    assert update(service, path, ENGINEER, review=APPROVE).status_code == 403


def test_cancel(service):
    path = started(service)
    assert update(service, path, ENGINEER, status="cancelled").status_code == 200
    assert log(service, path)[-1]["action"] == "cancelled"
    assert update(service, path, status="in_progress").status_code == 409


def test_legacy_completed_requires_documentation(service):
    from app.work_orders import WorkOrder
    path = order(service)
    with service[1].begin() as db:
        db.get(WorkOrder, path.split("/")[-1]).status = "completed"
    assert update(service, path, review=APPROVE).status_code == 409
    result = update(service, path, review={"outcome":"rejected", "notes":"Missing report"})
    assert result.json()["status"] == "planned"
