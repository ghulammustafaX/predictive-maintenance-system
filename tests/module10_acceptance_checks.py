"""Integrated maintenance acceptance with temporary SQLite and synthetic evidence."""
from pathlib import Path

import pytest
from sqlalchemy import func, select
from sqlalchemy.dialects import postgresql
from sqlalchemy.schema import CreateIndex, CreateTable

from module10_assignment_checks import ENGINEER, log, update
from module10_lifecycle_checks import APPROVE, REPORT
from module10_priority_checks import point
from module10_work_order_checks import PATH, AnomalyRecord, User, UserRole, api, auth, create, service
from app.anomaly_alert_bridge import promote_anomaly
from app.models import Alert, AlertAudit
from app.rul_alerts import evaluate
from app.work_orders import WorkOrder, WorkOrderHistory

ROOT = Path(__file__).resolve().parents[1]


def promote(service):
    with service[1].begin() as db:
        return promote_anomaly(db, db.get(AnomalyRecord, "event")).alert.id


def test_complete_maintenance_chain(service):
    client, sessions = service
    source = promote(service)
    api.rul._rows.return_value = [point(20, 25)]
    response = create(service, source_alert_id=source, use_prediction=True, as_of_cycle=20)
    assert response.status_code == 201, response.text
    item = response.json()
    assert item["priority"] == "critical" and item["original_reason"]["basis"] == "rul"
    assert item["anomaly_event_id"] == "event" and item["original_reason"]["source_alert_id"] == source
    path = PATH + "/" + item["id"]
    assert create(service, source_alert_id=source).status_code == 409
    for role in ("viewer", "floor_operator"):
        assert update(service, path, role, assigned_engineer_id=ENGINEER).status_code == 403
    assert update(service, path, status="completed").status_code == 409
    assert update(service, path, expected_version=1, assigned_engineer_id=ENGINEER).status_code == 200
    assert update(service, path, ENGINEER, expected_version=1, planned_date="2099-02-01").status_code == 409
    assert update(service, path, ENGINEER, expected_version=2, planned_date="2099-02-01").status_code == 200
    assert update(service, path, ENGINEER, status="in_progress").status_code == 200
    assert update(service, path, ENGINEER, status="completed", completion=REPORT).status_code == 200
    assert update(service, path, ENGINEER, review=APPROVE).status_code == 403
    result = update(service, path, review=APPROVE).json()
    assert result["status"] == "verified" and result["original_reason"] == item["original_reason"]
    assert result["completion"] == REPORT and result["reviewed_by"] != result["completed_by"]
    assert update(service, path, review=APPROVE).status_code == 409
    history = log(service, path)
    assert [e["action"] for e in history] == [
        "created", "assigned", "status", "planned_date", "status",
        "completed", "status", "verified", "status"]
    assert history[0]["details"]["source_alert_id"] == source
    for role in UserRole:
        assert client.get(path+"/history", headers=auth(role.value)).json()["history"] == history
    with sessions() as db:
        for model in (WorkOrder, AnomalyRecord, Alert, AlertAudit):
            assert db.scalar(select(func.count()).select_from(model)) == 1
        assert db.get(Alert, source).status == db.get(AnomalyRecord, "event").status == "open"


@pytest.mark.parametrize("days,cycle,expected", [(-1, 20, 201), (-31, 20, 422), (-1, 19, 422), (1, 20, 422)])
def test_rul_alert_requires_matching_prediction(service, days, cycle, expected):
    with service[1].begin() as db:
        source = evaluate(db, ("FD001", "1", "run-a"), 20, 15)[0].id
    api.rul._rows.return_value = [point(cycle, 15, days)]
    response = create(service, source_alert_id=source)
    assert response.status_code == expected
    if expected == 201:
        assert response.json()["priority"] == "critical"
        assert response.json()["original_reason"]["source_alert_id"] == source


@pytest.mark.parametrize("changes", [{"run_id":"other"}, {"dataset_id":"FD002"}, {"unit_id":"2"},
                                     {"anomaly_event_id":"other"}, {"as_of_cycle":19}])
def test_foreign_or_future_alert(service, changes):
    assert create(service, source_alert_id=promote(service), **changes).status_code == 422


def test_disabled_and_resolved(service):
    source = promote(service)
    with service[1].begin() as db:
        db.get(Alert, source).status = "resolved"
        db.get(User, ENGINEER).is_active = False
    assert create(service, source_alert_id=source).status_code == 422
    assert create(service, assigned_engineer_id=ENGINEER).status_code == 422
    assert service[0].get(PATH, headers=auth(ENGINEER)).status_code == 401


def test_navigation():
    dashboard = ROOT / "frontend/dashboard"
    for page in ("index.html", "work-orders.html", "maintenance-calendar.html"):
        markup = (dashboard / page).read_text(encoding="utf8")
        assert "Auth.requireAuth()" in markup
        for link in ("work-orders.html", "maintenance-calendar.html", "users.html", "alerts.html"):
            assert f'href="{link}"' in markup


def test_postgres_ddl_contract():
    # Compare SQL text and compiled metadata without opening a database.
    dialect = postgresql.dialect()
    first, second = [(ROOT / "scripts" / name).read_text(encoding="utf8")
                     for name in ("migration_002_work_orders.sql", "migration_003_work_order_lifecycle.sql")]
    assert "CREATE TABLE IF NOT EXISTS work_orders" in first
    assert "DROP TABLE" not in second and "DELETE FROM" not in second
    sql = " ".join((first + second).split())
    for model in (WorkOrder, WorkOrderHistory):
        table = model.__table__
        ddl = " ".join(str(CreateTable(table).compile(dialect=dialect)).split())
        for column in table.columns:
            declaration = column.name + " " + column.type.compile(dialect=dialect)
            assert declaration in ddl and declaration in sql
        for fk in table.foreign_keys:
            name = f"REFERENCES {fk.column.table.name}({fk.column.name})"
            assert name.replace(" ", "") in sql.replace(" ", "")
        for index in table.indexes:
            statement = str(CreateIndex(index).compile(dialect=dialect))
            assert statement in sql.replace("IF NOT EXISTS ", "")
    assert "PRIMARY KEY (order_id, version, sequence)" in second
