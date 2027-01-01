"""History filter, validation and stable page contracts."""
from datetime import datetime

import pytest

from module09_alert_lifecycle_checks import api
from module09_rul_alert_checks import sessions
from app.models import Alert, AlertAudit


@pytest.fixture
def client(api, sessions):
    with sessions.begin() as db:
        for i in (3, 1, 2):
            db.add(Alert(id=str(i), dedup_key=str(i), dataset_id=f"FD00{i}", unit_id=str(i),
                         run_id=f"run-{i}", severity="critical" if i == 1 else "warning",
                         alert_type="anomaly" if i == 1 else "rul_low", cycle=1,
                         status="resolved" if i == 1 else "open", message="test",
                         created_at=datetime(2026, 1, 1)))
            db.flush()
            db.add(AlertAudit(id=str(i), alert_id="3", action="test", detail=str(i),
                              timestamp=datetime(2026, 1, 1)))
    return api[0]


@pytest.mark.parametrize("query", ["dataset_id=FD001", "unit_id=1", "run_id=run-1",
                                   "severity=critical", "status=resolved", "alert_type=anomaly",
                                   "dataset_id=FD001&status=resolved&severity=critical"])
def test_filters(client, query):
    data = client.get("/api/alerts?" + query).json()
    assert data["total"] == 1 and data["alerts"][0]["id"] == "1"


@pytest.mark.parametrize("query", ["limit=0", "limit=201", "offset=-1", "offset=100001",
                                   "status=unknown", "severity=invalid", "unit_id=0",
                                   "run_id=", "dataset_id=%20", "alert_type=other",
                                   "extra=1", "limit=1&limit=2"])
def test_invalid(client, query):
    assert client.get("/api/alerts?" + query).status_code == 422


def test_ties_and_bounded_audit(client):
    for i in range(3):
        data = client.get(f"/api/alerts?limit=1&offset={i}").json()
        assert data["total"] == 3 and data["alerts"][0]["id"] == str(i+1)
        audit = client.get(f"/api/alerts/3/audit?limit=1&offset={i}").json()
        assert set(audit) == {"alert_id", "audit"}
        assert [e["detail"] for e in audit["audit"]] == [str(i+1)]
    assert client.get("/api/alerts/3/audit?limit=201").status_code == 422
    assert client.get("/api/alerts/3/audit?offset=-1").status_code == 422
    assert client.get("/api/alerts/missing/audit").status_code == 404


def test_audit_preserves_scoped_requests(client):
    path = "/api/alerts/3/audit?dataset_id=FD003&unit_id=3&run_id=run-3"
    assert client.get(path).status_code == 200
    assert client.get(path.replace("FD003", "FD002")).status_code == 404
    assert client.get(path.replace("unit_id=3", "unit_id=-3")).status_code == 422
