"""Use actual FastAPI alert responses in the Alert Center DOM."""
import pytest

from module09_alert_lifecycle_checks import api
from module09_dashboard_checks import run_ui
from module09_email_notification_checks import add, smtp
from module09_rul_alert_checks import feed, sessions, rows
from app import alert_email
from app.models import AlertAudit


@pytest.mark.parametrize("action,detail,labels", [
    (None, None, ["No email outcome recorded"]),
    ("email_pending", None, ["Pending"]),
    ("email_reconciled", "provider=mixed evidence=OPS-42", ["Operator review recorded"]),
    ("email_claimed", None, ["Claimed", "outcome not recorded"]),
    ("email_result", "accepted=1 failed=0 unknown=0", ["SMTP accepted", "does not confirm inbox delivery"]),
    ("email_result", "accepted=0 failed=1 unknown=0", ["Failed"]),
    ("email_result", "accepted=0 failed=0 unknown=1", ["Unknown outcome"]),
    ("email_result", "accepted=2 failed=1 unknown=3", ["SMTP accepted", "Failed", "Unknown outcome"]),
    ("email_duplicate", None, ["Suppressed duplicate"]),
    ("email_no_recipients", None, ["No eligible recipients"]),
    ("email_unconfigured", None, ["Email not configured"]),
    ("email_result", "private@example.test <img src=x>", ["Incomplete email record"]),
])
def test_persisted_evidence(api, sessions, action, detail, labels):
    client, _ = api
    feed(sessions, {})
    alert, = rows(sessions)
    if action:
        with sessions.begin() as db:
            db.add(AlertAudit(alert_id=alert.id, action=action, detail=detail))
    path = "/api/alerts/" + alert.id
    assert client.post(path + "/acknowledge", json={"note": "Checked"}).status_code == 200
    assert client.post(path + "/resolve", json={"note": "Done"}).status_code == 200
    audit = client.get(path + "/audit?limit=25&offset=0")
    assert "private@example.test" not in audit.text and "OPS-42" not in audit.text
    run_ui("mail", detail=client.get(path).json(), page=client.get("/api/alerts?limit=25").json(),
           audit=audit.json(), labels=labels, lifecycle=True)


def test_duplicate_dispatch_does_not_replace_outcome(api, sessions, smtp):
    add(sessions)
    with alert_email.notifications(sessions) as queue:
        feed(sessions, {})
        queue.join()
    alert, = rows(sessions)
    for _ in range(2):
        alert_email.dispatch(sessions, alert.id)
    smtp.return_value.send_message.assert_called_once()
    assert sum(row.action == "email_duplicate" for row in rows(sessions, AlertAudit)) == 1
    client, _ = api
    path = "/api/alerts/" + alert.id
    run_ui("mail", detail=client.get(path).json(), page=client.get("/api/alerts?limit=25").json(),
           audit=client.get(path + "/audit").json(), labels=["Suppressed duplicate", "SMTP accepted"])


@pytest.mark.parametrize("mode", ["more", "broken"])
def test_incomplete_audit(mode):
    run_ui(mode)
