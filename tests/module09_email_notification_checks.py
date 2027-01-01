"""Module 09 SMTP and commit-boundary checks using SQLite and a fake SMTP server."""
import smtplib
from unittest.mock import MagicMock

import pytest

from module09_rul_alert_checks import sessions, feed, rows
from module07_event_logging_checks import candidate
from app import alert_email as mail
from app.anomaly_alert_bridge import promote_new_anomalies
from app.anomaly_event_logger import log_anomaly_events
from app.models import Alert, AlertAudit, User, UserRole


@pytest.fixture(autouse=True)
def smtp(monkeypatch):
    for name, value in dict(SMTP_HOST="invalid.test", SMTP_USER="fake-login", SMTP_PASSWORD="fake-key",
                            SMTP_FROM="pms@example.test", FRONTEND_URL="https://pms.test/frontend/authentication").items():
        monkeypatch.setattr(mail.settings, name, value)
    fake = MagicMock()
    fake.return_value.send_message.return_value = {}
    monkeypatch.setattr(mail.smtplib, "SMTP", fake)
    monkeypatch.setattr(mail.time, "sleep", lambda _: None)
    monkeypatch.setattr(mail.ssl, "create_default_context", MagicMock())
    return fake


def add(sessions, email="admin@example.test", role=UserRole.ADMIN, active=True, verified=True):
    with sessions.begin() as db:
        db.add(User(email=email, role=role, full_name="private user", is_active=active,
                    is_verified=verified))


def audits(sessions):
    return {entry.action: entry.detail for entry in rows(sessions, AlertAudit)}


def test_recipients_and_replay(sessions, smtp):
    add(sessions)
    add(sessions, "ADMIN@example.test")
    add(sessions, "engineer@example.test", UserRole.MAINTENANCE_ENGINEER)
    add(sessions, "viewer@example.test", UserRole.VIEWER)
    add(sessions, "floor@example.test", UserRole.FLOOR_OPERATOR)
    add(sessions, "disabled@example.test", active=False)
    add(sessions, "unverified@example.test", verified=False)
    with mail.notifications(sessions) as q:
        assert feed(sessions, {}) == "created"
        assert feed(sessions, {}) == "stale"
        q.join()
    alert, = rows(sessions)
    mail.dispatch(sessions, alert.id)
    messages = [call.args[0] for call in smtp.return_value.send_message.call_args_list]
    assert len(messages) == 2
    assert {str(m["To"]).lower() for m in messages} == {"admin@example.test", "engineer@example.test"}
    for msg in messages:
        assert not msg["Cc"] and not msg["Bcc"]
        body = msg.get_content()
        for expected in ("rul_low", "warning", "FD001", "Engine: 3", "line-a", "42",
                         "Created UTC", "https://pms.test/frontend/dashboard/alerts.html"):
            assert expected in body
        assert not any(secret in body for secret in ("fake-login", "fake-key", "private user", "@example.test"))
    assert "accepted=2" in audits(sessions)["email_result"]
    assert "@example.test" not in str(audits(sessions))
    assert smtp.return_value.starttls.call_count == 2


def test_html_escaping(sessions, smtp):
    add(sessions)
    with mail.notifications(sessions) as q:
        feed(sessions, {}, run_id='<img src="a">&', rul=0)
        q.join()
    msg = smtp.return_value.send_message.call_args.args[0]
    assert "critical" in msg["Subject"]
    assert "&lt;img src=&quot;a&quot;&gt;&amp;" in msg.get_content()
    assert "<img" not in msg.get_content()


@pytest.mark.parametrize("error,attempts", [(TimeoutError(), 2), (smtplib.SMTPException(), 2),
                                             (smtplib.SMTPAuthenticationError(535, b"bad"), 1)])
def test_failure_preserves_alert(sessions, smtp, monkeypatch, error, attempts):
    add(sessions)
    monkeypatch.setattr(mail, "ATTEMPTS", 2)
    smtp.side_effect = error
    with mail.notifications(sessions) as q:
        feed(sessions, {})
        q.join()
    assert smtp.call_count == attempts
    assert smtp.call_args.kwargs["timeout"] == mail.TIMEOUT
    assert len(rows(sessions)) == 1
    assert "created" in audits(sessions) and "failed=1" in audits(sessions)["email_result"]


def test_ambiguous_submission_not_retried(sessions, smtp):
    add(sessions)
    smtp.return_value.send_message.side_effect = TimeoutError()
    with mail.notifications(sessions) as q:
        feed(sessions, {})
        q.join()
    smtp.return_value.send_message.assert_called_once()
    assert "unknown=1" in audits(sessions)["email_result"]


def test_temporary_rejection_retries(sessions, smtp):
    add(sessions)
    smtp.return_value.send_message.side_effect = [smtplib.SMTPDataError(451, b"later"), {}]
    with mail.notifications(sessions) as q:
        feed(sessions, {})
        q.join()
    assert smtp.call_count == 2 and "accepted=1" in audits(sessions)["email_result"]


@pytest.mark.parametrize("severity", ["high", "critical"])
def test_actual_anomaly_bridge(sessions, smtp, severity):
    add(sessions)
    with mail.notifications(sessions) as q:
        for _ in range(2):
            with sessions() as db:
                log_anomaly_events(db, [candidate(severity=severity)],
                                   on_created=lambda events: promote_new_anomalies(db, events))
        q.join()
    smtp.return_value.send_message.assert_called_once()
    msg = smtp.return_value.send_message.call_args.args[0]
    assert "anomaly" in msg["Subject"] and severity in msg["Subject"]
    assert "created" in audits(sessions)


def test_rollback_and_low_severity(sessions, smtp):
    add(sessions)
    with mail.notifications(sessions) as q:
        for severity in ("critical", "low"):
            with sessions() as db:
                db.add(Alert(alert_type="anomaly", severity=severity, dataset_id="FD001", unit_id="1",
                             run_id="run", cycle=1, message="example", dedup_key="key"))
                db.flush()
                if severity == "critical":
                    db.rollback()
                else:
                    db.commit()
        q.join()
    smtp.assert_not_called()
    assert not audits(sessions)


def test_no_recipients(sessions, smtp):
    with mail.notifications(sessions) as q:
        feed(sessions, {})
        q.join()
    smtp.assert_not_called()
    assert "email_no_recipients" in audits(sessions)


def test_unconfigured(sessions, smtp, monkeypatch):
    add(sessions)
    monkeypatch.setattr(mail.settings, "SMTP_HOST", None)
    with mail.notifications(sessions) as q:
        feed(sessions, {})
        q.join()
    smtp.assert_not_called()
    assert "email_unconfigured" in audits(sessions)


def test_alert_router_lifespan_wires_post_commit_mail(sessions, smtp, monkeypatch):
    from fastapi import FastAPI
    from fastapi.testclient import TestClient
    from app.routers import alerts

    monkeypatch.setattr(alerts, "SessionLocal", sessions)
    monkeypatch.delenv("ALERT_KAFKA_SERVERS", raising=False)
    add(sessions)
    app = FastAPI()
    app.include_router(alerts.router)
    with TestClient(app):
        feed(sessions, {})
    smtp.return_value.send_message.assert_called_once()
    assert "accepted=1" in audits(sessions)["email_result"]


def test_failure_after_commit_does_not_undo_alert(sessions, smtp, monkeypatch):
    monkeypatch.setattr(mail, "dispatch", MagicMock(side_effect=RuntimeError("worker failed")))
    with mail.notifications(sessions) as q:
        assert feed(sessions, {}) == "created"
        q.join()
    assert len(rows(sessions)) == 1 and "created" in audits(sessions)
    smtp.assert_not_called()


def test_concurrent_dispatch_only_one_claim(sessions, smtp):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Barrier

    add(sessions)
    feed(sessions, {})
    alert_id = rows(sessions)[0].id
    ready = Barrier(2)

    def dispatch():
        ready.wait(timeout=5)
        mail.dispatch(sessions, alert_id)

    with ThreadPoolExecutor(max_workers=2) as pool:
        tasks = [pool.submit(dispatch) for _ in range(2)]
        for task in tasks:
            task.result()
    smtp.return_value.send_message.assert_called_once()
    assert len(rows(sessions, AlertAudit)) == 3
