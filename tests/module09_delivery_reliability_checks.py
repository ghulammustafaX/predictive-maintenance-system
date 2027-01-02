"""Crash boundaries, SMTP counters and injected Module 06/07 inputs."""
from datetime import datetime, timedelta, timezone
import json
from threading import Event
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
from sqlalchemy import event, select
from sqlalchemy.exc import OperationalError

from module09_email_notification_checks import smtp, add, audits
from module09_rul_alert_checks import sessions, feed, record, rows
from module07_event_logging_checks import candidate
from app import alert_email as mail, alert_stream
from app.anomaly_alert_bridge import promote_new_anomalies
from app.anomaly_event_logger import log_anomaly_events
from app.models import Alert, AlertAudit


def wait_for(condition):
    for _ in range(250):
        if condition():
            return
        Event().wait(0.02)
    pytest.fail("Timed out waiting for notification worker")


def test_saturation_recovered_without_duplicate(sessions, smtp, monkeypatch):
    add(sessions)
    started, release, scanned = Event(), Event(), Event()
    original = mail.pending

    def scan(*args):
        result = original(*args)
        scanned.set()
        return result

    def blocked(*args, **kwargs):
        started.set()
        assert release.wait(5)
        return {}

    monkeypatch.setattr(mail, "pending", scan)
    smtp.return_value.send_message.side_effect = blocked
    before = mail.snapshot()
    with mail.notifications(sessions, capacity=1, recovery_seconds=0.1):
        assert scanned.wait(5)
        try:
            feed(sessions, {})
            assert started.wait(5)
            feed(sessions, {}, unit_id=4)
            feed(sessions, {}, unit_id=5)
            assert mail.snapshot()["saturated"] > before["saturated"]
        finally:
            release.set()
        wait_for(lambda: smtp.return_value.send_message.call_count >= 3)
    assert smtp.return_value.send_message.call_count == 3
    assert not mail.pending(sessions)
    after = mail.snapshot()
    assert after["queued"] - before["queued"] == 3
    assert after["accepted"] - before["accepted"] == 3
    assert after["recovered"] > before["recovered"]


def test_restart_recovers_only_new_unclaimed_intents(sessions, smtp, monkeypatch):
    add(sessions)
    feed(sessions, {}, unit_id=8)  # historical, before installation
    with monkeypatch.context() as patch:
        patch.setattr(mail, "dispatch", MagicMock(side_effect=RuntimeError("interrupted")))
        with mail.notifications(sessions) as q:
            feed(sessions, {})
            q.join()
    assert len(mail.pending(sessions)) == 1
    with mail.notifications(sessions):
        wait_for(lambda: "email_result" in audits(sessions))
    assert not mail.pending(sessions)
    smtp.return_value.send_message.assert_called_once()


@pytest.mark.parametrize("action", ["email_claimed", "email_result"])
def test_audit_failure_respects_claim_boundary(sessions, smtp, action):
    add(sessions)
    before = mail.snapshot()
    def fail(mapper, connection, target):
        if target.action == action:
            raise OperationalError("audit failed", None, None)

    event.listen(AlertAudit, "before_insert", fail)
    try:
        with mail.notifications(sessions) as q:
            feed(sessions, {})
            q.join()
    finally:
        event.remove(AlertAudit, "before_insert", fail)
    assert len(rows(sessions)) == 1 and "created" in audits(sessions)
    assert mail.snapshot()["worker_errors"] > before["worker_errors"]
    if action == "email_claimed":
        smtp.assert_not_called()
        assert len(mail.pending(sessions)) == 1
        mail.dispatch(sessions, rows(sessions)[0].id)
    else:
        assert not mail.pending(sessions) and "email_result" not in audits(sessions)
        mail.dispatch(sessions, rows(sessions)[0].id)
    smtp.return_value.send_message.assert_called_once()


@pytest.mark.parametrize("ambiguous", [True, False])
def test_retry_and_duplicate_counters(sessions, smtp, monkeypatch, ambiguous, caplog):
    add(sessions)
    monkeypatch.setattr(mail, "ATTEMPTS", 3)
    if ambiguous:
        smtp.return_value.send_message.side_effect = TimeoutError("private SMTP data")
    else:
        smtp.side_effect = ConnectionRefusedError("private SMTP data")
    before = mail.snapshot()
    feed(sessions, {})
    alert, = rows(sessions)
    mail.dispatch(sessions, alert.id)
    mail.dispatch(sessions, alert.id)
    after = mail.snapshot()
    assert after["retries"] - before["retries"] == (0 if ambiguous else 2)
    assert after["duplicates"] - before["duplicates"] == 1
    outcome = "unknown" if ambiguous else "failed"
    assert after[outcome] - before[outcome] == 1
    assert "private SMTP data" not in caplog.text and "admin@example.test" not in caplog.text


def promote(sessions, item):
    outcomes = []
    with sessions() as db:
        log_anomaly_events(db, [item], on_created=lambda events:
                           outcomes.extend(promote_new_anomalies(db, events)))
    return outcomes


def test_anomaly_linkage_replay_escalation_and_failure(sessions, smtp, monkeypatch):
    add(sessions)
    monkeypatch.setattr(mail, "ATTEMPTS", 1)
    smtp.side_effect = TimeoutError()
    high = candidate(cycle=9, severity="high")
    critical = candidate(cycle=10, severity="critical")
    with mail.notifications(sessions) as q:
        assert promote(sessions, high)[0]["outcome"] == "created"
        assert not promote(sessions, high)
        assert not promote(sessions, candidate(cycle=8, severity="high"))
        assert promote(sessions, candidate(cycle=9, severity="high", sensor="sensor_5"))[0]["outcome"] == "dedup_or_cooldown"
        assert promote(sessions, critical)[0]["outcome"] == "created"
        q.join()
    assert {a.source_event_id for a in rows(sessions)} == {high["event_id"], critical["event_id"]}
    assert smtp.call_count == 2
    assert sum(a.action == "created" for a in rows(sessions, AlertAudit)) == 2
    assert "failed=1" in audits(sessions)["email_result"]


def test_anomaly_reactivation_after_cooldown(sessions, monkeypatch):
    monkeypatch.setattr("app.anomaly_alert_bridge.COOLDOWN_MINUTES", 60)
    first = candidate(severity="high")
    promote(sessions, first)
    with sessions.begin() as db:
        alert = db.scalar(select(Alert))
        alert.status = "resolved"
        alert.resolved_at = datetime.now(timezone.utc).replace(tzinfo=None) - timedelta(minutes=61)
    assert not promote(sessions, first)
    second = candidate(cycle=5, sensor="sensor_5", severity="high")
    assert promote(sessions, second)[0]["outcome"] == "created"
    assert len(rows(sessions)) == 2


def consume(sessions, boundary, messages, commit):
    from kafka.structs import TopicPartition

    tp = TopicPartition("rul-predictions", 0)
    client, stop = MagicMock(), Event()
    client.subscribe.side_effect = lambda topics, listener: listener.on_partitions_assigned([tp])
    client.assignment.return_value = {tp}
    client.partitions_for_topic.return_value = {0}
    client.committed.return_value = boundary
    batches = iter([{}, {tp: [SimpleNamespace(offset=i, value=json.dumps(m).encode())
                             for i, m in enumerate(messages)]}])
    def poll(**kwargs):
        try:
            return next(batches)
        except StopIteration:
            stop.set()
            return {}
    client.poll.side_effect = poll
    client.commit.side_effect = lambda offsets: commit(offsets[tp].offset)
    alert_stream.consume(client, tp.topic, sessions, stop)


def test_offset_failure_then_consumer_restart(sessions, smtp):
    add(sessions)
    observed = []
    messages = [record(rul=60), record(), record(cycle=41), record(cycle=43, rul=-1),
                record(cycle=44, rul=30)]

    def lost_ack(offset):
        assert offset == 1 and len(rows(sessions)) == 1
        raise TimeoutError("offset commit")

    with mail.notifications(sessions) as q:
        with pytest.raises(TimeoutError):
            consume(sessions, 0, messages, lost_ack)
        consume(sessions, 0, messages, observed.append)
        consume(sessions, 5, messages + [record(cycle=43)], observed.append)
        q.join()
    assert observed == [1, 2, 3, 4, 5, 6]
    assert sorted(a.severity for a in rows(sessions)) == ["critical", "warning"]
    assert smtp.return_value.send_message.call_count == 2


def test_failed_persistence_never_commits_kafka_offset(sessions, smtp):
    AlertAudit.__table__.drop(sessions.kw["bind"])
    commit = MagicMock()
    with pytest.raises(OperationalError):
        consume(sessions, 0, [record()], commit)
    commit.assert_not_called()
    smtp.assert_not_called()
    assert not rows(sessions)


def test_pending_intent_is_atomic_with_alert_and_offset(sessions, smtp):
    commit = MagicMock()

    def reject_intent(mapper, connection, target):
        if target.action == "email_pending":
            raise OperationalError("pending intent unavailable", None, None)

    event.listen(AlertAudit, "before_insert", reject_intent)
    try:
        with mail.notifications(sessions), pytest.raises(OperationalError):
            consume(sessions, 0, [record()], commit)
    finally:
        event.remove(AlertAudit, "before_insert", reject_intent)
    commit.assert_not_called()
    smtp.assert_not_called()
    assert not rows(sessions) and not rows(sessions, AlertAudit)


def test_stale_claims_are_reviewed_without_resending(sessions, smtp, caplog):
    old = datetime.now(timezone.utc).replace(tzinfo=None) - timedelta(hours=1)
    for unit in range(1, 7):
        feed(sessions, {}, unit_id=unit)
    alerts = rows(sessions)
    assert len(alerts) == 6
    with sessions.begin() as db:
        for i, alert in enumerate(alerts):
            db.add(AlertAudit(alert_id=alert.id, action="email_pending"))
            db.add(AlertAudit(id=f"claim-{i}", alert_id=alert.id, action="email_claimed",
                              timestamp=old if i != 2 else old + timedelta(hours=1)))
            if i >= 3:
                action = ("email_result", "email_unconfigured", "email_no_recipients")[i-3]
                db.add(AlertAudit(alert_id=alert.id, action=action))
    first, = mail.unresolved_claims(sessions, limit=1)
    second, = mail.unresolved_claims(sessions, first.id)
    assert [first.alert_id, second.alert_id] == [a.id for a in alerts[:2]]
    assert not mail.pending(sessions)
    with mail.notifications(sessions):
        wait_for(lambda: "lack outcomes" in caplog.text)
    assert all(a.id not in caplog.text for a in alerts)
    smtp.assert_not_called()
    with sessions.begin() as db:
        db.add(AlertAudit(alert_id=first.alert_id, action="email_result"))
    assert mail.unresolved_claims(sessions) == [second]


def test_provider_review_after_lost_result_is_append_only(sessions, smtp, capsys):
    add(sessions)
    feed(sessions, {})
    alert, = rows(sessions)

    def crash(mapper, connection, audit):
        if audit.action == "email_result":
            raise OperationalError("interrupted", None, None)

    event.listen(AlertAudit, "before_insert", crash)
    try:
        with pytest.raises(OperationalError):
            mail.dispatch(sessions, alert.id)
    finally:
        event.remove(AlertAudit, "before_insert", crash)
    claim = str(smtp.return_value.send_message.call_args.args[0]["X-PMS-Claim-ID"])
    command = ["--reconcile", claim, "--outcome", "accepted", "--evidence", "OPS-42", "--worker-stopped"]
    with pytest.raises(SystemExit):
        mail.main(sessions, command)  # Too early, dispatch could be in progress.
    with sessions.begin() as db:
        entry = db.get(AlertAudit, claim)
        entry.timestamp -= timedelta(minutes=16)
    mail.main(sessions, [])
    assert f"claim={claim}" in capsys.readouterr().out
    mail.main(sessions, command)
    assert not mail.unresolved_claims(sessions) and not mail.pending(sessions)
    with pytest.raises(SystemExit):
        mail.main(sessions, command)
    mail.dispatch(sessions, alert.id)
    smtp.return_value.send_message.assert_called_once()
    actions = audits(sessions)
    assert "email_claimed" in actions and "email_result" not in actions
    assert actions["email_reconciled"] == "provider=accepted evidence=OPS-42"


@pytest.mark.parametrize("worker_stopped,outcome,evidence", [
    (False, "accepted", "OPS-42"), (True, "unknown", "OPS-42"),
    (True, "mixed", ""), (True, "rejected", "admin@example.test"),
])
def test_review_requires_provider_evidence_and_worker_confirmation(
        sessions, smtp, worker_stopped, outcome, evidence):
    feed(sessions, {})
    alert, = rows(sessions)
    with sessions.begin() as db:
        db.add(AlertAudit(id="old", alert_id=alert.id, action="email_claimed",
                          timestamp=datetime.now(timezone.utc).replace(tzinfo=None) - timedelta(hours=1)))
    with pytest.raises(ValueError):
        mail.reconcile(sessions, "old", outcome=outcome, evidence=evidence, worker_stopped=worker_stopped)
    assert len(mail.unresolved_claims(sessions)) == 1
    smtp.assert_not_called()
