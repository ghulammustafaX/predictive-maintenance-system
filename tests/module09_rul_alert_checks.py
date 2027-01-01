"""Stage 1 offline RUL checks. No broker, artifacts or live database."""
import json
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from threading import Event
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
from sqlalchemy import create_engine, select
from sqlalchemy.orm import sessionmaker

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "backend"))
from app import alert_stream, rul_alerts
from app.database import Base
from app.models import Alert, AlertAudit
from app.routers import alerts


@pytest.fixture
def sessions(tmp_path):
    engine = create_engine("sqlite:///" + (tmp_path / "alerts.db").as_posix())
    Base.metadata.create_all(engine)
    try:
        yield sessionmaker(engine, autoflush=False)
    finally:
        engine.dispose()


def record(**changes):
    return dict(dataset_id="FD001", unit_id=3, run_id="line-a", cycle=42,
                rul=45, source_timestamp="2026-12-01T12:30:00Z", model_version="m",
                preprocessing_artifact_version="v", window_size=30) | changes


def feed(sessions, latest, **changes):
    return alert_stream.process(json.dumps(record(**changes)), sessions, latest)


def rows(sessions, model=Alert):
    with sessions() as db:
        return list(db.scalars(select(model)))


@pytest.mark.parametrize("value,severity", [(61, None), (60, "warning"), (59.9, "warning"),
                                            (30, "critical"), (29.9, "critical"), (0, "critical")])
def test_boundaries(sessions, value, severity):
    result = feed(sessions, {}, rul=value)
    if severity is None:
        assert result == "healthy" and not rows(sessions)
        return
    alert, = rows(sessions)
    audit, = rows(sessions, AlertAudit)
    assert (alert.dataset_id, alert.unit_id, alert.run_id, alert.cycle) == ("FD001", "3", "line-a", 42)
    assert (alert.severity, alert.alert_type, alert.status) == (severity, "rul_low", "open")
    assert (audit.action, audit.alert_id) == ("created", alert.id)


@pytest.mark.parametrize("value", [None, True, "20", -1, float("inf"), -float("inf"), float("nan")])
def test_invalid_rul(sessions, value):
    latest = {}
    assert feed(sessions, latest, rul=value) == "invalid"
    assert not latest and not rows(sessions)


@pytest.mark.parametrize("bad", [{"cycle": 0}, {"cycle": True}, {"unit_id": None},
                                 {"dataset_id": ""}, {"run_id": ""}, {"source_timestamp": "bad"}])
def test_malformed(sessions, bad):
    assert feed(sessions, {}, **bad) == "invalid"
    assert not rows(sessions)


def test_replay_and_critical_escalation(sessions):
    latest = {}
    assert feed(sessions, latest) == "created"
    assert feed(sessions, latest) == "stale"
    assert feed(sessions, latest, cycle=43) == "suppressed"
    assert feed(sessions, latest, cycle=41, rul=1) == "stale"
    assert feed(sessions, latest, cycle=44, rul=1) == "created"
    assert feed(sessions, latest, cycle=45, rul=2) == "suppressed"
    assert feed(sessions, {}, cycle=43, rul=1) == "stale"
    assert sorted(a.severity for a in rows(sessions)) == ["critical", "warning"]


def test_identity_and_healthy_watermark(sessions):
    latest = {}
    assert feed(sessions, latest, rul=100) == "healthy"
    assert feed(sessions, latest, cycle=40) == "stale"
    for change in ({"unit_id": 4}, {"dataset_id": "FD002"}, {"run_id": "line-b"}):
        assert feed(sessions, latest, **change) == "created"
    assert len(rows(sessions)) == 3


def test_cooldown_and_manual_api(sessions):
    feed(sessions, {})
    with sessions.begin() as db:
        a = db.scalar(select(Alert))
        a.status, a.resolved_at = "resolved", datetime.now(timezone.utc).replace(tzinfo=None)
    assert feed(sessions, {}, cycle=43) == "suppressed"
    with sessions.begin() as db:
        db.scalar(select(Alert)).resolved_at -= timedelta(minutes=61)
    assert feed(sessions, {}, cycle=42) == "stale"
    payload = alerts.ManualRulEvalRequest(dataset_id="FD001", unit_id="3", run_id="line-a",
                                          cycle=44, predicted_rul=55)
    with sessions() as db:
        response = alerts.evaluate_rul_and_alert(payload, db=db, user=None)
        assert response["triggered"] and response["alert"]["severity"] == "warning"
        assert not alerts.evaluate_rul_and_alert(payload, db=db, user=None)["triggered"]


def test_threshold_configuration(monkeypatch, sessions):
    monkeypatch.setattr(rul_alerts, "WARNING", 100)
    monkeypatch.setattr(rul_alerts, "CRITICAL", 75)
    assert feed(sessions, {}, rul=75) == "created"
    assert rows(sessions)[0].severity == "critical"


def test_prediction_output_to_subscriber(sessions):
    from kafka.structs import TopicPartition
    from ml.prediction.service import PredictionService

    service = PredictionService.__new__(PredictionService)
    service.output_topic = "rul-predictions"
    service.producer, service.influx_write = MagicMock(), None
    service.publish_prediction(record())
    output = service.producer.send.call_args.kwargs["value"]
    assert output["prediction_id"]
    tp = TopicPartition(service.output_topic, 0)
    stop = Event()
    consumer = MagicMock()
    consumer.subscribe.side_effect = lambda topics, listener: listener.on_partitions_assigned([tp])
    consumer.assignment.return_value = {tp}
    consumer.partitions_for_topic.return_value = {0}
    consumer.committed.return_value = 10
    consumer.commit.side_effect = lambda offsets: stop.set()
    consumer.poll.side_effect = [{}, {tp: [
        SimpleNamespace(offset=9, value=json.dumps(record(cycle=41, rul=100)).encode()),
        SimpleNamespace(offset=10, value=json.dumps(output).encode()),
    ]}]
    alert_stream.consume(consumer, tp.topic, sessions, stop)
    assert rows(sessions)[0].cycle == 42
    assert consumer.commit.call_args.args[0][tp].offset == 11


def test_retained_history_only_restores_cycles(sessions):
    latest = {}
    assert alert_stream.process(json.dumps(record()), sessions, latest, historical=True) == "historical"
    assert feed(sessions, latest, cycle=40) == "stale"
    assert not rows(sessions)


def test_audit_failure_does_not_advance(sessions):
    from sqlalchemy.exc import OperationalError
    latest = {}
    AlertAudit.__table__.drop(sessions.kw["bind"])
    with pytest.raises(OperationalError):
        feed(sessions, latest)
    assert not latest and not rows(sessions)


def test_concurrent_evaluation_creates_one_audited_alert(sessions):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Barrier

    ready = Barrier(2)

    def evaluate():
        ready.wait(timeout=5)
        return feed(sessions, {})

    with ThreadPoolExecutor(max_workers=2) as pool:
        tasks = [pool.submit(evaluate) for _ in range(2)]
        assert sorted(task.result() for task in tasks) == ["created", "stale"]
    assert len(rows(sessions)) == len(rows(sessions, AlertAudit)) == 1


def test_first_assignment_ignores_old_alerts_and_commits_only_live_records(sessions):
    from kafka.structs import TopicPartition

    tp = TopicPartition("rul-predictions", 0)
    stop = Event()
    consumer = MagicMock()
    consumer.subscribe.side_effect = lambda topics, listener: listener.on_partitions_assigned([tp])
    consumer.assignment.return_value = {tp}
    consumer.partitions_for_topic.return_value = {0}
    consumer.committed.return_value = None
    consumer.end_offsets.return_value = {tp: 8}
    offsets = []

    def commit(values):
        offsets.append(values[tp].offset)
        if offsets[-1] == 10:
            stop.set()

    consumer.commit.side_effect = commit
    consumer.poll.side_effect = [{}, {tp: [
        SimpleNamespace(offset=7, value=json.dumps(record(cycle=40, rul=1)).encode()),
        SimpleNamespace(offset=8, value=json.dumps(record(cycle=39)).encode()),
        SimpleNamespace(offset=9, value=json.dumps(record(cycle=41)).encode()),
    ]}]
    alert_stream.consume(consumer, tp.topic, sessions, stop)
    assert offsets == [8, 9, 10]
    alert, = rows(sessions)
    assert alert.cycle == 41
