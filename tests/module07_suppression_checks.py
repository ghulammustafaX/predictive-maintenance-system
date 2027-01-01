"""Offline checks for anomaly suppression and persistent episode anchors."""

from datetime import datetime, timezone

import pytest
from sqlalchemy import create_engine

from module07_event_logging_checks import candidate, event_db, parallel, stored, write
from module07_detection_checks import IDENTITY
from app.anomaly_detector import detect_anomalies
from app.anomaly_event_logger import SuppressionPolicy

SIGNAL = (*IDENTITY, "sensor_2", "threshold")


def test_first_then_debounce_cooldown_and_persistence(event_db):
    first = candidate(1)
    result = write(event_db, [candidate(1000), candidate(4), candidate(2), first])
    assert result.created == [first]
    assert [item["reason"] for item in result.suppressed] == [
        "debounce", "cooldown", "persistent_anomaly",
    ]
    assert len(stored(event_db)) == 1


def test_critical_escalation_bypasses_windows_and_repeat_is_explicit(event_db):
    first = candidate(1)
    critical = candidate(2, severity="critical")
    result = write(event_db, [candidate(3, severity="critical"), critical, first])
    assert result.created == [first, critical]
    suppressed, = result.suppressed
    assert suppressed["severity"] == "critical" and suppressed["reason"] == "debounce"


def test_configured_noncritical_escalation_after_cooldown(event_db):
    policy = SuppressionPolicy(debounce_cycles=2, cooldown_cycles=4, escalation_steps=2)
    low = candidate(1)
    high = candidate(5, severity="high")
    result = write(event_db, [low, candidate(2, severity="high"),
                              candidate(3, severity="high"), candidate(4, severity="medium"),
                              high, candidate(50, severity="medium")], policy=policy)
    assert result.created == [low, high]
    assert [item["reason"] for item in result.suppressed] == [
        "debounce", "cooldown", "cooldown", "persistent_anomaly",
    ]


def test_recovery_requires_consecutive_evaluated_healthy_cycles(event_db):
    policy = SuppressionPolicy(debounce_cycles=1, cooldown_cycles=2, recovery_cycles=3)
    write(event_db, [candidate(1)], policy=policy)
    repeat = candidate(9)
    result = write(event_db, [repeat], policy=policy, healthy_cycles={SIGNAL: {2, 4, 5, 9, 10}})
    assert result.suppressed[0]["reason"] == "persistent_anomaly"
    result = write(event_db, [repeat], policy=policy, healthy_cycles={SIGNAL: {2, 3, 4}})
    assert result.created == [repeat]
    result = write(event_db, [candidate(15)], policy=policy, healthy_cycles={SIGNAL: {2, 3, 4}})
    assert result.suppressed[0]["reason"] == "persistent_anomaly"


def test_evaluation_marks_only_confirmed_normal_readings():
    healthy = []
    rows = [
        {"cycle": 1, "sensor_2": 600},
        {"cycle": 2, "sensor_2": float("nan")},
        {"cycle": 3, "sensor_2": 720},
        {"cycle": 4, "sensor_2": 600},
        {"cycle": 4, "sensor_2": 610},
        {"cycle": 5, "sensor_2": 600, "run_id": "other"},
        {"cycle": 6, "sensor_2": 600, "timestamp": datetime(2026, 1, 2, tzinfo=timezone.utc)},
    ]
    events = detect_anomalies(rows, *IDENTITY, on_healthy=lambda *sample: healthy.append(sample))
    assert [(event["cycle"], event["detection_method"]) for event in events] == [(3, "threshold")]
    assert healthy == [("sensor_2", "threshold", 1), ("sensor_2", "threshold", 6)]


@pytest.mark.parametrize("other", [
    {"identity": ("FD004", "1", "run-a")},
    {"identity": ("FD001", "2", "run-a")},
    {"identity": ("FD001", "1", "run-b")},
    {"sensor": "sensor_3"},
    {"method": "zscore"},
])
def test_suppression_identity_isolation(event_db, other):
    first = candidate(1)
    independent = candidate(2, **other)
    result = write(event_db, [independent, first])
    assert {event["event_id"] for event in result.created} == {
        first["event_id"], independent["event_id"],
    }
    assert not result.suppressed
    assert len(stored(event_db)) == 2


def test_recovery_evidence_is_signal_specific(event_db):
    write(event_db, [candidate(1)])
    other_signal = (*IDENTITY, "sensor_2", "zscore")
    result = write(event_db, [candidate(20)], healthy_cycles={other_signal: {2, 3, 4}})
    assert result.suppressed[0]["reason"] == "persistent_anomaly"


def test_restart_reloads_persisted_anchors_and_can_recover(event_db):
    write(event_db, [candidate(1)])
    restarted = create_engine(event_db.url)
    try:
        assert write(restarted, [candidate(20)]).suppressed[0]["reason"] == "persistent_anomaly"
        assert write(restarted, [candidate(21)], healthy_cycles={SIGNAL: {5, 6, 7}}).created
    finally:
        restarted.dispose()


def test_concurrent_different_cycles_serialize_episode(event_db):
    results = parallel(event_db, candidate(1), candidate(2))
    assert sum(len(result.created) for result in results) == 1
    assert sum(len(result.suppressed) for result in results) == 1
    assert len(stored(event_db)) == 1


def test_out_of_order_recovery_separates_historical_episode(event_db):
    write(event_db, [candidate(20)])
    assert write(event_db, [candidate(1)]).suppressed[0]["reason"] == "historical_repeat"
    assert write(event_db, [candidate(1)], healthy_cycles={SIGNAL: {7, 8, 9}}).created
    assert [record.cycle for record in stored(event_db)] == [1, 20]


@pytest.mark.parametrize("config", [
    {"debounce_cycles": -1}, {"cooldown_cycles": 1}, {"recovery_cycles": 0},
    {"recovery_cycles": True}, {"escalation_steps": 0}, {"escalation_steps": 4},
])
def test_invalid_suppression_policy(config):
    with pytest.raises(ValueError):
        SuppressionPolicy(**config)