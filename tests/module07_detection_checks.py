"""Offline checks for Module 07 Stage 1."""

import math
import sys
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "backend"))

from app.anomaly_detector import IsolationForestDetector, detect_anomalies


IDENTITY = ("FD001", "1", "run-a")
SETTINGS = dict(sensor_thresholds={}, zscore_window=3, zscore_min_history=3)


def row(cycle, value, **extra):
    return {"cycle": cycle, "sensor_2": value, **extra}


def baseline():
    return [row(1, 599), row(2, 600), row(3, 601)]


def detect(rows, history=None, **settings):
    return detect_anomalies(rows, *IDENTITY, history=history, **(SETTINGS | settings))


@pytest.mark.parametrize("value", [599, 600, 601, None, "invalid", math.nan, math.inf, -math.inf])
def test_normal_or_invalid_readings(value):
    assert detect([row(4, value), {"cycle": 5}], baseline()) == []


@pytest.mark.parametrize("value", [620, 580])
def test_two_sided_spikes(value):
    event, = detect([row(4, value)], baseline())
    assert event["severity"] == "critical"
    assert event["score"] == pytest.approx(24.4949)
    assert event["observed_value"] == value
    assert event["detection_method"] == "zscore"


def test_gradual_degradation_updates_rolling_window():
    rows = [row(i, 600 + i) for i in range(1, 9)]
    events = detect(rows)
    assert [event["cycle"] for event in events] == list(range(4, 9))
    assert {event["severity"] for event in events} == {"low"}
    assert {event["score"] for event in events} == {2.4495}


@pytest.mark.parametrize("step", [0, 1e-6])
def test_constant_and_near_zero_variance(step):
    assert detect([row(4, 620)], [row(i, 600 + i * step) for i in range(1, 4)]) == []


def test_configurable_zscore_severity_and_history():
    assert detect([row(4, 620)], baseline(), zscore_window=4, zscore_min_history=4) == []
    event, = detect([row(4, 602)], baseline(), zscore_severity_thresholds=(1, 1.5, 2, 2.4))
    assert event["severity"] == "critical"


def test_window_counts_cycles_and_baseline_ignores_nonfinite_values():
    history = baseline() + [row(4, math.nan)]
    assert detect([row(5, 650)], history) == []
    assert detect([row(5, 650)], history, zscore_window=4)[0]["cycle"] == 5


def test_causal_baseline_with_duplicates_and_out_of_order_input():
    spike = row(4, 619, timestamp="2026-01-02T02:00:00+02:00")
    expected, = detect([spike], baseline())
    future = row(5, 1000)
    events = detect([future, spike, spike, *reversed(baseline())],
                    [future, spike, row(2, 600)])
    assert events[0] == expected
    assert expected["timestamp"] == "2026-01-02T00:00:00+00:00"
    assert [e["cycle"] for e in events] == [4, 5]


def test_duplicate_does_not_count_twice_and_conflicts_are_order_independent():
    assert detect([row(4, 620)], [row(1, 599), row(1, 599), row(2, 600)]) == []
    records = baseline() + [row(4, 622), row(4, 623)]
    assert detect(records) == detect(list(reversed(records))) == []


@pytest.mark.parametrize("field,foreign", [("dataset_id", "FD004"), ("unit_id", "2"), ("run_id", "run-b")])
def test_stream_isolation(field, foreign):
    history = [dict(record, **{field: foreign}) for record in baseline()]
    assert detect([row(4, 620)], history) == []
    assert detect([row(4, 620, **{field: foreign})], baseline()) == []


@pytest.mark.parametrize("cycle", [None, 0, -1, 4.2, "bad", math.inf, True])
def test_invalid_cycle(cycle):
    assert detect([row(cycle, 900)], baseline(), sensor_thresholds=None) == []


def test_threshold_methods_and_stable_id():
    rules = {"sensor_2": {"high": 610}}
    record = {"time_cycles": "4.0", "sensor_2": 650}
    events = detect([record], baseline(), sensor_thresholds=rules)
    assert events == detect([record, record], list(reversed(baseline())), sensor_thresholds=rules)
    assert len({event["event_id"] for event in events}) == 2
    assert [event["detection_method"] for event in events] == ["zscore", "threshold"]
    assert events[1]["severity"] == "high"
    assert all(event["timestamp"] == "1970-01-01T00:00:00+00:00" for event in events)
    assert events[1]["event_id"] != detect_anomalies([record], "FD002", "1", "run-a",
                                                    sensor_thresholds=rules)[0]["event_id"]


def test_one_sided_custom_sensor_and_severity():
    rules = {"sensor_99": {"low": -100}}
    records = [{"cycle": 1, "sensor_99": -104}, {"cycle": 2, "sensor_99": -100},
               {"cycle": 3}, {"cycle": 4, "sensor_99": math.inf}]
    event, = detect(records, sensor_thresholds=rules,
                    threshold_severity_thresholds=(0, 0.2, 0.4, 0.75))
    assert (event["sensor"], event["severity"], event["score"]) == ("sensor_99", "critical", 0.8)


@pytest.mark.parametrize("settings", [
    {"sensor_thresholds": {"sensor_2": {"low": 2, "high": 1}}},
    {"sensor_thresholds": {"sensor_2": {"high": math.inf}}},
    {"sensor_thresholds": {"sensor_2": {"hi": 3}}},
    {"sensor_thresholds": {"sensor_2": {}}},
    {"threshold_severity_thresholds": (0, 1, 1, 2)},
    {"zscore_severity_thresholds": (1, 2, 3, math.nan)},
    {"zscore_min_std": 0},
    {"zscore_window": 2},
])
def test_invalid_configuration(settings):
    with pytest.raises(ValueError):
        detect([], **settings)


def reference():
    return [
        row(i, 600 + i % 9, sensor_3=1550 + i % 7, dataset_id="FD001",
            unit_id="1", run_id="reference", split="train")
        for i in range(1, 65)
    ]


def forest():
    return IsolationForestDetector(("sensor_2", "sensor_3"), random_seed=22,
                                   n_estimators=64, contamination=0.1)


def heldout(unit="2", split="test"):
    return [
        row(1, 604, sensor_3=1553, dataset_id="FD001", unit_id=unit, run_id="evaluation", split=split),
        row(2, 1000, sensor_3=2200, dataset_id="FD001", unit_id=unit, run_id="evaluation", split=split),
    ]


def test_isolation_forest_reproducibility_and_schema():
    train = reference()
    first = forest().fit(train)
    second = forest().fit(list(reversed(train + train)))
    assert first.artifact_version == second.artifact_version
    events = first.predict(heldout(), feature_order=("sensor_2", "sensor_3"))
    assert events == second.predict(list(reversed(heldout())))
    event, = events
    assert set(event) == {"event_id", "dataset_id", "unit_id", "run_id", "cycle", "timestamp",
                          "sensor", "detection_method", "observed_value", "severity", "score", "status"}
    assert (event["cycle"], event["detection_method"], event["sensor"]) == (2, "isolation_forest", "multivariate")
    assert event["score"] > 0 and event["observed_value"] < 0


def test_insufficient_training_and_feature_order_mismatch():
    model = forest()
    with pytest.raises(ValueError, match="Insufficient"):
        model.fit(reference()[:1] * 50)
    with pytest.raises(RuntimeError, match="Fit"):
        model.predict(heldout())
    model.fit(reference())
    with pytest.raises(ValueError, match="Feature order"):
        model.predict(heldout(), feature_order=("sensor_3", "sensor_2"))


@pytest.mark.parametrize("split", ["validation", "test", None])
def test_training_partition_guard(split):
    model = forest().fit(reference())
    version = model.artifact_version
    with pytest.raises(ValueError, match="train rows"):
        model.fit(reference() + heldout(split=split))
    assert model.artifact_version == version
    with pytest.raises(ValueError, match="overlaps"):
        model.predict(heldout(unit="1", split=split))
    with pytest.raises(ValueError, match="outside the training"):
        model.predict(heldout(split="train"))


@pytest.mark.parametrize("value", [None, math.nan, math.inf, 1e40])
def test_isolation_forest_rejects_invalid_inputs(value):
    model = forest()
    train = reference()
    with pytest.raises(ValueError, match="finite float32"):
        model.fit(train + [dict(train[-1], cycle=65, sensor_3=value)])
    model.fit(train)
    with pytest.raises(ValueError, match="finite float32"):
        model.predict([dict(heldout()[0], sensor_3=value)])


def test_isolation_forest_ignores_labels():
    train = reference()
    model = forest().fit(train)
    relabeled = forest().fit([dict(record, RUL=float("nan")) for record in train])
    assert model.artifact_version == relabeled.artifact_version
    assert model.predict(heldout()) == relabeled.predict([dict(row, RUL=-100) for row in heldout()])


def test_existing_backend_detection_contract(monkeypatch, tmp_path):
    from sqlalchemy import create_engine
    from sqlalchemy.orm import Session
    from app.models import Alert, AlertAudit
    from app.routers import anomalies

    client = MagicMock()
    monkeypatch.setattr(anomalies, "_get_influx", lambda: client)
    spike = row(11, 720, timestamp="2026-01-02T00:00:00+00:00")
    history = [row(i, 599 + i % 3) for i in range(1, 11)]
    samples = [spike, *history, row("invalid", 900)]
    table = SimpleNamespace(records=[
        SimpleNamespace(values=sample, get_time=lambda: datetime(2026, 1, 2, tzinfo=timezone.utc))
        for sample in samples
    ])
    client.query_api.return_value.query.return_value = [table]
    engine = create_engine(f"sqlite:///{(tmp_path / 'stage1-contract.db').as_posix()}")
    try:
        anomalies.AnomalyRecord.__table__.create(engine)
        Alert.__table__.create(engine)
        AlertAudit.__table__.create(engine)
        with Session(engine) as db:
            response = anomalies.detect_and_persist(*IDENTITY, lookback_hours=48, db=db, user=None)
            assert response["new_events"] == response["total_detected"] == 2
            assert {event["detection_method"] for event in response["anomalies"]} == {"zscore", "threshold"}
            for event in response["anomalies"]:
                record = db.get(anomalies.AnomalyRecord, event["event_id"])
                assert isinstance(record, anomalies.AnomalyRecord)
                assert all(getattr(record, field) == value for field, value in event.items())
    finally:
        engine.dispose()
    client.close.assert_called_once()
