"""Causal sensor anomaly detection and explicitly fitted Isolation Forest."""

from __future__ import annotations

import hashlib
import json
import math
import re
import uuid
from collections import deque
from collections.abc import Callable
from datetime import datetime, timezone
from statistics import mean, pstdev
from typing import Any, TypedDict

# Legacy CMAPSS engineering references retained for API compatibility.
# These bounds have no cross-dataset or operating-regime calibration.

DEFAULT_SENSOR_THRESHOLDS: dict[str, dict[str, float | None]] = {
    "sensor_2":  {"low": 540.0,  "high": 650.0},
    "sensor_3":  {"low": 1350.0, "high": 1650.0},
    "sensor_4":  {"low": 1050.0, "high": 1450.0},
    "sensor_7":  {"low": 320.0,  "high": 430.0},
    "sensor_8":  {"low": 2380.0, "high": 2400.0},
    "sensor_9":  {"low": 9000.0, "high": 9500.0},
    "sensor_11": {"low": 40.0,   "high": 50.0},
    "sensor_12": {"low": 150.0,  "high": 400.0},
    "sensor_13": {"low": 2300.0, "high": 2400.0},
    "sensor_14": {"low": 8050.0, "high": 8350.0},
    "sensor_15": {"low": 8.0,    "high": 23.0},
    "sensor_17": {"low": 300.0,  "high": 420.0},
    "sensor_20": {"low": 24.0,   "high": 40.0},
    "sensor_21": {"low": 11.0,   "high": 24.0},
}

# Minimum normalized deviation for each severity, in increasing order.
SEVERITIES = ("low", "medium", "high", "critical")
ZSCORE_SEVERITY_THRESHOLDS = (2.0, 2.5, 3.0, 4.0)
THRESHOLD_SEVERITY_THRESHOLDS = (0.0, 0.5, 1.0, 2.0)
ZSCORE_SENSORS = frozenset(DEFAULT_SENSOR_THRESHOLDS)
MINIMUM_WINDOW_FOR_ZSCORE = 10
IDENTITY_FIELDS = ("dataset_id", "unit_id", "run_id")
MISSING_TIMESTAMP = "1970-01-01T00:00:00+00:00"


class AnomalyEvent(TypedDict):
    event_id: str
    dataset_id: str
    unit_id: str
    run_id: str
    cycle: int
    timestamp: str
    sensor: str
    detection_method: str
    observed_value: float
    severity: str
    score: float
    status: str


def _finite(value: Any) -> float | None:
    if isinstance(value, bool):
        return None
    try:
        number = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    return number if math.isfinite(number) else None


def _cycle(row: dict[str, Any]) -> int | None:
    raw = row.get("cycle")
    value = _finite(row.get("time_cycles") if raw is None or raw == "" else raw)
    if value is None or not value.is_integer() or not 1 <= value <= 2_147_483_647:
        return None
    return int(value)


def _timestamp(value: Any) -> str:
    try:
        parsed = value if isinstance(value, datetime) else datetime.fromisoformat(value)
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=timezone.utc)
        return parsed.astimezone(timezone.utc).isoformat()
    except (TypeError, ValueError, OverflowError):
        return MISSING_TIMESTAMP


def _boundaries(values: tuple[float, ...], name: str) -> tuple[float, ...]:
    parsed = tuple(_finite(value) for value in values)
    if (len(parsed) != len(SEVERITIES) or any(value is None for value in parsed)
            or parsed[0] < 0 or any(a >= b for a, b in zip(parsed, parsed[1:]))):
        raise ValueError(f"{name} requires four strictly increasing finite nonnegative boundaries")
    return parsed


def _severity(score: float, boundaries: tuple[float, ...]) -> str | None:
    for boundary, severity in reversed(tuple(zip(boundaries, SEVERITIES))):
        if score >= boundary:
            return severity
    return None


def _threshold_rules(catalogue: dict) -> dict[str, tuple[float | None, float | None]]:
    rules = {}
    for sensor, bounds in catalogue.items():
        if (not isinstance(sensor, str) or not sensor or not isinstance(bounds, dict)
                or bounds.keys() - {"low", "high"}):
            raise ValueError(f"Invalid threshold rule for {sensor!r}")
        low, high = (_finite(bounds.get(side)) for side in ("low", "high"))
        if ((low is None and high is None)
                or (low is None and bounds.get("low") is not None)
                or (high is None and bounds.get("high") is not None)
                or (low is not None and high is not None and low >= high)):
            raise ValueError(f"Invalid threshold bounds for {sensor!r}")
        rules[sensor] = (low, high)
    return rules


def _threshold_score(value: float, low: float | None, high: float | None) -> float | None:
    if low is not None and value < low:
        return (low - value) / max(abs(low) * 0.05, 1e-6)
    if high is not None and value > high:
        return (value - high) / max(abs(high) * 0.05, 1e-6)
    return None


def anomaly_event_id(
    identity: tuple[str, str, str], cycle: int, sensor: str, method: str,
) -> str:
    # Preserve existing IDs for telemetry identifiers and sensor names.
    key = "|".join((*map(str, identity), str(cycle), sensor, method))
    digest = hashlib.sha256(key.encode()).hexdigest()[:32]
    return str(uuid.UUID(digest))


def _event(identity, cycle, timestamp, sensor, method, value, severity, score) -> AnomalyEvent:
    dataset_id, unit_id, run_id = identity
    return AnomalyEvent(
        event_id=anomaly_event_id(identity, cycle, sensor, method),
        dataset_id=dataset_id, unit_id=unit_id,
        run_id=run_id, cycle=cycle, timestamp=timestamp, sensor=sensor,
        detection_method=method, observed_value=value, severity=severity,
        score=round(score, 4), status="open",
    )


def _index_cycles(rows, identity, sensors):
    """Collapse identical rows and mark conflicting copies of a cycle unusable."""
    indexed = {}
    for row in rows:
        if any(str(row.get(field, part)) != str(part)
               for field, part in zip(IDENTITY_FIELDS, identity)):
            continue
        cycle = _cycle(row)
        if cycle is None:
            continue
        sample = (_timestamp(row.get("timestamp")), tuple(_finite(row.get(s)) for s in sensors))
        indexed[cycle] = sample if indexed.get(cycle, sample) == sample else None
    return indexed


def detect_anomalies(
    records: list[dict[str, Any]],
    dataset_id: str,
    unit_id: str,
    run_id: str,
    history: list[dict[str, Any]] | None = None,
    sensor_thresholds: dict[str, dict[str, float | None]] | None = None,
    zscore_min_std: float = 1e-4,
    *,
    zscore_window: int = 100,
    zscore_min_history: int = MINIMUM_WINDOW_FOR_ZSCORE,
    zscore_severity_thresholds: tuple[float, ...] = ZSCORE_SEVERITY_THRESHOLDS,
    threshold_severity_thresholds: tuple[float, ...] = THRESHOLD_SEVERITY_THRESHOLDS,
    on_healthy: Callable[[str, str, int], None] | None = None,
) -> list[AnomalyEvent]:
    """Evaluate one engine run. Untagged rows are scoped to the supplied identity.

    The window counts prior unique, usable cycle rows. Missing readings occupy
    a slot but do not contribute to that sensor's statistics. Evaluation rows
    take precedence over history at matching cycles and enter the window only
    after scoring. Pass an empty catalogue to disable threshold scoring.
    on_healthy receives sensor, method and cycle only for evaluated healthy readings.
    """
    if (type(zscore_window) is not int or type(zscore_min_history) is not int
            or not 2 <= zscore_min_history <= zscore_window):
        raise ValueError("Require 2 <= zscore_min_history <= zscore_window")
    min_std = _finite(zscore_min_std)
    if min_std is None or min_std <= 0:
        raise ValueError("zscore_min_std must be positive and finite")
    z_boundaries = _boundaries(zscore_severity_thresholds, "Z-score severity")
    t_boundaries = _boundaries(threshold_severity_thresholds, "Threshold severity")
    rules = _threshold_rules(
        DEFAULT_SENSOR_THRESHOLDS if sensor_thresholds is None else sensor_thresholds
    )
    identity = (dataset_id, unit_id, run_id)
    sensors = sorted(ZSCORE_SENSORS | rules.keys())
    evaluation = _index_cycles(records, identity, sensors)
    timeline = _index_cycles(history or [], identity, sensors)
    timeline.update(evaluation)
    prior = deque(maxlen=zscore_window)
    events = []
    for cycle, sample in sorted(timeline.items()):
        if sample is None:
            continue
        timestamp, values = sample
        if cycle in evaluation:
            for index, (sensor, value) in enumerate(zip(sensors, values)):
                if value is None:
                    continue
                if sensor in ZSCORE_SENSORS and len(prior) >= zscore_min_history:
                    baseline = [row[index] for row in prior if row[index] is not None]
                    if len(baseline) >= zscore_min_history:
                        std = pstdev(baseline)
                        if std >= min_std:
                            score = abs((value - mean(baseline)) / std)
                            severity = _severity(score, z_boundaries)
                            if math.isfinite(score):
                                if severity:
                                    events.append(_event(identity, cycle, timestamp, sensor, "zscore",
                                                         value, severity, score))
                                elif on_healthy is not None:
                                    on_healthy(sensor, "zscore", cycle)
                if sensor in rules:
                    score = _threshold_score(value, *rules[sensor])
                    if score is None:
                        if on_healthy is not None:
                            on_healthy(sensor, "threshold", cycle)
                    elif math.isfinite(score):
                        severity = _severity(score, t_boundaries)
                        if severity:
                            events.append(_event(identity, cycle, timestamp, sensor, "threshold",
                                                 value, severity, score))
        prior.append(values)
    return events


class IsolationForestDetector:
    """Fit on explicitly tagged reference rows and score held-out engines."""

    def __init__(
        self,
        features: tuple[str, ...] = tuple(sorted(ZSCORE_SENSORS)),
        *,
        contamination: float = 0.05,
        random_seed: int = 42,
        n_estimators: int = 100,
        min_training_rows: int = 32,
    ):
        self._features = tuple(features)
        if (not self._features or any(not isinstance(s, str) or not re.fullmatch(r"sensor_[1-9][0-9]*", s)
                                      for s in self._features)
                or len(set(self._features)) != len(self._features)):
            raise ValueError("features must be ordered, unique sensor field names")
        fraction = _finite(contamination)
        if fraction is None or not 0 < fraction <= 0.5:
            raise ValueError("contamination must be in (0, 0.5]")
        if type(random_seed) is not int or not 0 <= random_seed < 2**32:
            raise ValueError("random_seed must be a 32-bit unsigned integer")
        if type(n_estimators) is not int or n_estimators < 1:
            raise ValueError("n_estimators must be a positive integer")
        if type(min_training_rows) is not int or min_training_rows < 2:
            raise ValueError("min_training_rows must be an integer >= 2")
        self._parameters = dict(contamination=fraction, random_state=random_seed,
                                n_estimators=n_estimators)
        self._min_training_rows = min_training_rows
        self._model = None
        self._training_engines = frozenset()
        self.artifact_version: str | None = None

    @property
    def features(self) -> tuple[str, ...]:
        return self._features

    def _samples(self, rows):
        samples = {}
        for row in rows:
            identity = tuple(row.get(field) for field in IDENTITY_FIELDS)
            cycle = _cycle(row)
            if cycle is None or any(not isinstance(part, str) or not part.strip() for part in identity):
                raise ValueError("Isolation Forest rows require dataset, unit, run and a valid cycle")
            values = tuple(_finite(row.get(sensor)) for sensor in self.features)
            if any(value is None or abs(value) > 3.4028234663852886e38 for value in values):
                raise ValueError("Isolation Forest requires complete finite float32 sensor inputs")
            key = (*identity, cycle)
            sample = (_timestamp(row.get("timestamp")), values)
            if samples.get(key, sample) != sample:
                raise ValueError("Conflicting Isolation Forest samples at one cycle")
            samples[key] = sample
        return sorted(samples.items())

    def fit(self, reference_rows: list[dict[str, Any]]) -> IsolationForestDetector:
        """Fit on deduplicated rows tagged split='train'."""
        if any(row.get("split") != "train" for row in reference_rows):
            raise ValueError("Isolation Forest fit requires explicitly tagged train rows")
        samples = self._samples(reference_rows)
        if len(samples) < self._min_training_rows:
            raise ValueError("Insufficient unique Isolation Forest training rows")

        from sklearn import __version__
        from sklearn.ensemble import IsolationForest

        model = IsolationForest(**self._parameters, n_jobs=1)
        model.fit([values for _, (_, values) in samples])
        metadata = {
            "schema_version": 1, "sklearn": __version__, "features": self.features,
            "parameters": self._parameters, "min_training_rows": self._min_training_rows,
            "reference": [(key, values) for key, (_, values) in samples],
        }
        version = hashlib.sha256(json.dumps(metadata, sort_keys=True).encode()).hexdigest()
        self._training_engines = frozenset(key[:2] for key, _ in samples)
        self._model = model
        self.artifact_version = version
        return self

    def predict(
        self, records: list[dict[str, Any]], *, feature_order: tuple[str, ...] | None = None,
    ) -> list[AnomalyEvent]:
        """Emit multivariate events for outliers from engines outside the fit set."""
        if self._model is None:
            raise RuntimeError("Fit the Isolation Forest before prediction")
        if feature_order is not None and tuple(feature_order) != self.features:
            raise ValueError("Feature order differs from the fitted Isolation Forest")
        if any(row.get("split") == "train" for row in records):
            raise ValueError("Prediction requires rows outside the training partition")
        samples = self._samples(records)
        if any(key[:2] in self._training_engines for key, _ in samples):
            raise ValueError("Prediction engine overlaps the training population")
        if not samples:
            return []
        decisions = self._model.decision_function([values for _, (_, values) in samples])
        return [
            _event(key[:3], key[3], timestamp, "multivariate", "isolation_forest",
                   float(decision), "low", float(-decision))
            for (key, (timestamp, _)), decision in zip(samples, decisions)
            if decision < 0
        ]


def evaluate_rul_alert(
    run_id: str,
    dataset_id: str,
    unit_id: str,
    cycle: int,
    predicted_rul: float,
    timestamp: str,
    critical_threshold: float = 30.0,
    warning_threshold: float = 60.0,
) -> dict[str, Any] | None:
    """Evaluate whether a stored RUL prediction should trigger an alert.

    Returns a dict with alert fields if the prediction breaches a threshold,
    or None if the prediction is healthy.

    NOTE: The acceptance run predictions (~118-122 cycles) will NOT trigger
    either threshold with the defaults of 30/60. This is intentional.
    """
    if predicted_rul <= critical_threshold:
        severity = "critical"
        message = (
            f"Engine {dataset_id}-{unit_id} (run {run_id}) is at cycle {cycle} "
            f"with RUL ≈ {predicted_rul:.1f} cycles — CRITICAL: below {critical_threshold:.0f}-cycle threshold."
        )
    elif predicted_rul <= warning_threshold:
        severity = "warning"
        message = (
            f"Engine {dataset_id}-{unit_id} (run {run_id}) is at cycle {cycle} "
            f"with RUL ≈ {predicted_rul:.1f} cycles — WARNING: below {warning_threshold:.0f}-cycle threshold."
        )
    else:
        return None

    alert_key = f"{dataset_id}|{unit_id}|{run_id}|rul_low|{severity}"
    alert_id_digest = hashlib.sha256(f"{alert_key}|{cycle}".encode()).hexdigest()[:32]
    dedup_key = hashlib.sha256(f"{dataset_id}|{unit_id}|{run_id}|rul_low".encode()).hexdigest()[:32]

    return {
        "alert_id": str(uuid.UUID(alert_id_digest)),
        "dedup_key": dedup_key,
        "alert_type": "rul_low",
        "severity": severity,
        "dataset_id": dataset_id,
        "unit_id": unit_id,
        "run_id": run_id,
        "cycle": cycle,
        "predicted_rul": predicted_rul,
        "message": message,
        "timestamp": timestamp,
        "status": "open",
    }
