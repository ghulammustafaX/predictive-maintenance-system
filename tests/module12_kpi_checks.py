"""Offline calculations over synthetic prediction and evaluation records."""
import json
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "backend"))
from app.routers import reports as api

NOW = datetime(2025, 1, 2, tzinfo=timezone.utc)
START = NOW - timedelta(days=1)
POINT = dict(dataset_id="FD001", unit_id="001", run_id="a", model_version="v1",
             timestamp=START.isoformat(), cycle=1, rul=90)


def aggregate(rows, **kwargs):
    q = api.Scope(start=START, end=NOW, **kwargs)
    return api.aggregate_predictions([POINT | row for row in rows], q, NOW)


def test_history_and_comparisons():
    data = aggregate([dict(cycle=2, rul=70, timestamp="2025-01-01T07:00:00+05:00"),
                      {}, dict(unit_id="2.0", rul=50), dict(run_id="b"),
                      dict(dataset_id="FD004"), dict(model_version="v2")], offset=1, limit=1)
    assert len(data["series"]) == 5 and len(data["datasets"]) == 4
    first = data["series"][0]
    assert first["latest"]["change"] == -20 and first["latest"]["cycle"] == 2
    assert first["average"] == 80 and first["minimum"] == 70
    assert data["datasets"][0]["average"] == 70
    assert data["observations"]["items"] == [first["latest"]]
    assert data["observations"]["total"] == 6


@pytest.mark.parametrize("dataset", ["FD001", "FD002", "FD003", "FD004"])
def test_isolation(dataset):
    data = aggregate([dict(dataset_id=dataset), dict(dataset_id=dataset, unit_id="2"),
                      dict(dataset_id=dataset, run_id="b"), dict(dataset_id="FD005")],
                     engine_id=dataset+"-001", run_id="a")
    assert data["observations"]["total"] == 1
    assert data["series"][0]["dataset_id"] == dataset


@pytest.mark.parametrize("bad", [dict(rul=x) for x in (None, -1, True, "3", float("inf"), float("nan"))]
                         + [dict(cycle=1.2), dict(cycle=-1), dict(unit_id="0"), dict(run_id=""),
                            dict(timestamp=None), dict(timestamp=NOW.isoformat()), dict(timestamp="bad"),
                            dict(timestamp="2025-01-01T01:00:00+02:00")])
def test_bad_observations(bad):
    assert not aggregate([bad])["series"]


def test_stale_and_future():
    q = api.Scope(start=START, end=NOW + timedelta(days=2))
    data = api.aggregate_predictions([POINT, POINT | dict(timestamp=q.end.isoformat()),
                                      POINT | dict(timestamp=(NOW + timedelta(days=1)).isoformat())],
                                     q, NOW + timedelta(seconds=1))
    assert data["series"][0]["stale"] and data["observations"]["total"] == 1
    assert aggregate([])["datasets"] == []


def test_evidence(tmp_path, monkeypatch):
    monkeypatch.setenv("PMS_EVALUATION_DIR", str(tmp_path))
    q = api.Scope(start=START, end=NOW)
    assert not api.evaluations(q)["available"]
    stem = "lstm_raw_20250101T000000Z"
    path = tmp_path / (stem + "_metadata.json")
    record = dict(version="20250101T000000Z", config_name="raw", checkpoint_path="/private/"+stem+".pt",
                  per_fd_test_results={"FD001": dict(rmse=4.2, mae=3, n_test_windows=20)})
    path.write_text(json.dumps(record))
    row, = api.evaluations(q)["items"]
    assert row["rmse"] == 4.2 and row["mae"] == 3 and row["sample_count"] == 20
    assert row["evaluated_at"] is None and row["artifact"] == stem+".pt"
    assert not api.evaluations(q.model_copy(update={"dataset_id": "FD002"}))["available"]
    assert not api.evaluations(q.model_copy(update={"run_id": "a"}))["available"]
    record["evaluated_at"] = "2025-01-01T05:00:00+04:00"
    path.write_text(json.dumps(record))
    assert api.evaluations(q)["items"][0]["evaluated_at"].hour == 1
    for bad in [dict(n_test_windows=0), dict(rmse=-2), dict(mae=float("nan")), dict(mae=7),
                dict(split="train"), dict(ground_truth_available=False)]:
        path.write_text(json.dumps(record | {"per_fd_test_results": {
            "FD001": record["per_fd_test_results"]["FD001"] | bad}}))
        assert not api.evaluations(q)["available"]
    path.write_text('{"rul": 10}')
    assert api.evaluations(q)["invalid_files"] == 1


def test_labeled_test_metrics(tmp_path, monkeypatch):
    """UT-46. Compare the logged test-window errors with independent labeled pairs."""
    monkeypatch.setenv("PMS_EVALUATION_DIR", str(tmp_path))
    actual = [10, 15, 20]
    predicted = [10, 18, 16]
    errors = [abs(x - y) for x, y in zip(predicted, actual, strict=True)]
    stem = "lstm_engineered_20250101T000000Z"
    record = dict(version="20250101T000000Z", config_name="engineered", checkpoint_path=stem+".pt",
                  per_fd_test_results={"FD003": dict(rmse=2.886751345948129, mae=2.3333333333333335,
                                                     n_test_windows=3)})
    (tmp_path / (stem+"_metadata.json")).write_text(json.dumps(record))
    q = api.Scope(start=START, end=NOW, dataset_id="FD003")
    item, = api.evaluations(q)["items"]
    assert item["sample_count"] == len(errors)
    assert item["rmse"] == pytest.approx((sum(e**2 for e in errors)/len(errors))**.5)
    assert item["mae"] == pytest.approx(sum(errors)/len(errors))
