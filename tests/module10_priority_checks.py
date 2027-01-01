"""Priority decisions and synthetic InfluxDB rows."""
from datetime import datetime, timedelta, timezone
import pytest

from module10_work_order_checks import PATH, api, auth, create, service
from app import work_orders as policy


@pytest.mark.parametrize("rul,severity,expected", [
    (0,None,"critical"), (30,None,"critical"), (30.1,None,"high"), (60,None,"high"),
    (60.1,None,"medium"), (120,None,"medium"), (121,None,"low"), (None,None,"low"),
    (200,"critical","critical"), (100,"high","high"), (200,"medium","medium"),
    (30,"low","critical"), (None,"high","high"), (45,"critical","critical")])
def test_priority(rul, severity, expected):
    first = policy.score(rul, severity)
    assert first[0] == expected and first == policy.score(rul, severity)
    if severity == expected and severity != "low":
        assert first[1]["basis"] == "anomaly"


@pytest.mark.parametrize("bad", [True, -1, "30", float("nan"), float("inf"), -float("inf")])
def test_invalid_rul(bad):
    with pytest.raises(ValueError):
        policy.score(bad, None)


def test_config(monkeypatch):
    monkeypatch.setenv("WORK_ORDER_RUL_CRITICAL", "40")
    monkeypatch.setattr(policy, "LIMITS", policy.thresholds())
    assert policy.score(40, None)[0] == "critical"
    monkeypatch.setenv("WORK_ORDER_RUL_MEDIUM", "nan")
    with pytest.raises(ValueError):
        policy.thresholds()


def point(cycle, rul, days=-1, **overrides):
    stamp = datetime.now(timezone.utc) + timedelta(days=days)
    return dict(dataset_id="FD001", unit_id="1.0", run_id="run-a", timestamp=stamp.isoformat(),
                cycle=cycle, rul=rul, model_version="test", preprocessing_artifact_version="fixture") | overrides


def test_cycle_precedence_no_future_or_foreign_data(service):
    api.rul._rows.return_value = [point(22, 90, -2), point(20, 4), point(24, 3),
                                  point(23, 1, 1), point(23, 1, run_id="other"),
                                  point(23, 1, unit_id="2"), point(23, 1, dataset_id="FD004")]
    result = create(service, use_prediction=True, as_of_cycle=23)
    assert result.status_code == 201, result.text
    data = result.json()
    assert data["prediction"]["cycle"] == 22 and data["priority"] == "medium"
    assert data["prediction"]["unit_id"] == "1.0"
    assert data["original_reason"]["thresholds"]["critical"] == 30
    assert "r.cycle <= 23" in api.rul._rows.call_args.args[1]


def test_manual_approval_survives_edits(service):
    api.rul._rows.return_value = [point(22, 115)]
    item = create(service, use_prediction=True, anomaly_event_id="event").json()
    assert item["priority"] == "high"
    path = PATH + "/" + item["id"]
    client = service[0]
    assert client.patch(path, headers=auth(), json={"priority":"critical"}).status_code == 200
    api.rul._rows.return_value = [point(23, 300)]
    current = client.patch(path, headers=auth(), json={"description":"Updated plan"}).json()
    assert current["priority"] == "critical" and current["approved_by"] == "admin"
    assert current["original_reason"] == item["original_reason"]
    assert current["prediction"] == item["prediction"]
    assert api.rul._rows.call_count == 1


@pytest.mark.parametrize("value", [float("nan"), -1, None, float("inf")])
def test_invalid_persisted_rul(service, value):
    api.rul._rows.return_value = [point(21, value)]
    assert create(service, use_prediction=True).status_code == 422
