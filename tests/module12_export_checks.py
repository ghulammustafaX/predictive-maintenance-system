"""UT-48. Verify actual HTTP attachments against Stage 1 JSON without services."""
import csv
import json
from datetime import datetime
from io import BytesIO, StringIO

import pytest
from fastapi.testclient import TestClient
from pypdf import PdfReader

from module12_reporting_checks import (BASE, DATES, AnomalyRecord, WorkOrder, api, app,
                                       auth, client, create, service)


def download(client, name, fmt, params):
    response = client.get(BASE + name + "/export." + fmt, params=params)
    assert response.status_code == 200, response.text[:200]
    headers = response.headers
    assert headers["content-type"].startswith("application/pdf" if fmt == "pdf" else "text/csv")
    assert headers["content-disposition"].startswith(f'attachment; filename="pms-{name}-')
    assert headers["content-disposition"].endswith(f'.{fmt}"')
    assert headers["cache-control"] == "private, no-store"
    assert headers["x-content-type-options"] == "nosniff"
    return response.content


def cells(content):
    return list(csv.DictReader(StringIO(content.decode("utf-8-sig"), newline="")))


def pages(content):
    return [page.extract_text() for page in PdfReader(BytesIO(content), strict=True).pages]


@pytest.mark.parametrize("fmt", ["pdf", "csv"])
@pytest.mark.parametrize("report", ["summary", "maintenance", "anomalies", "model-performance", "rul-trends"])
def test_access(client, report, fmt):
    url = BASE + report + "/export." + fmt
    assert TestClient(app).get(url).status_code == 401
    for role in ("viewer", "floor_operator"):
        assert client.get(url, headers=auth(role)).status_code == 403
    assert client.get(url, headers=auth("maintenance_engineer"), params=DATES).status_code == 200
    assert download(client, report, fmt, DATES)


def test_ut48(client, service):
    selection = DATES | {"engine_id": "FD001-005", "run_id": "trial-7"}
    order = create(service, unit_id="5", run_id="trial-7").json()
    with service[1].begin() as db:
        row = db.get(WorkOrder, order["id"])
        row.created_at = datetime(2025, 1, 1)
        row.status = "completed"
        row.completion = {"duration_minutes": 47}
        db.add(AnomalyRecord(event_id="critical-5", dataset_id="FD001", unit_id="5",
                             run_id="trial-7", cycle=9, timestamp="2025-01-01T03:00:00+00:00",
                             sensor="sensor_14", detection_method="threshold",
                             observed_value=101, severity="critical", score=4))
    point = dict(dataset_id="FD001", unit_id="5", run_id="trial-7", model_version="lstm_24",
                 cycle=9, timestamp="2025-01-01T00:00:00Z", rul=78.25)
    api.rul._rows.return_value = [point, point | dict(rul=73.25, cycle=10, timestamp="2025-01-01T04:30:00Z"),
                                  point | dict(unit_id="6", rul=991), point | dict(dataset_id="FD004", rul=992),
                                  point | dict(run_id="unrelated", rul=993),
                                  point | dict(timestamp=DATES["end"], rul=994)]
    source = client.get(BASE+"summary", params=selection).json()
    series, = source["rul"]["series"]
    assert series["average"] == 75.75 and source["anomalies"]["total"] == 1
    assert source["maintenance"]["average_duration_minutes"] == 47
    rows = cells(download(client, "summary", "csv", selection))
    pdf = "\n".join(pages(download(client, "summary", "pdf", selection)))
    keyed = {(r["Section"], r["Field"]): (r["Value"], r["Unit"]) for r in rows}
    for section, field, value, unit in [
        ("Selection", "Engine", "FD001-005", ""), ("Selection", "Run", "trial-7", ""),
        ("Selection", "Start inclusive", "2025-01-01T00:00:00Z", "UTC"),
        ("Engine RUL", "Mean", series["average"], "cycles"),
        ("Engine RUL", "Min", series["minimum"], "cycles"),
        ("Latest predictions", "RUL", series["latest"]["rul"], "cycles"),
        ("Latest predictions", "Change", -5.0, "cycles"),
        ("Latest predictions", "Time", "2025-01-01T04:30:00Z", "UTC"),
        ("Latest predictions", "Model version", "lstm_24", ""),
        ("Anomaly frequency", "Total", source["anomalies"]["total"], "events"),
        ("Maintenance effectiveness", "Average duration minutes", 47, "minutes"),
        ("Maintenance effectiveness", "Completion rate", source["maintenance"]["completion_rate"], "fraction"),
    ]:
        assert keyed[section, field] == (str(value), unit)
        assert str(value) in pdf and unit in pdf
    assert "sensor_14" in pdf and "critical" in pdf and "no telemetry identity" in pdf
    assert all(x not in pdf and x not in str(rows) for x in ("unrelated", "FD004", "sensor_2", "991", "994"))


def test_evaluation(client, tmp_path):
    name = "lstm_raw_20250101T000000Z"
    (tmp_path/(name+"_metadata.json")).write_text(json.dumps(dict(
        config_name="raw", version="20250101T000000Z", checkpoint_path="/private/"+name+".pt",
        per_fd_test_results={"FD002": dict(n_test_windows=123, mae=2.375, rmse=3.75)})))
    params = DATES | dict(dataset_id="FD002")
    for fmt in ("csv", "pdf"):
        raw = download(client, "model-performance", fmt, params)
        content = str(cells(raw)) if fmt == "csv" else " ".join(pages(raw))
        for token in ("FD002", name, "123", "2.375", "3.75", "cycles", "N/A", "windows", "test"):
            assert token in content
        assert "/private" not in content


def test_pagination_and_formula_safety(client):
    api.rul._rows.return_value = [dict(dataset_id="FD001", unit_id="1", run_id="-formula",
        cycle=i+1, model_version=' =SUM(1,2)', timestamp="2025-01-01T00:00:00Z", rul=300-i)
        for i in range(130)]
    params = DATES | dict(limit=100, offset=10)
    rows = cells(download(client, "rul-trends", "csv", params))
    history = [r for r in rows if r["Section"] == "Prediction history"]
    assert [r["Value"] for r in history if r["Field"] == "Cycle"] == list(map(str, range(11,111)))
    assert {r["Value"] for r in history if r["Field"] == "Change"} == {"-1.0"}
    assert {r["Value"] for r in history if r["Field"] == "Run"} == {"'-formula"}
    assert {r["Value"] for r in history if r["Field"] == "Model version"} == {"' =SUM(1,2)"}
    result = pages(download(client, "rul-trends", "pdf", params))
    assert len(result) > 1 and "Prediction history (continued)" in result[-1]
    assert "191.0" in result[-1] and "290.0" in "".join(result)


@pytest.mark.parametrize("fmt", ["pdf", "csv"])
def test_errors(client, monkeypatch, fmt):
    url = BASE+"summary/export."+fmt
    for params in ({"limit": 501}, {"engine_id": "FD005-1"}, {"run_id": ["a","b"]}):
        assert client.get(url, params=params).status_code == 422
    assert client.get(BASE+"summary/export.exe").status_code == 422
    assert client.get(BASE+"invalid/export."+fmt).status_code == 422
    api.rul.get_client.side_effect = RuntimeError("secret")
    result = client.get(url)
    assert result.status_code == 503 and "secret" not in result.text
    assert download(client, "maintenance", fmt, DATES)
    def broken(*args):
        raise RuntimeError("sensitive path")
    monkeypatch.setattr(api.report_exports, fmt+"_bytes", broken)
    result = client.get(BASE+"maintenance/export."+fmt)
    assert result.status_code == 503 and "sensitive" not in result.text
    assert "content-disposition" not in result.headers
    assert client.get(BASE+"maintenance").status_code == 200


@pytest.mark.parametrize("fmt", ["csv", "pdf"])
def test_oversized_identifier(client, fmt):
    api.rul._rows.return_value = [dict(dataset_id="FD001", unit_id="1", run_id="a",
        cycle=1, model_version="x"*1025, timestamp="2025-01-01T00:00:00Z", rul=1)]
    response = client.get(BASE+"rul-trends/export."+fmt, params=DATES)
    assert response.status_code == 422 and "content-disposition" not in response.headers


def test_dense_history_interval_and_page_coverage(client):
    """One hundred engines, one reading per minute, split on an actual sample."""
    from datetime import timedelta, timezone
    import re

    start = datetime(2025, 1, 1, tzinfo=timezone.utc)
    rows = [dict(dataset_id="FD001", unit_id=str(unit), run_id="run-a",
                 cycle=minute+1, model_version="lstm", rul=120-minute,
                 timestamp=(start + timedelta(minutes=minute)).isoformat())
            for minute in range(60) for unit in range(1, 101)]

    def flux(_client, query):
        left, right = re.search(r"range\(start: (.*?), stop: (.*?)\)", query).groups()
        cap = int(re.search(r"limit\(n: (\d+)\)", query)[1])
        lo, hi = map(datetime.fromisoformat, (left, right))
        return [r for r in rows if lo <= datetime.fromisoformat(r["timestamp"]) < hi][:cap]

    api.rul._rows.side_effect = flux
    params = dict(start=start.isoformat(), end=(start + timedelta(hours=1)).isoformat(), limit=500)
    path = BASE + "rul-trends"
    for suffix in ("", "/export.csv", "/export.pdf"):
        assert client.get(path+suffix, params=params).status_code == 422
    seen, names = [], set()
    for half in range(2):
        lo = start + timedelta(minutes=30*half)
        span = dict(params, start=lo.isoformat(), end=(lo+timedelta(minutes=30)).isoformat())
        data = client.get(path, params=span).json()
        assert data["observations"]["total"] == 3000
        assert data["datasets"][0]["average"] == 105.5 - 30*half
        for offset in range(0, 3000, 500):
            response = client.get(path+"/export.csv", params=dict(span, offset=offset))
            assert response.status_code == 200
            names.add(response.headers["content-disposition"])
            records = {}
            for row in cells(response.content):
                if row["Section"] == "Prediction history":
                    records.setdefault(row["Record"], {})[row["Field"]] = row["Value"]
            seen.extend((int(r["Unit"]), int(r["Cycle"])) for r in records.values())
    assert len(names) == 12
    assert sorted(seen) == [(unit, cycle) for unit in range(1, 101) for cycle in range(1, 61)]
