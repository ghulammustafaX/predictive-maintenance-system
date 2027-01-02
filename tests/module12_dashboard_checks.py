"""Feed real offline FastAPI report responses to the bundled React page."""
import base64
import json
from pathlib import Path
import subprocess
from datetime import datetime

from module12_reporting_checks import BASE, client, service, create, api, WorkOrder

APP = Path(__file__).resolve().parents[1] / "frontend/digital-twin"


def test_dashboard_downloads(client, service, tmp_path):
    bundle = APP / "dist/reports.js"
    assert bundle.exists() and bundle.stat().st_mtime_ns >= max(
        p.stat().st_mtime_ns for p in (APP / "src/reports").iterdir()
    ), "Run node frontend/digital-twin/build-reports.mjs first"
    order = create(service).json()
    with service[1].begin() as db:
        row = db.get(WorkOrder, order["id"])
        row.created_at = datetime(2025, 1, 1)
        row.status = "completed"
        row.completion = {"duration_minutes": 47}
    api.rul._rows.return_value = [
        dict(dataset_id="FD001", unit_id="1", run_id="run-a", cycle=i+1, model_version="lstm_24",
             timestamp=f"2025-01-01T00:{i:02d}:00Z", rul=80.25-i)
        for i in range(11)]
    stem = "lstm_raw_20250101T000000Z"
    (tmp_path/(stem+"_metadata.json")).write_text(json.dumps(dict(
        config_name="raw", version="20250101T000000Z", checkpoint_path=stem+".pt",
        per_fd_test_results={"FD001": dict(n_test_windows=123, mae=2.375, rmse=3.75)})))
    params = dict(dataset_id="FD001", unit_id="1", run_id="run-a", limit=10,
                  start="2025-01-01T00:00:00Z", end="2025-01-02T00:00:00Z")
    results = {}
    for key in ("summary", "rul-trends", "anomalies", "maintenance", "model-performance"):
        q = {k: v for k, v in params.items() if key != "model-performance" or k not in ("unit_id", "run_id")}
        response = client.get(BASE+key, params=q)
        assert response.status_code == 200
        results[key] = response.json()
    results["next"] = client.get(BASE+"summary", params=params | dict(offset=10)).json()
    for fmt in ("pdf", "csv"):
        response = client.get(BASE+"summary/export."+fmt, params=params | dict(offset=10))
        assert response.status_code == 200
        results[fmt] = base64.b64encode(response.content).decode()
    proc = subprocess.run(["node", "tests/reports.mjs"], cwd=APP, input=json.dumps(results),
                          capture_output=True, text=True, encoding="utf8", timeout=90)
    assert proc.returncode == 0, proc.stdout + proc.stderr
    assert "UT-48 passed" in proc.stdout
