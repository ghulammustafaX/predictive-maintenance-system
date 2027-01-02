"""Run the fleet client suite and cross-check the existing FastAPI response."""
import json
from pathlib import Path
import subprocess
from unittest.mock import MagicMock

ROOT = Path(__file__).resolve().parents[1]
APP = ROOT / "frontend" / "digital-twin"


def run_suite(name, minimum):
    result = subprocess.run(
        ["node", "--test", "--test-reporter=tap", f"tests/{name}.test.mjs"],
        cwd=APP, capture_output=True, encoding="utf8", timeout=90,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    totals = {line.split()[1]: int(line.split()[2]) for line in result.stdout.splitlines()
              if line.startswith(("# pass ", "# fail ", "# skipped ", "# cancelled "))}
    assert totals["pass"] >= minimum
    assert totals["skipped"] == totals["fail"] == totals["cancelled"] == 0


def test_fleet_client():
    run_suite("fleet", 19)


def test_fastapi_fleet_shape(monkeypatch):
    monkeypatch.syspath_prepend(str(ROOT / "backend"))
    monkeypatch.setenv("DATABASE_URL", "sqlite://")
    from app.routers import fleet

    client = MagicMock()
    monkeypatch.setattr(fleet, "get_client", lambda: client)
    point = {"dataset_id":"FD004", "unit_id":"7", "_value":35, "timestamp":None}
    monkeypatch.setattr(fleet, "_rows", MagicMock(side_effect=[[point], []]))
    payload = fleet.fleet_status(user=MagicMock())
    client.close.assert_called_once()
    result = subprocess.run(
        ["node", "--input-type=module", "-e", """
import {parseFleet} from './src/api.js';
import {readFileSync} from 'node:fs';
console.log(JSON.stringify(parseFleet(JSON.parse(readFileSync(0,'utf8'))).engines));
"""], cwd=APP, input=json.dumps(payload), text=True, capture_output=True, check=True, timeout=30,
    )
    engine, = json.loads(result.stdout)
    assert (engine["id"], engine["dataset"], engine["unit"]) == ("FD004-007", "FD004", "7")
    assert engine["cycle"] == 35 and engine["health"] == "offline"
    assert engine["rul"] is engine["alerts"] is engine["anomalies"] is None
