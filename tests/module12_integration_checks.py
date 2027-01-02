"""Publication contracts for the reporting deployment and navigation."""
from pathlib import Path
import subprocess

from module12_reporting_checks import app

ROOT = Path(__file__).resolve().parents[1]
APP = ROOT / "frontend/digital-twin"


def test_reporting_deployment():
    docker = (ROOT / "backend/Dockerfile").read_text()
    assert "pip install --no-cache-dir -r requirements-module12.txt" in docker
    assert "reportlab" in (ROOT / "backend/requirements-module12.txt").read_text()
    compose = (ROOT / "docker-compose.yml").read_text(encoding="utf8")
    backend = compose.split("\n  backend:", 1)[1].split("\n  consumer:", 1)[0]
    assert 'command: ["uvicorn", "reporting:app", "--host", "0.0.0.0", "--port", "8000"]' in backend


def test_combined_app():
    paths = app.openapi()["paths"]
    for route in ("/api/health", "/api/auth/me", "/api/fleet/status", "/api/alerts",
                  "/api/anomalies", "/api/work-orders", "/api/reports/summary",
                  "/api/reports/{report_type}/export.{file_format}"):
        assert route in paths
    assert any(getattr(route, "path", "") == "/api/engines/{engine_id}/stream" for route in app.routes)


def test_report_navigation():
    html = (APP / "reports.html").read_text()
    assert html.index("auth-shared.js") < html.index("dist/reports.js")
    assert "dist/reports.css" in html
    for file in ("reports.css", "reports.js", "app.js"):
        assert (APP / "dist" / file).stat().st_size
    result = subprocess.run(["node", "tests/report-navigation.mjs"], cwd=APP,
                            capture_output=True, text=True, encoding="utf8", timeout=60)
    assert result.returncode == 0, result.stdout + result.stderr
