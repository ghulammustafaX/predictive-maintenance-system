"""Exercise the production React build in jsdom with mocked authenticated HTTP."""
from module11_fleet_checks import APP, run_suite


def test_digital_twin_frontend():
    bundle = APP / "dist" / "app.js"
    assert bundle.exists(), "Run npm ci and npm run build in frontend/digital-twin first"
    assert bundle.stat().st_mtime_ns >= max(p.stat().st_mtime_ns for p in (APP / "src").iterdir()), (
        "Stale React build. Run npm run build before acceptance."
    )
    run_suite("frontend", 36)
