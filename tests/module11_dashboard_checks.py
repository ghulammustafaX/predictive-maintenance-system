"""Static delivery and deployment checks, without starting an HTTP service."""
import json
import re
from urllib.parse import urljoin

import pytest

from module11_fleet_checks import APP, ROOT


@pytest.mark.parametrize("prefix", ["/", "/frontend/"])
@pytest.mark.parametrize("suffix", ["digital-twin/", "digital-twin/index.html"])
def test_static_paths(prefix, suffix):
    html = (APP / "index.html").read_text(encoding="utf8")
    assert html.index("auth-shared.js") < html.index("dist/app.js")
    assert "dist/app.css" in html
    for path in re.findall(r'(?:src|href)="([^"]+)"', html):
        resolved = urljoin(prefix + suffix, path)
        assert resolved.startswith(prefix)
        assert (ROOT / "frontend" / resolved[len(prefix):]).is_file()
    assert urljoin(prefix+"dashboard/index.html", "../digital-twin/index.html") == prefix+"digital-twin/index.html"


def test_lock_and_build():
    manifest = json.loads((APP / "package.json").read_bytes())
    packages = json.loads((APP / "package-lock.json").read_bytes())["packages"]
    for group in ("dependencies", "devDependencies"):
        assert packages[""][group] == manifest[group]
        for name, version in manifest[group].items():
            assert packages["node_modules/"+name]["version"] == version
    assert all(meta["integrity"].startswith("sha512-") for key, meta in packages.items() if key)
    assert "digital_twin:app" in (ROOT/"backend/Dockerfile").read_text()


def test_layout_rules_and_keyboard_access():
    css = (APP / "dist/app.css").read_text(encoding="utf8")
    for rule in ("auto-fit", "950px", "780px", "570px", "overflow-x:auto", "focus-visible"):
        assert rule in css
    shared = (ROOT/"frontend/dashboard/dashboard.css").read_text(encoding="utf8")
    assert '[data-theme="dark"]' in shared and ":root" in shared
