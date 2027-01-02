"""Authorization contract for every route registered by the production FastAPI app."""

import urllib.request
from unittest.mock import MagicMock

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import event, text
from sqlalchemy.exc import OperationalError
from sqlalchemy.orm import Session

from module08_auth_security_checks import PASSWORD, credentials, google_identity, headers, login, seed, service
import main
from app.config import settings
from app.database import get_db
from app.models import UserRole
from app.routers import anomalies, fleet, rul


PUBLIC = {
    ("GET", "/api/auth/config"), ("POST", "/api/auth/google"),
    ("POST", "/api/auth/register"), ("GET", "/api/auth/verify-email"),
    ("POST", "/api/auth/verify-email"), ("POST", "/api/auth/resend-verification"),
    ("POST", "/api/auth/login"), ("POST", "/api/auth/refresh"),
    ("POST", "/api/auth/forgot-password"), ("POST", "/api/auth/reset-password"),
}
INFRASTRUCTURE = {("GET", "/api/health")}
FRAMEWORK = {"/docs", "/docs/oauth2-redirect", "/redoc", "/openapi.json"}
AUTHENTICATED = {
    ("GET", "/api/auth/me"), ("POST", "/api/auth/logout"),
    ("POST", "/api/auth/set-password"), ("POST", "/api/auth/change-password"),
    ("POST", "/api/auth/google/link"),
}
ALL_ROLES = {
    ("GET", "/api/fleet/status"),
    ("GET", "/api/engines/{engine_id}/telemetry"),
    ("GET", "/api/engines/{engine_id}/rul/latest"),
    ("GET", "/api/engines/{engine_id}/rul/history"),
    ("GET", "/api/anomalies"), ("GET", "/api/anomalies/{event_id}"),
    ("GET", "/api/alerts"), ("GET", "/api/alerts/{alert_id}"),
    ("GET", "/api/alerts/{alert_id}/audit"),
}
ADMINS = {
    ("GET", "/api/auth/users"), ("GET", "/api/auth/audit"),
    ("PATCH", "/api/auth/users/{user_id}/role"),
    ("POST", "/api/alerts/{alert_id}/resolve"),
}
WRITERS = {
    ("POST", "/api/anomalies/detect"), ("POST", "/api/alerts/{alert_id}/acknowledge"),
    ("POST", "/api/alerts/from-anomaly/{event_id}"), ("POST", "/api/alerts/evaluate-rul"),
}
LIVE = {("GET", "/api/dashboard/live")}
PROTECTED = AUTHENTICATED | ALL_ROLES | ADMINS | WRITERS | LIVE


WORK_ORDERS = {
    ("POST", "/api/work-orders"), ("GET", "/api/work-orders"),
    ("GET", "/api/work-orders/workload"),
    ("GET", "/api/work-orders/{work_order_id}/history"),
    ("GET", "/api/work-orders/{work_order_id}"),
    ("PATCH", "/api/work-orders/{work_order_id}"),
}
REPORTS = {("GET", "/api/reports/" + name) for name in (
    "summary", "rul-trends", "anomalies", "maintenance", "model-performance",
    "{report_type}/export.{file_format}",
)}


def check_inventory(application, extra):
    schema = application.openapi()["paths"]
    routes = {(method.upper(), path) for path, operations in schema.items() for method in operations}
    protected = PROTECTED | extra
    assert routes == PUBLIC | INFRASTRUCTURE | protected
    groups = (PUBLIC, INFRASTRUCTURE, AUTHENTICATED, ALL_ROLES, ADMINS, WRITERS, LIVE, extra)
    assert len(routes) == sum(map(len, groups))
    assert {route.path for route in application.routes if getattr(route, "path", "") in FRAMEWORK} == FRAMEWORK
    for method, path in routes:
        expected = [{"OAuth2PasswordBearer": []}] if (method, path) in protected else []
        assert schema[path][method.lower()].get("security", []) == expected, (method, path)


def test_production_routes_match_declared_auth_inventory():
    # Entry points extend the same FastAPI instance during collection.
    import sys
    extra = set()
    if getattr(sys.modules.get("maintenance"), "app", None) is main.app:
        extra |= WORK_ORDERS
    if getattr(sys.modules.get("reporting"), "app", None) is main.app:
        extra |= REPORTS
    check_inventory(main.app, extra)


@pytest.fixture
def actual_app(service, monkeypatch):
    _, engine, _, identities = service
    influx = MagicMock()
    influx.query_api.return_value.query.return_value = []
    for module in (main, fleet, rul):
        monkeypatch.setattr(module, "get_client", lambda: influx)
    monkeypatch.setattr(anomalies, "_get_influx", lambda: influx)

    def local():
        with Session(engine) as db:
            yield db

    monkeypatch.setattr(main, "engine", engine)
    monkeypatch.setitem(main.app.dependency_overrides, get_db, local)
    with TestClient(main.app) as client:
        yield client, engine, identities


def invoke(client, route, auth_headers=None):
    method, template = route
    path = template.format(engine_id="FD001-1", event_id="missing", alert_id="missing", user_id="missing")
    params = {"dataset_id": "FD001", "unit_id": "1", "run_id": "run-a"}
    bodies = {
        "/api/auth/set-password": {"new_password": PASSWORD},
        "/api/auth/change-password": {"current_password": "incorrect", "new_password": PASSWORD},
        "/api/auth/google/link": {"id_token": "fixture", "current_password": PASSWORD},
        "/api/auth/users/missing/role": {"role": "viewer"},
        "/api/alerts/evaluate-rul": {**params, "cycle": 1, "predicted_rul": 1000},
    }
    body = None if method == "GET" or path == "/api/auth/logout" else bodies.get(path, {})
    return client.request(method, path, params=params, json=body, headers=auth_headers)


@pytest.mark.parametrize("role", list(UserRole))
def test_every_protected_route_enforces_actual_roles(actual_app, role):
    client, engine, identities = actual_app
    name = seed(engine, role=role)
    identities["fixture"] = google_identity(email=name + "@example.com")
    session = credentials(engine, name)
    allowed = AUTHENTICATED | ALL_ROLES
    if role == UserRole.ADMIN:
        allowed |= ADMINS
    if role in (UserRole.ADMIN, UserRole.MAINTENANCE_ENGINEER):
        allowed |= WRITERS
    if role != UserRole.FLOOR_OPERATOR:
        allowed |= LIVE

    # Logout last because it revokes the tested family.
    for route in sorted(PROTECTED, key=lambda route: route[1].endswith("/logout")):
        result = invoke(client, route, session)
        if route in allowed:
            assert result.status_code in (200, 400, 404), (route, result.status_code, result.text)
        else:
            assert result.status_code == 403, route


@pytest.mark.parametrize("route", sorted(PROTECTED))
def test_all_protected_routes_require_bearer(actual_app, route):
    client, _, _ = actual_app
    result = invoke(client, route)
    assert result.status_code == 401, route
    assert result.headers["WWW-Authenticate"] == "Bearer"


def test_invalid_expired_refresh_and_disabled_sessions(actual_app, monkeypatch):
    client, engine, _ = actual_app
    seed(engine, role=UserRole.ADMIN)
    pair = login(client).json()
    with monkeypatch.context() as temporary:
        temporary.setattr(settings, "ACCESS_TOKEN_EXPIRE_MINUTES", -1)
        expired = credentials(engine, "person")
    for bad in (headers("malformed"), headers(pair["refresh_token"]), expired):
        assert client.get("/api/auth/users", headers=bad).status_code == 401
    with Session(engine) as db:
        db.execute(text("UPDATE users SET is_active = false WHERE id = :id"), {"id": "person"})
        db.commit()
    assert client.get("/api/auth/users", headers=headers(pair["access_token"])).status_code == 401


def test_unknown_database_role_fails_closed(actual_app):
    client, engine, _ = actual_app
    seed(engine, role=UserRole.ADMIN)
    session = credentials(engine, "person")
    with Session(engine) as db:
        db.execute(text("UPDATE users SET role = :role"), {"role": "UNKNOWN_ROLE"})
        db.commit()
    assert client.get("/api/auth/users", headers=session).status_code == 401


def test_public_health_omits_topology(actual_app, monkeypatch):
    client, _, _ = actual_app
    health = MagicMock()
    health.__enter__.return_value.status = 200
    monkeypatch.setattr(urllib.request, "urlopen", lambda *args, **kwargs: health)
    assert client.get("/api/health").json() == {"status": "ok", "latest_points": -1}


def test_auth_database_failure_is_generic_and_closed(actual_app):
    client, engine, _ = actual_app
    seed(engine, role=UserRole.ADMIN)
    session = credentials(engine, "person")

    def fail(conn, cursor, statement, parameters, context, executemany):
        if "FROM revoked_tokens" in statement:
            raise OperationalError(statement, parameters, RuntimeError("private database detail"))

    event.listen(engine, "before_cursor_execute", fail)
    try:
        response = client.get("/api/auth/users", headers=session)
        assert response.status_code == 503
        assert "private database detail" not in response.text
    finally:
        event.remove(engine, "before_cursor_execute", fail)


def test_public_registration_ignores_privileged_role_and_state(actual_app):
    client, _, _ = actual_app
    created = client.post("/api/auth/register", json={
        "email": "person@example.com", "full_name": "Person", "password": PASSWORD,
        "role": "admin", "is_verified": True, "auth_provider": "both",
    })
    assert created.status_code == 201
    assert created.json()["role"] == "viewer"
    assert created.json()["auth_provider"] == "local" and not created.json()["is_verified"]

def test_influx_readers_copy_rows_and_normalize_utc():
    from datetime import datetime, timedelta, timezone
    from types import SimpleNamespace

    stamp = datetime(2026, 1, 1, 5, tzinfo=timezone(timedelta(hours=5)))
    values = {'value': 12}
    records = [SimpleNamespace(values=values, get_time=lambda: stamp),
               SimpleNamespace(values={}, get_time=lambda: None)]
    api = MagicMock()
    api.query.return_value = [SimpleNamespace(records=records)]
    for reader in (fleet, rul):
        assert reader._rows(api, 'query') == [
            {'value': 12, 'timestamp': '2026-01-01T00:00:00+00:00'},
            {'timestamp': None},
        ]
        assert reader._flux_time(stamp) == '2026-01-01T00:00:00Z'
        assert reader._flux_time(datetime(2026, 1, 1)) == '2026-01-01T00:00:00Z'
    assert values == {'value': 12}


def test_classic_live_cycle_and_window():
    from datetime import datetime
    from types import SimpleNamespace

    api = MagicMock()
    api.query.return_value = [SimpleNamespace(records=[
        SimpleNamespace(values={"unit_id": "12", "_field": "time_cycles", "_value": 42},
                        get_time=lambda: datetime(2026, 1, 1)),
        SimpleNamespace(values={"_field": "sensor_1", "_value": 88}, get_time=lambda: None),
        SimpleNamespace(values={"time_cycles": 0}, get_time=lambda: None),
    ])]
    rows = main.latest_records(api)
    assert [row["time_cycles"] for row in rows] == [42, None, 0]
    assert rows[0]["timestamp"] == "2026-01-01T00:00:00+00:00"
    assert rows[0]["unit_id"] == 12 and rows[0]["sensor_1"] is None
    assert "range(start: -1h)" in api.query.call_args.args[0]
    assert main.WINDOW_LABEL == "Last hour"


@pytest.mark.parametrize("value", [float("nan"), float("inf"), "-Infinity", 10**400])
def test_classic_live_unsafe_number(value):
    assert main.to_number(value) is None


def test_live_counts_composite_engines_with_bounded_preview(monkeypatch):
    from datetime import datetime, timedelta, timezone
    from types import SimpleNamespace

    client = MagicMock()
    api = client.query_api.return_value
    monkeypatch.setattr(main, "get_client", lambda: client)
    now = datetime.now(timezone.utc)
    records = [
        SimpleNamespace(values={"dataset_id": dataset, "unit_id": str(unit),
                                "_field": "time_cycles", "_value": 10},
                        get_time=lambda n=i: now - timedelta(seconds=n))
        for i, (dataset, unit) in enumerate(
            [("FD002", 1)] + [("FD001", unit) for unit in range(1, 10)])
    ]
    api.query.return_value = [SimpleNamespace(records=records)]
    data = main.live_dashboard(user=MagicMock())
    query = api.query.call_args.args[0]
    assert query.index('last()') < query.index('group(columns: ["dataset_id", "unit_id"])')
    assert query.index('sort(columns: ["_time"], desc: true)') < query.index('limit(n: 1)')
    assert query.index('limit(n: 1)') < query.index('group()') < query.index('limit(n: 250)')
    assert data["metrics"]["unique_units"] == data["metrics"]["record_count"] == 10
    assert len(data["latest_records"]) == 8
    assert data["latest_record"]["dataset_id"] == "FD002"
    assert data["latest_timestamp"] == now.isoformat()
    client.close.assert_called_once()
    api.query.return_value = []
    empty = main.live_dashboard(user=MagicMock())
    assert empty["metrics"] == {"record_count": 0, "unique_units": 0, "unit_bar_percent": 0}
    assert empty["latest_records"] == []
