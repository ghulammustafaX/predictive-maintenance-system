"""Real ASGI WebSocket and HTTP handlers, synthetic accounts, no live storage."""
import pytest
from fastapi.testclient import TestClient
from starlette.websockets import WebSocketDisconnect
from unittest.mock import MagicMock

from module10_work_order_checks import service, auth, UserRole, User
import digital_twin as twin

PATH = "/api/engines/FD001-001/stream?run_id=run-a"
ORIGIN = {"origin": "http://localhost:5500"}


@pytest.fixture
def client(service, monkeypatch):
    monkeypatch.setattr(twin.settings, "ALLOWED_ORIGINS", [ORIGIN["origin"]])
    monkeypatch.setattr(twin, "SessionLocal", service[1])
    monkeypatch.setattr(twin.fleet, "get_client", MagicMock())
    def rows(query_api, query):
        assert 'r.run_id == "run-a"' in query and 'r.dataset_id == "FD001"' in query
        return [dict(run_id="run-a", timestamp="2026-01-01T00:00:00Z", time_cycles=42,
                     **{f"sensor_{i}": i for i in range(1, 22)})]
    monkeypatch.setattr(twin.fleet, "_rows", rows)
    # No lifespan startup or external connections.
    return TestClient(twin.app)


@pytest.mark.parametrize("role", list(UserRole))
def test_stream(client, role):
    with client.websocket_connect(PATH, headers=ORIGIN) as ws:
        ws.send_text(auth(role.value)["Authorization"].split()[1])
        frame = ws.receive_json()
        assert frame["engine_id"] == "FD001-001" and frame["run_id"] == "run-a"
        assert frame["points"][0]["cycle"] == 42
        for i in range(1, 22):
            assert frame["points"][0][f"sensor_{i}"] == i


@pytest.mark.parametrize("bad_origin", [True,False])
def test_stream_access(client, bad_origin):
    with pytest.raises(WebSocketDisconnect) as result:
        with client.websocket_connect(PATH, headers={} if bad_origin else ORIGIN) as ws:
            ws.send_text("invalid")
            ws.receive_json()
    assert result.value.code == (1008 if bad_origin else 4401)


def test_revocation_during_stream(client, service):
    with client.websocket_connect(PATH, headers=ORIGIN) as ws:
        ws.send_text(auth("viewer")["Authorization"].split()[1])
        ws.receive_json()
        with service[1].begin() as session:
            session.get(User, "viewer").is_active = False
        with pytest.raises(WebSocketDisconnect) as result:
            ws.receive_json()
        assert result.value.code == 4401


def test_http_inventory(client):
    paths = twin.app.openapi()["paths"]
    for route in ("/api/fleet/status", "/api/engines/{engine_id}/telemetry",
                  "/api/engines/{engine_id}/rul/latest", "/api/engines/{engine_id}/rul/history",
                  "/api/anomalies", "/api/alerts", "/api/alerts/{alert_id}/audit",
                  "/api/work-orders", "/api/work-orders/{work_order_id}/history"):
        assert paths[route]["get"]["security"]


def test_successive_frames(client, monkeypatch):
    calls = 0

    def samples(query_api, query):
        nonlocal calls
        calls += 1
        return [dict(run_id="run-a", timestamp=f"2026-01-01T00:00:0{calls}Z",
                     time_cycles=calls, sensor_1=100 + calls)]

    monkeypatch.setattr(twin.fleet, "_rows", samples)
    with client.websocket_connect(PATH, headers=ORIGIN) as ws:
        ws.send_text(auth("viewer")["Authorization"].split()[1])
        assert [ws.receive_json()["points"][0]["sensor_1"] for _ in range(2)] == [101, 102]


def test_selected_run_chain(service, client, monkeypatch):
    from app.anomaly_alert_bridge import promote_anomaly
    from app.models import AnomalyRecord
    from app.routers import rul
    from module10_work_order_checks import TASK, get_db

    with service[1].begin() as db:
        alert = promote_anomaly(db, db.get(AnomalyRecord, "event")).alert
        alert_id = alert.id
    source = {"dataset_id":"FD001", "unit_id":"1", "run_id":"run-a"}
    monkeypatch.setitem(twin.app.dependency_overrides, get_db,
                        service[0].app.dependency_overrides[get_db])
    rul._rows.return_value = [dict(**source, cycle=20, rul=25, timestamp="2026-01-01T00:00:00Z")]
    order = client.post("/api/work-orders", headers=auth(),
                        json={**TASK, "source_alert_id":alert_id})
    assert order.status_code == 201, order.text

    def read(path, **params):
        result = client.get("/api/"+path, headers=auth("viewer"), params=params)
        assert result.status_code == 200, result.text
        return result.json()

    assert read("engines/FD001-001/rul/latest")["prediction"]["rul_cycles"] == 25
    assert read("engines/FD001-001/rul/history",run_id="run-a")["points"][0]["cycle"] == 20
    anomaly = read("anomalies", status="open", **source)["anomalies"][0]
    alert = read("alerts", status="open", **source)["alerts"][0]
    assert alert["source_event_id"] == anomaly["event_id"] == "event"
    audit = read(f"alerts/{alert_id}/audit", **source)["audit"]
    assert [row["action"] for row in audit] == ["created"]
    current = read("work-orders", **source)["work_orders"][0]
    assert current["original_reason"]["source_alert_id"] == alert_id
    assert read("work-orders/"+current["id"]+"/history")["history"][0]["actor_id"] == "admin"
    for name in ("anomalies", "alerts", "work-orders"):
        assert read(name, **{**source, "run_id":"other"})["total"] == 0


@pytest.mark.parametrize("failure", [False, True])
def test_overlapping_reads_share_only_the_same_run(monkeypatch, failure):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Event
    from types import SimpleNamespace

    started, waiting, release = Event(), Event(), Event()

    class ObservedFuture(twin.Future):
        def result(self, timeout=None):
            waiting.set()
            return super().result(timeout=5)

    def check(token, db):
        if token == "expired":
            raise twin.HTTPException(401)
        return SimpleNamespace(role=UserRole.VIEWER)

    def read(engine, run_id, **kwargs):
        if run_id == "run-a" and engine == "FD001-001":
            started.set()
            assert release.wait(5)
            if failure:
                raise RuntimeError("storage unavailable")
        return engine, run_id

    monkeypatch.setattr(twin, "SessionLocal", MagicMock())
    monkeypatch.setattr(twin, "Future", ObservedFuture)
    monkeypatch.setattr(twin, "get_current_user", MagicMock(side_effect=check))
    monkeypatch.setattr(twin.fleet, "engine_telemetry", MagicMock(side_effect=read))
    key = ("FD001-001", "run-a")
    with ThreadPoolExecutor(max_workers=2) as pool:
        first = pool.submit(twin._read, "viewer1", *key)
        try:
            assert started.wait(5)
            second = pool.submit(twin._read, "viewer2", *key)
            assert waiting.wait(5)
            assert twin.fleet.engine_telemetry.call_count == 1
            with pytest.raises(twin.HTTPException):
                twin._read("expired", *key)
            assert twin.get_current_user.call_count == 3
            for other in (("FD001-002", "run-a"), ("FD001-001", "run-b")):
                assert twin._read("viewer3", *other) == other
        finally:
            release.set()
        for task in (first, second):
            if failure:
                with pytest.raises(RuntimeError, match="storage unavailable"):
                    task.result(timeout=5)
            else:
                assert task.result(timeout=5) == key
    assert not twin._inflight
    twin.fleet.engine_telemetry.side_effect = None
    twin._read("viewer1", *key)
    assert twin.fleet.engine_telemetry.call_count == 4
