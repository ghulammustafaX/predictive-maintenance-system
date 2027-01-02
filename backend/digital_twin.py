"""Add a selected-run stream to the existing application without changing its HTTP routes."""
import asyncio
import re
from concurrent.futures import Future
from threading import Lock
from datetime import datetime, timedelta, timezone

from fastapi import HTTPException, WebSocket, WebSocketDisconnect
from starlette.concurrency import run_in_threadpool

from maintenance import app
from app.config import settings
from app.database import SessionLocal
from app.models import UserRole
from app.rbac import get_current_user
from app.routers import fleet


# Overlapping reads only. Never retain credentials or cache a completed frame.
_inflight = {}
_guard = Lock()


def _read(token, engine, run):
    with SessionLocal() as db:
        user = get_current_user(token, db)
        if user.role not in (UserRole.ADMIN, UserRole.MAINTENANCE_ENGINEER,
                             UserRole.FLOOR_OPERATOR, UserRole.VIEWER):
            raise HTTPException(403)
    # All allowed roles see the same telemetry. Revisit the key if visibility
    # ever becomes tenant- or account-specific. Each viewer authenticates above.
    key = (engine, run)
    with _guard:
        frame = _inflight.get(key)
        leader = frame is None
        if leader:
            frame = _inflight[key] = Future()
    if not leader:
        return frame.result()

    try:
        end = datetime.now(timezone.utc)
        data = fleet.engine_telemetry(engine, channels=None, start=end - timedelta(seconds=30),
                                      end=end, points=60, run_id=run, user=user)
    except BaseException as exc:
        frame.set_exception(exc)
        raise
    else:
        frame.set_result(data)
        return data
    finally:
        with _guard:
            del _inflight[key]


@app.websocket("/api/engines/{engine_id}/stream")
async def stream(socket: WebSocket, engine_id: str, run_id: str):
    origin = socket.headers.get("origin")
    allowed = settings.ALLOWED_ORIGINS
    local = "*" in allowed and re.fullmatch(r"http://(localhost|127\.0\.0\.1|\[::1\]):5500", origin or "")
    if (not origin or not (local or origin in allowed)
            or not fleet.ENGINE_ID_PATTERN.fullmatch(engine_id)
            or not fleet.RUN_ID_PATTERN.fullmatch(run_id)):
        await socket.close(1008)
        return
    await socket.accept()
    try:
        # Never put the bearer in the URL, access logs or subprotocol header.
        token = await asyncio.wait_for(socket.receive_text(), timeout=5)
        if not token or len(token) > 8192:
            await socket.close(4401)
            return
        while True:
            data = await run_in_threadpool(_read, token, engine_id, run_id)
            await socket.send_json({"engine_id": data["engine_id"], "run_id": run_id,
                                    "points": data["points"]})
            try:
                message = await asyncio.wait_for(socket.receive(), timeout=1)
            except asyncio.TimeoutError:
                continue
            if message["type"] != "websocket.disconnect":
                await socket.close(1008)
            return
    except (WebSocketDisconnect, OSError):
        return
    except HTTPException as exc:
        await socket.close({401: 4401, 403: 4403, 422: 1008}.get(exc.status_code, 1011))
    except asyncio.TimeoutError:
        await socket.close(1008)
    except Exception:
        await socket.close(1011)
