"""Add a selected-run stream to the existing application without changing its HTTP routes."""
import asyncio
import re
from collections import OrderedDict
from time import monotonic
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


# Store only successful telemetry responses, never credentials or accounts.
_FRAME_TTL = 0.20
_MAX_FRAMES = 64
_recent = OrderedDict()
_inflight = {}
_guard = Lock()


def _authorize(token):
    with SessionLocal() as db:
        user = get_current_user(token, db)
        if user.role not in (UserRole.ADMIN, UserRole.MAINTENANCE_ENGINEER,
                             UserRole.FLOOR_OPERATOR, UserRole.VIEWER):
            raise HTTPException(403)
    return user


def _query(engine, run, user):
    end = datetime.now(timezone.utc)
    return fleet.engine_telemetry(engine, channels=None, start=end - timedelta(seconds=30),
                                  end=end, points=60, run_id=run, user=user)


async def _fetch(key, user):
    _, engine, run = key
    try:
        data = await run_in_threadpool(_query, engine, run, user)
        with _guard:
            _recent[engine, run] = (monotonic() + _FRAME_TTL, data)
            _recent.move_to_end((engine, run))
            if len(_recent) > _MAX_FRAMES:
                _recent.popitem(last=False)
        return data
    finally:
        with _guard:
            _inflight.pop(key, None)


async def _read(token, engine, run):
    # All permitted roles see identical telemetry. Check each viewer before
    # lookup. A future tenant-specific policy must also scope this key.
    user = await run_in_threadpool(_authorize, token)
    key = (asyncio.get_running_loop(), engine, run)
    with _guard:
        cached = _recent.get((engine, run))
        if cached and cached[0] > monotonic():
            return cached[1]
        _recent.pop((engine, run), None)
        task = _inflight.get(key)
        if task is None:
            task = _inflight[key] = asyncio.create_task(_fetch(key, user))
            # Observe failures even if every subscriber disconnects.
            task.add_done_callback(lambda done: None if done.cancelled() else done.exception())
    # A waiting viewer consumes no worker thread and cannot cancel a peer's read.
    return await asyncio.shield(task)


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
            data = await _read(token, engine_id, run_id)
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
