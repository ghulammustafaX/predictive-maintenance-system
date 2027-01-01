"""Offline JWT family lifecycle and browser refresh coordination checks."""

import subprocess
from datetime import datetime, timedelta, timezone
from pathlib import Path

import jwt
import pytest
from sqlalchemy import select
from sqlalchemy.orm import Session

from module08_auth_security_checks import REPLACEMENT, headers, login, parallel, seed, service
from app import auth_controls, security
from app.config import settings
from app.models import AuditLog, RevokedToken
from app.routers import auth


@pytest.fixture
def clock(monkeypatch):
    current = [datetime(2032, 1, 1, tzinfo=timezone.utc)]

    class JWTClock(datetime):
        @classmethod
        def now(cls, tz=None):
            return current[0].astimezone(tz) if tz else current[0].replace(tzinfo=None)

    monkeypatch.setattr(jwt.api_jwt, "datetime", JWTClock)
    monkeypatch.setattr(security, "token_now", lambda: current[0])
    monkeypatch.setattr(auth_controls, "now_epoch", lambda: current[0].timestamp())
    monkeypatch.setattr(auth, "_now", lambda: current[0].replace(tzinfo=None))

    def advance(seconds):
        current[0] += timedelta(seconds=seconds)
        return int(current[0].timestamp())

    return advance


def refresh(client, tokens):
    return client.post("/api/auth/refresh", json={"refresh_token": tokens["refresh_token"]})


def access(client, tokens):
    return client.get("/api/auth/me", headers=headers(tokens["access_token"]))


def test_replay_revokes_family_but_not_unrelated_login(service, clock):
    client, engine, _, _ = service
    seed(engine)
    original = login(client).json()
    other = login(client).json()
    successor = refresh(client, original).json()
    old_claims = security.decode_token(original["refresh_token"])
    new_claims = security.decode_token(successor["refresh_token"])
    assert old_claims["family"] == new_claims["family"]
    assert old_claims["jti"] != new_claims["jti"]
    assert old_claims["session_exp"] == new_claims["session_exp"]
    assert access(client, successor).status_code == 200
    assert refresh(client, original).status_code == 401
    assert access(client, original).status_code == access(client, successor).status_code == 401
    assert refresh(client, successor).status_code == 401
    assert access(client, other).status_code == refresh(client, other).status_code == 200
    with Session(engine) as db:
        replay, = db.scalars(select(AuditLog).where(AuditLog.event == "refresh_replay")).all()
        assert replay.user_id == "person" and replay.detail is None
        family = db.get(RevokedToken, auth_controls.family_marker(old_claims))
        assert family.expires_at == auth_controls.utc_datetime(old_claims["session_exp"])


def test_concurrent_refresh_creates_one_successor_then_revokes_it(service, clock):
    client, engine, _, _ = service
    seed(engine)
    original = login(client).json()
    responses = []

    def rotate(_):
        response = refresh(client, original)
        responses.append(response)
        return response

    assert parallel(rotate) == [200, 401]
    successor, = [response.json() for response in responses if response.status_code == 200]
    assert access(client, successor).status_code == 401
    assert refresh(client, successor).status_code == 401


def test_absolute_deadline_and_access_expiry(service, clock, monkeypatch):
    client, engine, _, _ = service
    seed(engine)
    monkeypatch.setattr(settings, "REFRESH_TOKEN_EXPIRE_DAYS", 1)
    monkeypatch.setattr(settings, "SESSION_MAX_AGE_DAYS", 2)
    original = login(client).json()
    deadline = security.decode_token(original["refresh_token"])["session_exp"]
    clock(23 * 3600)
    assert access(client, original).status_code == 401
    rotated = refresh(client, original).json()
    clock(23 * 3600)
    # The expired original cannot revoke a family with a live successor.
    assert refresh(client, original).status_code == 401
    last = refresh(client, rotated).json()
    assert security.decode_token(last["refresh_token"])["exp"] == deadline
    clock(2 * 3600)
    assert refresh(client, last).status_code == access(client, last).status_code == 401


def test_logout_uses_access_family_and_preserves_other_session(service, clock):
    client, engine, _, _ = service
    seed(engine)
    original = login(client).json()
    rotated = refresh(client, original).json()
    other = login(client).json()
    assert client.post("/api/auth/logout", headers=headers(original["access_token"]), json={
        "refresh_token": other["refresh_token"],
    }).status_code == 200
    assert access(client, rotated).status_code == refresh(client, rotated).status_code == 401
    assert access(client, other).status_code == refresh(client, other).status_code == 200


def test_reset_invalidates_all_independent_sessions(service, clock):
    client, engine, sent, _ = service
    seed(engine)
    sessions = [login(client).json(), login(client).json()]
    client.post("/api/auth/forgot-password", json={"email": "person@example.com"})
    assert client.post("/api/auth/reset-password", json={
        "token": sent["reset"][0], "new_password": REPLACEMENT,
    }).status_code == 200
    for tokens in sessions:
        assert access(client, tokens).status_code == refresh(client, tokens).status_code == 401
    assert login(client, password=REPLACEMENT).status_code == 200


def test_browser_serializes_refresh_across_two_tabs():
    source = Path(__file__).resolve().parents[1] / "frontend/authentication/auth-shared.js"
    script = r"""
const assert = require('node:assert/strict');
const vm = require('node:vm');
const source = require('node:fs').readFileSync(process.argv[1], 'utf8');
const records = new Map();
let queue = Promise.resolve();
let requests = 0;
const shared = {
  localStorage: {
    getItem: key => records.get(key) ?? null,
    setItem: (key, value) => records.set(key, value),
    removeItem: key => records.delete(key),
  },
  navigator: {locks: {request: (name, work) => {
    const next = queue.then(work);
    queue = next.catch(() => {});
    return next;
  }}},
  fetch: async (url, options) => {
    assert.equal(JSON.parse(options.body).refresh_token, 'fixture-refresh');
    requests++;
    await Promise.resolve();
    return {ok: true, json: async () => ({access_token: 'new-access', refresh_token: 'new-refresh'})};
  },
};
function tab() {
  const context = vm.createContext({...shared,
    window: {matchMedia: () => ({matches: false}), location: {}},
    document: {documentElement: {setAttribute() {}}, readyState: 'loading', addEventListener() {}},
  });
  return vm.runInContext(source + '\nAuth;', context);
}
(async () => {
  const first = tab();
  const second = tab();
  first.saveTokens('old-access', 'fixture-refresh');
  assert.deepEqual(await Promise.all(
    [first.tryRefresh('old-access'), first.tryRefresh('old-access'), second.tryRefresh('old-access')]
  ), [true, true, true]);
  assert.equal(requests, 1);
  assert.equal(second.getRefreshToken(), 'new-refresh');
  const saved = records.get('pms_session');
  shared.fetch = async () => ({ok: false, status: 429});
  const limitedTab = tab();
  await assert.rejects(limitedTab.tryRefresh('new-access'), /temporarily unavailable/);
  assert.equal(records.get('pms_session'), saved);
})().catch(error => {console.error(error); process.exitCode = 1;});
"""
    result = subprocess.run(["node", "-e", script, str(source)], capture_output=True,
                            text=True, timeout=20, check=False)
    assert result.returncode == 0, result.stderr