"""Offline Module 08 directory, audit, and expiry-store checks."""

from datetime import datetime, timedelta
import os
from pathlib import Path
import subprocess

import jwt
import pytest
from sqlalchemy import event, select
from sqlalchemy.exc import OperationalError
from sqlalchemy.orm import Session

from module08_auth_security_checks import credentials, headers, parallel, seed, service
from app import auth_controls, security
from app.config import settings
from app.models import AuditLog, AuthProvider, RevokedToken, User, UserRole


def test_filtered_directory_returns_only_safe_fields_with_stable_pages(service):
    client, engine, _, _ = service
    seed(engine, "admin", UserRole.ADMIN)
    seed(engine, "alpha", provider=AuthProvider.BOTH)
    seed(engine, "beta", provider=AuthProvider.BOTH)
    seed(engine, "inactive", active=False, provider=AuthProvider.BOTH)
    with Session(engine) as db:
        for user in db.scalars(select(User)):
            user.created_at = datetime(2025, 1, 1)
            if user.role == UserRole.VIEWER:
                user.full_name = "Quality % Lab" if user.id != "inactive" else "Quality Lab"
        db.commit()
    auth = credentials(engine, "admin")
    filters = {"q": "%", "role": "viewer", "is_active": "true",
               "is_verified": "true", "auth_provider": "both", "limit": 1}
    first = client.get("/api/auth/users", params=filters, headers=auth)
    second = client.get("/api/auth/users", params=filters | {"offset": 1}, headers=auth)
    assert first.headers["X-Has-More"] == "true" and second.headers["X-Has-More"] == "false"
    alpha, = first.json()
    assert (alpha["id"], second.json()[0]["id"]) == ("alpha", "beta")
    assert set(alpha) == {"id", "email", "full_name", "role", "auth_provider",
                          "is_active", "is_verified", "created_at"}
    assert alpha["auth_provider"] == "both"


@pytest.mark.parametrize("route", ["users", "audit"])
@pytest.mark.parametrize("params", [{"limit": -1}, {"limit": 0}, {"limit": 201}, {"offset": -1}, {"offset": 10001}])
def test_admin_rejects_out_of_range_pagination(service, route, params):
    client, engine, _, _ = service
    seed(engine, "admin", UserRole.ADMIN)
    assert client.get("/api/auth/" + route, params=params, headers=credentials(engine, "admin")).status_code == 422


def test_role_change_attribution_immediate_permissions_and_noop(service):
    client, engine, _, _ = service
    seed(engine, "admin", UserRole.ADMIN)
    seed(engine, "target")
    admin = credentials(engine, "admin")
    target = credentials(engine, "target")
    path = "/api/auth/users/target/role"
    assert client.get("/api/auth/audit", headers=target).status_code == 403
    assert client.patch(path, headers=target, json={"role": "admin"}).status_code == 403
    assert client.patch("/api/auth/users/admin/role", headers=admin, json={"role": "viewer"}).status_code == 400
    assert client.patch(path, headers=admin, json={"role": "admin"}).status_code == 200
    assert client.get("/api/auth/audit", headers=target).status_code == 200
    assert client.patch(path, headers=admin, json={"role": "admin"}).status_code == 200
    audit, = client.get("/api/auth/audit", params={"event": "role_changed", "actor_user_id": "admin"},
                        headers=admin).json()
    assert (audit["actor_user_id"], audit["target_user_id"], audit["user_id"]) == ("admin", "target", "admin")
    assert audit["detail"] == "viewer -> admin" and audit["timestamp"]
    assert client.get("/api/auth/audit", params={"actor_user_id": "target"}, headers=admin).json() == []
    assert client.patch(path, headers=admin, json={"role": "viewer"}).status_code == 200
    assert client.get("/api/auth/audit", headers=target).status_code == 403


def test_audit_pagination_legacy_attribution_public_events_and_redaction(service):
    client, engine, _, _ = service
    seed(engine, "admin", UserRole.ADMIN)
    seed(engine, "target")
    with Session(engine) as db:
        when = datetime(2025, 1, 1)
        db.add_all([
            AuditLog(id="z", event="role_changed", user_id="target", timestamp=when,
                     detail="viewer -> admin (target: private@example.com)"),
            AuditLog(id="y", event="login_failed", user_id="target", timestamp=when,
                     detail="fixture-secret-token"),
        ])
        db.commit()
    admin = credentials(engine, "admin")
    first = client.get("/api/auth/audit", params={"limit": 1}, headers=admin)
    second = client.get("/api/auth/audit", params={"limit": 1, "offset": 1}, headers=admin)
    assert first.headers["X-Has-More"] == "true" and second.headers["X-Has-More"] == "false"
    old_change, = first.json()
    failed_login, = second.json()
    assert old_change["attribution"] == "legacy_unverified" and not old_change["actor_user_id"]
    assert failed_login["target_user_id"] == "target" and not failed_login["actor_user_id"]
    assert "private@example.com" not in first.text and "fixture-secret-token" not in second.text
    assert client.get("/api/auth/audit", params={"actor_user_id": "target"}, headers=admin).json() == []


def test_role_change_rolls_back_if_audit_write_fails(service):
    client, engine, _, _ = service
    seed(engine, "admin", UserRole.ADMIN)
    seed(engine, "target")
    admin = credentials(engine, "admin")

    def failure(conn, cursor, statement, parameters, context, executemany):
        if statement.startswith("INSERT INTO audit_logs"):
            raise OperationalError(statement, parameters, RuntimeError("private database detail"))

    event.listen(engine, "before_cursor_execute", failure)
    try:
        response = client.patch("/api/auth/users/target/role", headers=admin, json={"role": "admin"})
        assert response.status_code == 503 and "private database detail" not in response.text
    finally:
        event.remove(engine, "before_cursor_execute", failure)
    with Session(engine) as db:
        assert db.get(User, "target").role == UserRole.VIEWER
        assert db.scalars(select(AuditLog)).all() == []


def test_concurrent_admin_requests_leave_an_active_admin(service):
    client, engine, _, _ = service
    names = ["first", "second"]
    for name in names:
        seed(engine, name, UserRole.ADMIN)
    sessions = [credentials(engine, name) for name in names]
    assert parallel(lambda i: client.patch(f"/api/auth/users/{names[1-i]}/role",
                                            headers=sessions[i], json={"role": "viewer"})) == [200, 403]
    with Session(engine) as db:
        admins = db.scalars(select(User).where(User.role == UserRole.ADMIN, User.is_active.is_(True))).all()
        assert len(admins) == 1
        audit, = db.scalars(select(AuditLog).where(AuditLog.event == "role_changed")).all()
        assert audit.user_id == admins[0].id


@pytest.mark.parametrize("marker", ["family:" + "a" * 32, "limit:login:60:1:ip:fixture:0"])
def test_session_identifiers_cannot_enter_other_expiry_namespaces(service, marker):
    client, engine, _, _ = service
    seed(engine)
    original = credentials(engine, "person")["Authorization"].split()[1]
    claims = security.decode_token(original) | {"jti": marker}
    malformed = jwt.encode(claims, settings.JWT_SECRET, algorithm=settings.JWT_ALGORITHM)
    assert client.get("/api/auth/me", headers=headers(malformed)).status_code == 401
    assert client.get("/api/auth/me", headers=headers(original)).status_code == 200


def test_quota_slots_and_cleanup_preserve_active_marks(service):
    _, engine, _, _ = service
    now = datetime(2026, 1, 1)
    prefix = "limit:login:60:1:ip:fixture:"
    with Session(engine) as db:
        assert auth_controls._available_slot(db, prefix, 5) == 0
        for index in range(5):
            db.add(RevokedToken(jti=prefix + str(index), expires_at=now + timedelta(seconds=1)))
            db.commit()
            assert auth_controls._available_slot(db, prefix, 5) == (index + 1 if index < 4 else None)
        db.add(RevokedToken(jti="family:still-active", expires_at=now + timedelta(days=1)))
        db.commit()
        assert auth_controls.cleanup_expired(db, now=now)["revoked_tokens"] == 0
        assert auth_controls.cleanup_expired(db, now=now + timedelta(seconds=1))["revoked_tokens"] == 5
        db.commit()
        assert db.scalars(select(RevokedToken.jti)).all() == ["family:still-active"]


def test_admin_dom_pagination_rendering_and_duplicate_save():
    root = Path(__file__).resolve().parents[1]
    script = r"""
const {JSDOM} = require('jsdom');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const marker = '<span data-payload="sentinel">Fixture</span>';
const dom = new JSDOM(fs.readFileSync('frontend/dashboard/users.html', 'utf8'), {runScripts: 'outside-only'});
const {window} = dom;
const tick = () => new Promise(resolve => setImmediate(resolve));
const response = (value, headers = {}) => ({
  ok:true, status:200, json:async () => value, headers:{get:name => headers[name]},
});
(async () => {
  const d = window.document;
  if (d.readyState === 'loading') await new Promise(resolve => d.addEventListener('DOMContentLoaded', resolve, {once:true}));
  const calls = [];
  let finish;
  const user = {id:'other', full_name:marker, email:'other@example.com', role:'viewer',
    is_active:true, is_verified:true, auth_provider:'local', created_at:'2026-01-01T01:00:00'};
  window.confirm = () => true;
  window.Auth = {
    fetchMe: async () => ({id:'admin', full_name:marker, role:'admin'}),
    authedFetch: async (path, opts) => {
      calls.push({path, opts});
      if (opts?.method === 'PATCH') return new Promise(resolve => {finish = resolve;});
      if (path.startsWith('/api/auth/users')) return response([user], {'X-Has-More':'true'});
      return response([{detail:marker, event:'role_changed', actor_user_id:'admin', target_user_id:'other'}]);
    },
  };
  const helper = fs.readFileSync('frontend/authentication/auth-shared.js', 'utf8');
  window.eval(helper.slice(helper.indexOf('function escapeAuthHtml'), helper.indexOf('const Auth =')) +
    fs.readFileSync('frontend/dashboard/users.js', 'utf8'));
  d.dispatchEvent(new window.Event('DOMContentLoaded'));
  await tick();
  assert.equal(d.querySelector('[data-payload]'), null);
  assert.ok(d.getElementById('auditBody').textContent.includes(marker));
  d.getElementById('userSearch').value = 'name & email';
  d.getElementById('usersFilters').dispatchEvent(new window.Event('submit', {cancelable:true}));
  await tick();
  assert.match(calls.at(-1).path, /q=name\+%26\+email/);
  d.getElementById('usersNext').click();
  await tick();
  assert.match(calls.at(-1).path, /offset=25/);
  d.querySelector('.role-select').value = 'floor_operator';
  const save = d.querySelector('.save-role-btn');
  save.click(); save.click();
  assert.equal(calls.filter(call => call.opts?.method === 'PATCH').length, 1);
  finish(response({...user,role:'floor_operator'}));
  await tick();
  assert.match(d.getElementById('toastMsg').textContent, /Role updated/);
  dom.window.close();
})().catch(error => {console.error(error); process.exitCode = 1;});
"""
    modules = os.pathsep.join(filter(None, (str(root / "node_modules"), os.environ.get("NODE_PATH"))))
    run = subprocess.run(["node", "-e", script], cwd=root, env=os.environ | {"NODE_PATH": modules},
                         capture_output=True, text=True, timeout=20, check=False)
    assert run.returncode == 0, run.stderr

def test_admin_timestamp_fallback_and_timezone():
    path = Path(__file__).resolve().parents[1] / 'frontend/dashboard/users.js'
    source = path.read_text(encoding='utf-8')
    start = source.index('function formatTs(')
    script = source[start:source.index('\n}', start) + 2] + """
const assert = require('node:assert/strict');
for (const input of [null, 42, {}, '', '  ', 'not-a-date']) assert.equal(formatTs(input), '--');
const utc = formatTs('2026-01-01T04:00:00Z');
assert.notEqual(utc, '--');
assert.equal(formatTs('2026-01-01T04:00:00'), utc);
assert.equal(formatTs('2026-01-01T09:00:00+05:00'), utc);
"""
    subprocess.run(['node', '-e', script], check=True)
