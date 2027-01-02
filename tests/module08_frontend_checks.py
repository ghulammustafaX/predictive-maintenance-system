"""Deterministic jsdom checks of the shipped authentication scripts and markup."""

import base64
import hashlib
import json
import os
import queue
import re
import subprocess
from pathlib import Path
from threading import Thread

import pytest

ROOT = Path(__file__).resolve().parents[1]
HARNESS = r"""
const assert = require('node:assert/strict');
const fs = require('node:fs');
const vm = require('node:vm');
const readline = require('node:readline');
const {JSDOM} = require('jsdom');
const mode = process.argv[1];
const input = readline.createInterface({input: process.stdin, terminal:false});
let requestId = 0;
const pending = new Map();
input.on('line', line => {
    const message = JSON.parse(line);
    const resolve = pending.get(message.id);
    if (resolve) { pending.delete(message.id); resolve(message.result); }
});
function rpc(payload) {
    const id = ++requestId;
    return new Promise(resolve => {
        pending.set(id, resolve);
        process.stdout.write(JSON.stringify({id, ...payload}) + '\n');
    });
}
const root = 'frontend/authentication/';
const file = name => fs.readFileSync(root + name, 'utf8');
const marker = '<span data-probe="sentinel">Display name</span>';
const PASSWORD = 'Original-Test1!';
const NEXT = 'Replacement-Test2!';
const pair = {access_token:'fixture-access', refresh_token:'fixture-refresh'};
const response = (value, status = 200, headers = {}) => ({
    ok:status >= 200 && status < 300, status, headers:{get:name => headers[name] ?? null},
    json:async () => value,
});
const tick = () => new Promise(resolve => setImmediate(resolve));
const pause = ms => new Promise(resolve => setTimeout(resolve, ms));
async function until(predicate) {
    const waiting = new Error('Expected page state did not appear.');
    for (let i=0; i<600; i++) {
        if (predicate()) return;
        await pause(5);
    }
    throw waiting;
}
function wireReply(result) {
    return response(result.body, result.status, result.headers);
}
const serverFetch = async (url, opts) => wireReply(await rpc({
    method: opts.method || 'GET', path: new URL(url, 'https://pms.invalid').pathname +
        new URL(url, 'https://pms.invalid').search, headers: opts.headers || {}, body: opts.body || null,
}));
const saved = () => new Map();
const roles = ['admin','maintenance_engineer','floor_operator','viewer'];
async function mount(page, options = {}) {
    const folder = options.dashboard ? 'frontend/dashboard/' : root;
    const dom = new JSDOM(fs.readFileSync(folder + page + '.html','utf8'), {
        url:'https://pms.invalid/' + (options.dashboard ? 'dashboard/' : 'authentication/') +
            page + '.html' + (options.query || ''), runScripts:'outside-only',
    });
    const {window} = dom;
    const doc = window.document;
    if (doc.readyState === 'loading') {
        await new Promise(resolve => doc.addEventListener('DOMContentLoaded', resolve, {once:true}));
    }
    const store = options.store || saved();
    Object.defineProperty(window, 'localStorage', {value:{
        getItem:k=>store.get(k) ?? null, setItem:(k,v)=>store.set(k,v), removeItem:k=>store.delete(k),
    }});
    window.matchMedia = () => ({matches:false});
    window.confirm = () => true;
    window.fetch = options.fetch || serverFetch;
    if (options.shortTimeout) {
        const original = window.setTimeout.bind(window);
        window.setTimeout = (fn, delay) => original(fn, Math.min(delay, 20));
    }
    if (options.locks) Object.defineProperty(window.navigator, 'locks', {value:options.locks});
    const google = {calls:0};
    window.google = {accounts:{id:{
        initialize:config => {google.credential = config.callback;},
        renderButton:el => {google.calls++; el.append(doc.createElement('button'));},
    }}};
    const run = script => vm.runInContext(script, dom.getInternalVMContext());
    const auth = run(file('auth-shared.js') + '\nAuth;');
    const navigations = [];
    auth.navigate = path => navigations.push(path);
    if (options.tokens) auth.saveTokens(options.tokens.access_token, options.tokens.refresh_token);
    if (options.script === 'users') {
        run(fs.readFileSync('frontend/dashboard/users.js','utf8'));
        doc.dispatchEvent(new window.Event('DOMContentLoaded'));
    } else if (options.script === 'sidebar') {
        run(fs.readFileSync('frontend/dashboard/dashboard.js','utf8').split('const POLL_MS')[0]);
    } else if (!options.dashboard) {
        run(file('auth-forms.js'));
    }
    await tick();
    const id = name => doc.getElementById(name);
    function form(name, fields = {}) {
        for (const [field,value] of Object.entries(fields)) id(field).value = value;
        id(name).dispatchEvent(new window.Event('submit',{bubbles:true,cancelable:true}));
    }
    return {dom, window, doc, id, auth, navigations, form, google, store,
        text:name=>id(name).textContent, close:()=>dom.window.close()};
}

async function forms() {
    const obsolete = new Map([['pms_access_token','old'], ['pms_refresh_token','stale']]);
    const legacy = await mount('forgot-password', {store:obsolete});
    assert.equal(legacy.auth.isLoggedIn(), false);
    assert.equal(legacy.auth.getRefreshToken(), null);
    assert.equal(obsolete.has('pms_access_token'), false);
    assert.equal(obsolete.has('pms_refresh_token'), false);
    legacy.close();

    let current = response({}, 401);
    const paths = [];
    const p = await mount('login', {fetch: async (url, opts) => {
        paths.push({url, opts});
        if (url.endsWith('/config')) return response({google_client_id:null});
        if (url.endsWith('/resend-verification')) return response({message:'ignored'});
        return typeof current === 'function' ? current() : current;
    }});
    const enter = () => p.form('loginForm',{email:'person@example.com',password:PASSWORD});
    const samples = [
        [response({detail:marker},401), /Incorrect/],
        [response({detail:marker},403), /cannot sign in/],
        [response({detail:marker},429,{'Retry-After':'52'}), /52 seconds/],
        [response({detail:marker},502), /temporarily unavailable/],
        [response({},200), /invalid session/],
        [() => {throw new Error(marker);}, /could not reach/i],
        [{ok:true,status:200,json:async()=>{throw new Error(marker);}}, /invalid response/],
    ];
    for (const [reply, regex] of samples) {
        current = reply;
        enter();
        await until(()=>regex.test(p.text('errorBanner')));
        assert.ok(!p.text('errorBanner').includes(marker));
        assert.equal(p.auth.getAccessToken(), null);
    }
    current = response({detail:'Please verify your email address before logging in. Check your inbox for the verification link.'},403);
    enter();
    await until(()=>!p.id('resendVerification').hidden);
    p.id('email').value = 'wrong@example.com';
    p.form('resendVerification');
    await until(()=>p.text('successBanner').includes('verification link'));
    assert.equal(JSON.parse(paths.at(-1).opts.body).email,'person@example.com');
    current = response(pair);
    enter();
    enter();
    await until(()=>p.navigations.length === 1);
    assert.equal(paths.filter(x=>x.url.endsWith('/login')).length, samples.length + 2);
    assert.equal(p.auth.getAccessToken(),pair.access_token);
    assert.equal(p.doc.querySelector('script[src*="accounts.google.com"]'),null);
    p.close();

    const stopped = await mount('forgot-password',{shortTimeout:true, fetch: () => new Promise(()=>{})});
    stopped.form('forgotForm',{email:'person@example.com'});
    await until(()=>stopped.text('errorBanner').includes('timed out'));
    assert.equal(stopped.text('successBanner'),'');
    assert.equal(stopped.id('submitButton').disabled,false);
    stopped.close();
}

async function session() {
    const store = saved();
    let queue = Promise.resolve();
    const locks = {request:(name,work)=>{
        const next = queue.then(work);
        queue = next.catch(()=>{});
        return next;
    }};
    let rotations = 0;
    const fetch = async (url, opts) => {
        assert.equal(opts.cache, 'no-store');
        if (url.endsWith('/refresh')) {
            rotations++;
            await tick();
            return response({access_token:'rotated',refresh_token:'rotated-refresh'});
        }
        return opts.headers.Authorization === 'Bearer rotated' ? response({count:1}) : response({},401);
    };
    const first = await mount('index',{dashboard:true,store,locks,fetch,tokens:pair});
    const second = await mount('index',{dashboard:true,store,locks,fetch});
    const results = await Promise.all([
        first.auth.authedFetch('/api/resource'), first.auth.authedFetch('/api/resource'),
        second.auth.authedFetch('/api/resource'),
    ]);
    assert.ok(results.every(result=>result.ok));
    assert.equal(rotations, 1);
    assert.equal(second.auth.getAccessToken(),'rotated');

    let finish;
    first.window.fetch = () => new Promise(resolve => {finish = resolve;});
    const stale = first.auth.authedFetch('/api/action',{method:'POST'});
    second.auth.saveTokens('different-user','different-refresh');
    finish(response({},401));
    await assert.rejects(stale,/session changed/);
    assert.equal(second.auth.getAccessToken(),'different-user');

    let singleTabRotations = 0;
    const fallback = await mount('index',{dashboard:true,tokens:pair,fetch:async () => {
        singleTabRotations++;
        await tick();
        return response({access_token:'fallback-access',refresh_token:'fallback-refresh'});
    }});
    await Promise.all([fallback.auth.tryRefresh(pair.access_token),fallback.auth.tryRefresh(pair.access_token)]);
    assert.equal(singleTabRotations,1);
    assert.equal(fallback.auth.getAccessToken(),'fallback-access');
    fallback.close();
    first.close();
    second.close();
}

async function expiry() {
    const store = saved();
    const token = (exp, session_exp=exp) =>
        'fixture.' + Buffer.from(JSON.stringify({exp,session_exp})).toString('base64url') + '.fixture';
    let calls = 0;
    const tab = await mount('index',{dashboard:true,store,fetch:async()=>{calls++;return response({});}});
    let now = 1000000;
    tab.window.Date.now = () => now;
    let fire, delay;
    tab.window.setTimeout = (fn,ms) => { fire=fn; delay=ms; return 1; };
    tab.auth.saveTokens(token(999),token(1100,1050));
    assert.equal(delay,50000);
    assert.equal(tab.auth.getRefreshToken(),token(1100,1050));
    const oldTimer = fire;
    now = 1050000;
    tab.auth.saveTokens(token(1090),token(1200));
    oldTimer();
    assert.equal(tab.auth.getRefreshToken(),token(1200));
    now = 1200000;
    fire();
    assert.equal(store.has('pms_session'),false);
    await assert.rejects(tab.auth.authedFetch('/api/resource'), /Session expired/);
    assert.equal(calls,0);
    store.set('pms_session','{bad JSON');
    tab.window.dispatchEvent(new tab.window.Event('pageshow'));
    assert.equal(store.has('pms_session'),false);
    store.set('pms_session',JSON.stringify({generation:'old',accessToken:token(1),refreshToken:token(2)}));
    const reloaded = await mount('index',{dashboard:true,store});
    assert.equal(store.has('pms_session'),false);
    reloaded.close();
    tab.close();
}

async function sidebar() {
    let role = 'admin';
    const sidebar = await mount('index',{dashboard:true,script:'sidebar',tokens:pair,fetch:async ()=>
        response({id:'fixture',full_name:marker,email:marker,role})});
    await until(()=>sidebar.id('profileTrigger'));
    assert.equal(sidebar.doc.querySelector('[data-probe]'),null);
    assert.ok(sidebar.text('pms-account-strip').includes(marker));
    assert.notEqual(sidebar.id('navUsers').style.display,'none');
    const trigger = sidebar.id('profileTrigger');
    assert.equal(trigger.tagName,'BUTTON');
    trigger.click();
    assert.equal(trigger.getAttribute('aria-expanded'),'true');
    trigger.dispatchEvent(new sidebar.window.KeyboardEvent('keydown',{key:'Escape',bubbles:true}));
    assert.equal(trigger.getAttribute('aria-expanded'),'false');
    for (const next of roles.slice(1)) {
        role = next;
        sidebar.window.dispatchEvent(new sidebar.window.Event('focus'));
        await until(()=>sidebar.text('pms-account-strip').includes(next.replaceAll('_',' ')));
        assert.equal(sidebar.id('navUsers').style.display,'none');
    }
    sidebar.close();
}

async function googleErrors() {
    const p = await mount('login',{fetch:async url => url.endsWith('/config')
        ? response({google_client_id:'test-client'}) : response({detail:marker},409)});
    assert.equal(p.google.calls,1);
    await p.google.credential({});
    assert.match(p.text('googleStatus'),/cancelled/);
    await p.google.credential({credential:'fixture-google'});
    assert.match(p.text('googleStatus'),/existing method/);
    assert.ok(!p.text('googleStatus').includes(marker));
    assert.equal(p.auth.getAccessToken(),null);
    p.close();
}
""";


def run_dom(mode, extra="", handler=None):
    script = HARNESS + extra + """
Promise.resolve(({forms, session, expiry, sidebar, googleErrors, ...globalThis.acceptance})[mode]())
    .catch(error => { console.error(error.stack); process.exitCode = 1; })
    .finally(() => { input.close(); process.stdin.destroy(); });
"""
    modules = os.pathsep.join(filter(None, (str(ROOT / "node_modules"), os.environ.get("NODE_PATH"))))
    with subprocess.Popen(
        ["node", "-e", script, mode], cwd=ROOT, env=os.environ | {"NODE_PATH": modules},
        stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
        text=True, encoding="utf-8",
    ) as process:
        messages = queue.Queue()

        def consume():
            for line in process.stdout:
                messages.put(line)
            messages.put(None)

        Thread(target=consume, daemon=True).start()
        try:
            while (line := messages.get(timeout=20)) is not None:
                if handler is None:
                    pytest.fail("Unexpected request from frontend fixture.")
                request = json.loads(line)
                result = handler(request)
                process.stdin.write(json.dumps({"id": request["id"], "result": result}) + "\n")
                process.stdin.flush()
            assert process.wait(timeout=5) == 0, process.stderr.read()
        finally:
            if process.poll() is None:
                process.kill()


@pytest.mark.parametrize("mode", ["forms", "session", "expiry", "sidebar", "googleErrors"])
def test_offline_authentication_dom(mode):
    run_dom(mode)

def test_session_pages_restrict_scripts_and_preserve_bootstrap():
    pages = list((ROOT / "frontend").glob("*/*.html"))
    assert pages
    for page in pages:
        markup = page.read_text(encoding="utf-8")
        if "auth-shared.js" not in markup:
            continue
        policy = re.search(r'<meta http-equiv="Content-Security-Policy" content="([^"]+)">', markup)
        assert policy and policy.start() < markup.index("<script"), page
        allowed = {"'self'"}
        if page.name in {"login.html", "profile.html", "register.html"}:
            allowed.add("https://accounts.google.com/gsi/client")
        if page.parent.name == "dashboard" and page.name == "index.html":
            allowed.add("https://cdn.jsdelivr.net/npm/chart.js@4.4.4/dist/chart.umd.min.js")
        for body in re.findall(r"<script>(.*?)</script>", markup, re.S):
            digest = hashlib.sha256(body.encode()).digest()
            allowed.add("'sha256-" + base64.b64encode(digest).decode() + "'")
        directives = dict(part.strip().split(" ", 1) for part in policy[1].split(";"))
        assert set(directives["script-src"].split()) == allowed, page
        assert directives["base-uri"] == directives["object-src"] == "'none'"
        assert directives["form-action"] == "'self'"
        if page.name in {"reset-password.html", "verify-email.html"}:
            assert '<meta name="referrer" content="no-referrer">' in markup


def test_classic_readings_and_timestamps():
    subprocess.run(["node", "-e", r"""
const assert = require('node:assert/strict');
const src = require('fs').readFileSync('frontend/dashboard/dashboard.js', 'utf8');
const nf = new Intl.NumberFormat('en-US'), df = new Intl.DateTimeFormat('en-US');
eval(src.slice(src.indexOf('function readingNumber'), src.indexOf('// Render dynamic elements')));
for (const value of [null, undefined, '', '   ', false, Infinity, 'NaN']) {
    assert.equal(valueOrDash(value), '--');
    assert.equal(sensorPercent(value), 0);
    assert.equal(safeInt(value), null);
}
assert.equal(valueOrDash(0), '0');
assert.equal(safeInt('0'), 0);
assert.ok(sensorPercent(0) > 0);
for (const value of [true, {}, [], 'invalid', null]) assert.equal(formatTimestamp(value), '--');
assert.equal(sourceTimeMillis('1970-01-01T00:00:00Z'), 0);
const state = {selectedEngine:'FD001-12',fleet:[],selectedRunId:null};
const elements = new Proxy({}, {get: (obj,key) => obj[key] ??= {style:{}}});
const renderRunOptions=()=>{}, renderTable=()=>{}, updateIngestionChart=()=>{}, renderEmptySensors=()=>{};
let status;
const setOnlineState=(kind,message)=>{status={kind,message};};
eval(src.slice(src.indexOf('function renderTelemetry('),src.indexOf('function showError(')));
renderTelemetry({points:[{timestamp:'bad', cycle:42}]}, {status:'healthy'});
assert.equal(status.kind,'stale');
assert.match(status.message,/No usable timestamp/);
assert.equal(elements.latestCycle.textContent,'--');
assert.equal(elements.lastUpdate.textContent,'--');
"""], cwd=ROOT, check=True)


def test_classic_run_switch_discards_old_responses():
    subprocess.run(["node", "-e", r"""
const assert = require('node:assert/strict');
const src = require('fs').readFileSync('frontend/dashboard/dashboard.js', 'utf8');
const code = src.slice(src.indexOf('async function loadDashboard()'), src.indexOf('const refreshButton ='));
async function verify(stage) {
    const state = {hasRenderedData:true, selectedEngine:'FD001-1', selectedRunId:'a', selectionVersion:0};
    let change, cleared=0, errors=0, commits=0, telemetry=0, requests=0;
    const elements={engineSelect:{addEventListener(){}},runSelect:{value:'b',addEventListener(_,cb){change=cb;}}};
    const API_BASE='', trackedSensors=[], fetch=async()=>({ok:true}), setSystemHealth=()=>{};
    const clearRul=()=>cleared++, renderFleet=()=>{}, renderTelemetry=()=>telemetry++;
    const showError=()=>errors++, showRulError=showError, setFleetSelectionStatus=()=>{};
    const renderRul=()=>commits++;
    const Auth={authedFetch:async path=>{
        if (path.includes('fleet')) {
            if (++requests===2) return new Promise(()=>{});
            return {ok:true,json:async()=>({fleet:[]})};
        }
        if (path.includes('telemetry')) return {ok:true,json:async()=>{
            if (stage==='telemetry') change();
            return {};
        }};
        if (stage==='failure') { change(); throw Error('old request'); }
        return {ok:true,json:async()=>{change(); if(stage==='decode') throw Error('old JSON'); return {};}};
    }};
    // Use inert timers so the queued refresh can stay pending.
    const setTimeout=()=>0, clearTimeout=()=>{};
    await eval(code+'\nloadDashboard()');
    assert.equal(state.selectedRunId,'b');
    assert.equal(cleared,1);
    assert.equal(requests,2);
    assert.equal(telemetry,stage==='telemetry'?0:1);
    assert.equal(errors+commits,0);
}
(async()=>{for (const stage of ['telemetry','success','failure','decode']) await verify(stage);})()
    .catch(e=>{console.error(e);process.exitCode=1;});
"""], cwd=ROOT, check=True)
