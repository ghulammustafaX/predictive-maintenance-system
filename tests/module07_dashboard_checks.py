"""Offline browser-DOM checks for the existing Module 07 dashboard pages."""

import os
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
HARNESS = r"""
const { JSDOM } = require('jsdom');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const page = process.argv[2];
const file = name => fs.readFileSync('frontend/dashboard/' + name, 'utf8');
const marker = '<span data-probe="literal">sensor & run</span>';
const event = {
    event_id: 'sample & record', dataset_id: 'FD001', unit_id: '1', run_id: marker,
    severity: 'low', sensor: marker, detection_method: 'zscore', status: 'open',
    cycle: 1, timestamp: '2026-01-02T00:00:00Z', score: 2.1, observed_value: 600,
};
const alert = {
    id: 'alert / one', alert_type: 'anomaly', source_event_id: event.event_id,
    dataset_id: 'FD001', unit_id: '1', run_id: marker, cycle: 1, severity: 'high',
    message: marker, status: 'open', created_at: '2026-01-02T00:00:00',
};
const response = (value, status = 200) => ({status, ok: status < 300, json: async () => value});
const tick = () => new Promise(resolve => setImmediate(resolve));

async function mount(fileName, fetch, search = '') {
    const dom = new JSDOM(file(fileName + '.html'), {
        url: 'https://dashboard.invalid/' + fileName + '.html' + search, runScripts: 'outside-only',
    });
    const {window} = dom;
    const {document} = window;
    if (document.readyState === 'loading') {
        await new Promise(resolve => document.addEventListener('DOMContentLoaded', resolve, {once: true}));
    }
    window.Auth = {authedFetch: fetch};
    window.confirm = () => true;
    window.eval(file('module07-dashboard.js'));
    if (page !== 'errors') {
        window.eval(file(fileName + '.js'));
        document.dispatchEvent(new window.Event('DOMContentLoaded'));
    }
    await tick();
    return {window, dom, document, id: value => document.getElementById(value)};
}

async function anomalyPage() {
    const requests = [];
    const pending = [];
    const fetch = async (path, options) => {
        const url = new URL(path, 'https://dashboard.invalid');
        requests.push({url, options});
        if (url.pathname === '/api/auth/me') return response({role: 'maintenance_engineer', full_name: marker});
        if (url.pathname === '/api/anomalies/detect') return response({
            new_events: 1, suppressed_events: 1, alerts_created: 0, suppressed: [
                {severity: 'low', sensor: marker, detection_method: 'zscore', cycle: 5, reason: 'debounce'},
            ],
        });
        if (url.pathname.startsWith('/api/alerts/from-anomaly/')) return response({triggered: true});
        if (url.pathname.startsWith('/api/anomalies/')) return response(event);
        return new Promise(resolve => pending.push(resolve));
    };
    const {window, document, dom, id} = await mount('anomalies', fetch, '?event_id=sample+%26+record');
    const fill = (value = [event, event], total = 26) => pending.shift()(response({
        total, severity_counts: {low: total, critical: 0, high: 0, medium: 0}, anomalies: value,
    }));
    assert.match(id('anomalyBody').textContent, /Loading/);
    assert.match(id('anomDetail').textContent, /sample & record/);
    fill();
    await tick();
    assert.equal(id('anomalyBody').rows.length, 1);
    assert.equal(id('anomLow').textContent, '26');
    assert.equal(id('anomTotal').textContent, '26');
    assert.equal(id('anomalyBody').querySelector('[data-probe]'), null);
    assert.equal(id('pms-account-strip').querySelector('[data-probe]'), null);
    assert.ok(id('anomalyBody').textContent.includes(marker));
    const promote = [...id('anomalyBody').querySelectorAll('button')].find(item => item.textContent === 'Create alert');
    promote.click();
    promote.click();
    await tick();
    assert.equal(requests.filter(item => item.url.pathname.includes('from-anomaly')).length, 1);
    assert.match(id('anomStatusMessage').textContent, /Alert created/);
    id('anomNext').click();
    assert.equal(requests.at(-1).url.searchParams.get('offset'), '25');
    fill([{...event, event_id: 'second page'}]);
    await tick();
    assert.equal(id('anomalyBody').rows.length, 1);
    assert.match(id('anomPageInfo').textContent, /Page 2/);
    id('anomDataset').value = 'FD004';
    id('anomUnit').value = '2';
    id('anomRun').value = 'run & test';
    id('anomMethod').value = 'zscore';
    id('anomSeverity').value = 'high';
    id('anomStatus').value = 'open';
    id('anomStatus').dispatchEvent(new window.Event('change'));
    let params = requests.at(-1).url.searchParams;
    assert.deepEqual(Object.fromEntries(params), {
        dataset_id: 'FD004', unit_id: '2', run_id: 'run & test', detection_method: 'zscore',
        severity: 'high', status: 'open', limit: '25', offset: '0',
    });
    id('anomReset').click();
    assert.equal(requests.at(-1).url.searchParams.has('run_id'), false);
    const stale = pending.shift();
    fill([], 0);
    await tick();
    stale(response({total: 99, anomalies: [event], severity_counts: {low: 99, high: 0, critical: 0, medium: 0}}));
    await tick();
    assert.match(id('anomalyBody').textContent, /No anomalies/);
    id('anomRun').value = 'run & test';
    id('runDetectionBtn').click();
    await tick();
    fill([], 0);
    await tick();
    assert.match(id('anomStatusMessage').textContent, /1 suppressed/);
    assert.match(id('anomSuppression').textContent, /debounce/);
    assert.equal(document.querySelector('[data-probe]'), null);
    dom.window.close();
}

async function alertPage() {
    let current = {...alert};
    const posts = [];
    const fetch = async (path, options) => {
        if (path === '/api/auth/me') return response({role: 'admin', full_name: marker});
        if (options.method === 'POST') {
            posts.push(path);
            current = {...current, status: path.endsWith('/resolve') ? 'resolved' : 'acknowledged'};
            return response(current);
        }
        return response({alerts: [current, current], total: 1});
    };
    const {dom, document, id} = await mount('alerts', fetch);
    assert.equal(id('alertsBody').rows.length, 1);
    assert.ok(id('alertsBody').textContent.includes(marker));
    assert.equal(document.querySelector('[data-probe]'), null);
    const source = id('alertsBody').querySelector('a');
    assert.equal(new URL(source.href).searchParams.get('event_id'), event.event_id);
    const buttons = () => [...id('alertsBody').querySelectorAll('button')];
    buttons().find(btn => btn.textContent === 'Acknowledge').click();
    await tick();
    assert.match(id('alertsMessage').textContent, /acknowledged/);
    assert.match(id('alertsBody').textContent, /ACKNOWLEDGED/);
    buttons().find(btn => btn.textContent === 'Resolve').click();
    await tick();
    assert.match(id('alertsBody').textContent, /RESOLVED/);
    assert.equal(posts.length, 2);
    dom.window.close();
}

async function errors() {
    const {window, dom} = await mount('anomalies', null);
    const ui = window.Module07Dashboard;
    for (const [fetch, message] of [
        [async () => response({}, 401), /session expired/],
        [async () => { throw new Error('Session expired'); }, /session expired/],
        [async () => response({}, 403), /permission/],
        [async () => { throw new Error('sensitive transport detail'); }, /backend is unavailable/],
        [async () => ({ok: true, json: async () => { throw new Error('bad JSON'); }}), /invalid response/],
        [async () => response(null), /invalid response/],
        [async () => new Promise(() => {}), /timed out/],
    ]) {
        window.Auth.authedFetch = fetch;
        await assert.rejects(ui.request('/api/anomalies', {}, 50), message);
    }
    assert.throws(() => ui.page({anomalies: []}, 'anomalies', 'event_id'), /invalid response/);
    dom.window.close();
}
({anomalies: anomalyPage, alerts: alertPage, errors})[page]().catch(error => {
    console.error(error);
    process.exitCode = 1;
});
"""


@pytest.mark.parametrize("page", ["anomalies", "alerts", "errors"])
def test_dashboard_dom(page, tmp_path):
    script = tmp_path / "dashboard.cjs"
    script.write_text(HARNESS, encoding="utf-8")
    modules = ROOT / "node_modules"
    env = os.environ | {"NODE_PATH": os.pathsep.join(
        str(path) for path in (modules, os.environ.get("NODE_PATH")) if path
    )}
    result = subprocess.run(
        ["node", str(script), page], cwd=ROOT, env=env, capture_output=True,
        text=True, encoding="utf-8", timeout=30, check=False,
    )
    assert result.returncode == 0, result.stdout + result.stderr