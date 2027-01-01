"""Run the shipped Alert Center in jsdom without external requests."""
import json
import os
from pathlib import Path
import subprocess

import pytest

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = r"""
const fs = require('node:fs');
const {JSDOM} = require('jsdom');
const assert = require('node:assert/strict');
const input = JSON.parse(fs.readFileSync(0, 'utf8'));
const mode = input.mode;
const read = file => fs.readFileSync('frontend/dashboard/' + file, 'utf8');
const tick = () => new Promise(resolve => setImmediate(resolve));
const response = (data, status = 200) => ({status, ok: status < 300, json: async () => data});
const marker = '<img src=x onerror=bad()>';
const alert = {id:'a / 1', dataset_id:'FD001', unit_id:'3', run_id:'line-a', cycle:42,
  alert_type:'rul_low', severity:'warning', status:'open', message:marker, created_at:'2026-01-01T12:00:00'};
const other = {...alert, id:'b', alert_type:'anomaly', severity:'critical', source_event_id:'a & /?x=1'};
const items = [alert, other];
const posts = [], lists = [], requests = [];
let finish;
async function fetch(path, options) {
  requests.push(path);
  const url = new URL(path, 'https://example.test');
  if (path === '/api/auth/me') return response({role:input.role || 'admin', full_name:'Tester'});
  if (url.pathname === '/api/alerts') {
    if (url.searchParams.get('limit') === '1') return response({total:2});
    lists.push(url.searchParams);
    if (mode === 'loading' || (mode === 'stale' && lists.length === 1))
      return new Promise(resolve => {finish = resolve;});
    if (mode === 'empty') return response({alerts:[], total:0});
    if (mode === 'invalid') return response({alerts:[{}], total:1});
    if (mode === 'error') return response({}, 500);
    if (mode === 'expired') return response({}, 401);
    if (mode === 'timeout') return new Promise(() => {});
    if (input.page) return response(input.page);
    if (mode === 'pages') return response({alerts:[url.searchParams.get('offset') === '0' ? alert : other], total:26});
    return response({alerts:[...items, alert], total:2});
  }
  if (options.method === 'POST') {
    posts.push(path);
    if (mode === 'denied') return response({},403);
    if (mode === 'conflict') return response({},409);
    if (mode === 'double') return new Promise(resolve => {finish = resolve;});
    alert.status = path.endsWith('/resolve') ? 'resolved' : 'acknowledged';
    return response(alert);
  }
  if (url.pathname.endsWith('/audit')) {
    if (mode === 'more') return response({alert_id:alert.id, audit:url.searchParams.get('offset') === '0' ?
      Array(25).fill({action:'created'}) : [{action:'email_result',detail:'accepted=1 failed=0 unknown=0'}]});
    if (mode === 'broken') return response({alert_id:'wrong', audit:[]});
    return response(input.audit || {alert_id:url.pathname.includes('a%20') ? alert.id : other.id,
      audit:[{action:'acknowledged',user_id:'actor',detail:marker,timestamp:alert.created_at}]});
  }
  if (mode === 'detailRace' && path.endsWith('1')) return new Promise(resolve => {finish = resolve;});
  return response(input.detail || (path.endsWith('1') ? alert : other));
}

(async () => {
 const dom = new JSDOM(read('alerts.html'), {url:'https://example.test/dashboard/alerts.html',runScripts:'outside-only'});
 const w = dom.window, d = w.document, id = key => d.getElementById(key);
 await tick();
 w.Auth = {authedFetch:fetch};
 w.confirm = () => true;
 if (mode === 'timeout') w.setTimeout = callback => setTimeout(callback, 0);
 for (const script of ['module07-dashboard.js','alerts.js']) w.eval(read(script));
 d.dispatchEvent(new w.Event('DOMContentLoaded'));
 await tick();
 const table = id('alertsBody');
 const button = (text, index=0) => [...table.querySelectorAll('button')].filter(b=>b.textContent===text)[index];
 switch (mode) {
 case 'render':
   assert.equal(table.rows.length,2);
   for (const text of ['WARNING','CRITICAL','Low RUL','Anomaly','a / 1','line-a','42',marker]) assert.ok(table.textContent.includes(text));
   const link = new URL(table.querySelector('a').href);
   assert.equal(link.pathname,'/dashboard/anomalies.html');
   assert.equal(link.searchParams.get('event_id'), other.source_event_id);
   id('refreshAlertsBtn').click(); await tick(); assert.equal(table.rows.length,2);
   break;
 case 'filters':
   const fields = {dataset_id:'FD001',unit_id:'3',run_id:'line-a',alert_type:'rul_low',status:'open',severity:'warning'};
   for (const [key,value] of Object.entries(fields)) id('alertFilters').elements.namedItem(key).value=value;
   id('alertFilters').requestSubmit(); await tick();
   for (const [key,value] of Object.entries(fields)) assert.equal(lists.at(-1).get(key),value);
   id('resetFilters').click(); await tick(); assert.equal(lists.at(-1).size,2); break;
 case 'pages':
   id('nextPageBtn').click(); await tick(); assert.equal(lists.at(-1).get('offset'),'25');
   assert.ok(id('nextPageBtn').disabled); assert.equal(table.rows.length,1);
   id('prevPageBtn').click(); await tick(); assert.equal(lists.at(-1).get('offset'),'0'); break;
 case 'role':
   assert.equal(!!button('Acknowledge'),['admin','maintenance_engineer'].includes(input.role));
   assert.equal(!!button('Resolve'),input.role==='admin'); assert.ok(button('Details')); break;
 case 'actions':
   button('Acknowledge').click(); await tick(); assert.match(table.textContent,/ACKNOWLEDGED/);
   assert.equal(posts[0],'/api/alerts/a%20%2F%201/acknowledge');
   button('Resolve').click(); await tick(); assert.match(table.textContent,/RESOLVED/); break;
 case 'double':
   button('Acknowledge').click(); button('Acknowledge').click(); button('Resolve').click();
   assert.equal(posts.length,1); finish(response({...alert,status:'acknowledged'})); await tick(); break;
 case 'denied': case 'conflict':
   button('Acknowledge').click(); await tick();
   assert.match(id('alertsMessage').textContent, mode==='denied' ? /permission/ : /changed/); break;
 case 'loading':
   assert.match(table.textContent,/Loading/); id('refreshAlertsBtn').click(); assert.equal(lists.length,1); break;
 case 'empty': assert.match(table.textContent,/No alerts/); break;
 case 'invalid': case 'error': case 'expired': case 'timeout':
   await new Promise(resolve=>setTimeout(resolve,15));
   assert.match(id('alertsError').textContent, {invalid:/invalid/,error:/backend/,expired:/expired/,timeout:/timed out/}[mode]); break;
 case 'stale':
   id('severityFilter').value='critical'; id('severityFilter').dispatchEvent(new w.Event('change'));
   await tick(); finish(response({alerts:[],total:0})); await tick(); assert.equal(table.rows.length,2); break;
 case 'detailRace':
   button('Details').click(); button('Details',1).click(); await tick(); finish(response(alert)); await tick();
   assert.ok(id('detailFacts').textContent.includes(other.source_event_id)); break;
 case 'details':
   button('Details').click(); await tick(); assert.ok(requests.includes('/api/alerts/a%20%2F%201'));
   assert.ok(id('auditHistory').textContent.includes(marker)); assert.match(id('auditHistory').textContent,/actor/);
   id('closeDetails').click(); assert.ok(id('alertDetails').hidden); break;
 case 'mail':
   button('Details').click(); await tick();
   for(const label of input.labels) assert.ok(id('mailStatus').textContent.includes(label),id('mailStatus').textContent);
   assert.ok(!id('alertDetails').textContent.includes('private@example.test'));
   if(input.lifecycle) assert.match(id('auditHistory').textContent,/Acknowledged.*Resolved/);
   break;
 case 'more':
   button('Details').click(); await tick(); assert.match(id('mailStatus').textContent,/incomplete/);
   id('moreAudit').click(); await tick(); assert.match(id('mailStatus').textContent,/SMTP accepted/); break;
 case 'broken':
   button('Details').click(); await tick(); assert.match(id('mailStatus').textContent,/unavailable/); break;
 default: assert.fail('Unknown mode');
 }
 assert.equal(d.querySelector('#alertsBody img,#alertDetails img'),null);
 dom.window.close();
})().catch(error=>{console.error(error); process.exitCode=1;});
"""


def run_ui(mode, **kwargs):
    paths = [str(ROOT / "tests/module08-dom/node_modules"), str(ROOT / "node_modules"),
             os.environ.get("NODE_PATH", "")]
    result = subprocess.run(["node", "-e", SCRIPT], cwd=ROOT,
                            env=os.environ | {"NODE_PATH": os.pathsep.join(filter(None, paths))},
                            input=json.dumps(dict(mode=mode, **kwargs)), capture_output=True,
                            text=True, encoding="utf8", timeout=30)
    assert result.returncode == 0, result.stderr


@pytest.mark.parametrize("mode", ["render", "filters", "pages", "actions", "double", "denied",
                                  "conflict", "loading", "empty", "invalid", "error", "expired",
                                  "timeout", "stale", "detailRace", "details"])
def test_alert_center(mode):
    run_ui(mode)


@pytest.mark.parametrize("role", ["admin", "maintenance_engineer", "floor_operator", "viewer"])
def test_controls(role):
    run_ui("role", role=role)
