"""Offline API plus jsdom checks for the maintenance UI."""
from datetime import datetime, timezone
import subprocess
from pathlib import Path

import pytest
from module10_work_order_checks import PATH, auth, create, service

SCRIPT = r"""
const assert = require('node:assert/strict');
const read = name => require('fs').readFileSync('frontend/dashboard/'+name,'utf8');
const {JSDOM} = require('jsdom');
const [mode, page] = process.argv.slice(1);
const calendar = page === 'maintenance-calendar';
const dom = new JSDOM(read(page+'.html'),{runScripts:'outside-only'});
const w = dom.window, d = w.document, $ = id=>d.getElementById(id);
const tick = () => new Promise(resolve=>setImmediate(resolve));
const marker = '<img src=x onerror=bad()>';
const role = ['start','complete','other'].includes(mode)?'maintenance_engineer':
    ['viewer','floor_operator'].includes(mode)?mode:'admin';
const status = mode==='complete'?'in_progress':['approve','reject','self','done'].includes(mode)?'completed':'assigned';
const item = {id:'01234567-1234-1234-1234-123456789abc',dataset_id:'FD001',unit_id:'1',run_id:'test',
    version:3,title:marker, description:'test',status,priority:'critical',assigned_engineer_id:'eng',
    planned_date:new Date().toISOString().slice(0,10),completed_by:mode==='self'?'admin':'eng',completion:{findings:marker}};
const summary = {total:1,planned:0,assigned:1,in_progress:0,completed:0,verified:0,cancelled:0,
                 critical:1,high:0,medium:0,low:0};
const response = (data,status=200)=>({ok:status===200,status,json:async()=>data});
const lists=[], writes=[];
let finish;
w.confirm = ()=>mode!=='decline';
if(mode==='timeout') w.setTimeout = f=>setTimeout(f,1);
w.Auth = {authedFetch:async(path,options)=>{
    if(path==='/api/auth/me') return response({role,full_name:'User',id:role==='maintenance_engineer' && mode!=='other'?'eng':role});
    if(path.includes('/workload?')) return response({total:1,engineers:[{...summary,upcoming:1,assigned_engineer_id:'eng'}]});
    if(path.includes('/history?')) return response({total:1,history:[{order_id:item.id,occurred_at:'2026-01-01T00:00:00',actor_id:'actor123',action:'assigned',details:{to:marker}}]});
    if(options.method==='PATCH') {
        writes.push(JSON.parse(options.body));
        return response({...item,version:4},mode==='conflict'?409:200);
    }
    const params = new URL(path,'https://example.test').searchParams;
    lists.push(params);
    if(mode==='timeout') return new Promise(()=>{});
    if(mode==='network') throw Error();
    if(mode==='invalid') return response({total:1,work_orders:[{}]});
    if(mode==='stale' && lists.length===1) return new Promise(resolve=>finish=resolve);
    if(Number(mode)) return response({},Number(mode));
    const row = {...item,planned_date:params.get('date_from') || item.planned_date};
    if(mode==='late' && params.has('overdue')) row.planned_date='2000-01-01';
    const total = mode==='empty'?0:mode==='pages'?21:1;
    return response({total,summary:{...summary,total},work_orders:total?[row]:[]});
}};
(async()=>{
    w.eval(read('module07-dashboard.js'));
    if(calendar) w.eval(read('maintenance-calendar.js'));
    w.eval(read('work-orders.js'));
    await tick();
    const errors = {401:'session expired',403:'permission',404:'not found',409:'changed',503:'could not complete',
        invalid:'invalid response',network:'unavailable',empty:'No matching',timeout:'timed out'};
    if(errors[mode]){
        if(mode==='timeout') await new Promise(resolve=>setTimeout(resolve,30));
        assert.ok($('notice').textContent.includes(errors[mode]),$('notice').textContent);
        return;
    }
    if(mode==='stale'){
        assert.match($('notice').textContent,/Loading/);
        $('refresh').click(); await tick();
        finish(response({})); await tick();
        assert.equal($('notice').textContent,'');
    }
    assert.ok($('results').textContent.includes(marker),$('notice').textContent);
    assert.equal(lists[0].get('limit'),calendar?'100':'20');
    if(!calendar){
        assert.equal($('summary').children.length,11);
        assert.equal($('load').querySelector('progress').value,1);
        assert.equal($('navUsers').style.display,role==='admin'?'':'none');
    }
    if(mode==='filters'){
        const f=$('filters');
        const values={q:'find & search',dataset_id:'FD003',unit_id:'23',run_id:'line',assigned_engineer_id:'eng',
            date_from:'2026-01-01',date_to:'2026-01-31',priority:'critical',status:'assigned'};
        for(const [key,v] of Object.entries(values)) f.elements[key].value=v;
        f.requestSubmit(); await tick();
        for(const [key,v] of Object.entries(values)) assert.equal(lists.at(-1).get(key),v);
    }
    if(mode==='pages'){
        $('pages').lastChild.click(); await tick();
        assert.equal(lists.at(-1).get('offset'),'20');
    }
    if(mode==='views'){
        $('focusDate').value='2028-02-29';
        $('focusDate').onchange(); await tick();
        assert.equal(d.querySelectorAll('.days article').length,29);
        $('forward').click(); await tick();
        assert.equal(lists.at(-1).get('date_from'),'2028-03-01');
        $('back').click(); await tick();
        for(const [view,key,value] of [['week','date_from','2028-01-31'],['day','date_to','2028-02-01'],
            ['upcoming','upcoming_days','29'],['overdue','overdue','true'],['in_progress','status','in_progress']]){
            $('view').value=view; $('view').onchange(); await tick();
            assert.equal(lists.at(-1).get(key),value);
        }
    }
    if(mode==='late'){
        $('view').value='overdue'; $('view').onchange(); await tick();
        assert.equal(lists.at(-1).get('overdue'),'true');
        assert.ok(d.querySelector('.late'));
    }
    if(mode==='done') assert.ok(d.querySelector('.done'));
    $('results').querySelector('button').click(); await tick();
    assert.match($('detail').textContent,/actor123/);
    assert.equal(d.querySelector('.maintenance img'),null);
    if(['viewer','floor_operator','other','self'].includes(mode)) assert.equal(d.querySelectorAll('#detail form').length,0);
    const actions = {start:'Start maintenance',complete:'Submit completion',approve:'Approve completion',
        reject:'Return for rework',reschedule:'Reschedule',decline:'Reschedule',conflict:'Reschedule'};
    if(actions[mode]){
        const b=[...d.querySelectorAll('#detail form button')].find(btn=>btn.textContent===actions[mode]);
        assert.ok(b);
        for(const input of b.form.querySelectorAll('input,textarea')) input.value=input.type==='date'?'2099-05-01':input.type==='number'?'24':'Checked';
        b.click(); b.click(); await tick();
        if(mode==='decline') return assert.equal(writes.length,0);
        assert.equal(writes.length,1);
        const patch=writes[0];
        assert.equal(patch.expected_version,3);
        if(mode==='complete') assert.equal(patch.completion.duration_minutes,24);
        if(mode==='start') assert.equal(patch.status,'in_progress');
        if(mode==='approve'||mode==='reject') assert.equal(patch.review.outcome,mode==='approve'?'approved':'rejected');
        if(mode==='reschedule') assert.equal(patch.planned_date,'2099-05-01');
        if(mode==='conflict') assert.match($('detail').textContent,/changed/);
    }
})().catch(e=>{console.error(e);process.exitCode=1}).finally(()=>w.close());
"""


def browser(mode, page="work-orders"):
    subprocess.run(["node", "-e", SCRIPT, mode, page], cwd=Path(__file__).resolve().parents[1],
                   check=True, timeout=60)


@pytest.mark.parametrize("mode", ["filters", "pages", "stale", "invalid", "network", "timeout", "empty",
                                  "401", "403", "404", "409", "503", "viewer", "floor_operator", "other",
                                  "start", "complete", "approve", "reject", "self"])
def test_dashboard(mode):
    browser(mode)


def test_summary_search_and_workload(service):
    today = datetime.now(timezone.utc).date().isoformat()
    for title in ("Valve 10%", "Valve 100"):
        assert create(service, title=title, planned_date=today, assigned_engineer_id="maintenance_engineer").status_code == 201
    def get(suffix="", **params):
        return service[0].get(PATH+suffix, headers=auth("viewer"), params=params)
    data = get(limit=1, date_from=today, date_to=today).json()
    assert data["summary"]["planned"] == data["summary"]["low"] == data["total"] == 2
    assert len(data["work_orders"]) == 1
    assert get(q="10%").json()["total"] == 1
    assert get(q=data["work_orders"][0]["id"]).json()["total"] == 1
    assert get(date_from="2099-01-01", date_to=today).status_code == 422
    assert get("/workload", date_from=today, date_to=today).json()["engineers"][0]["upcoming"] == 2
    assert get("/workload", date_from="2099-01-01").json()["total"] == 0
