import {readFileSync} from 'node:fs';
import test from 'node:test';
import assert from 'node:assert/strict';
import {JSDOM} from 'jsdom';

const read = file=>readFileSync(new URL('../'+file,import.meta.url),'utf8');
const script=read('dist/app.js');
const row={engine_id:'FD001-007',latest_cycle:21,status:'healthy',last_seen_at:'2026-01-01T00:00:00Z'};
const rows=[row,{...row,engine_id:'FD002-007',status:'warning'},row];
const fleet=items=>({generated_at:'2026-01-01T00:30:00Z',fleet:items});
const ok=data=>({ok:true,json:async()=>data});
const pause=()=>new Promise(r=>setTimeout(r,10));
async function until(predicate){
  for(let i=0;i<200;i++){if(predicate())return;await pause();}
  assert.fail('DOM did not reach expected state');
}
function mount(t,load=()=>ok(fleet(rows)),signed=true,detail=null,configure=()=>{}) {
  const dom=new JSDOM(read('index.html'),{runScripts:'outside-only',url:'https://example.test/digital-twin/'});
  const w=dom.window,d=w.document;
  t.after(()=>w.close());
  const calls=[];
  w.Auth={fetchMe:async()=>({role:'viewer'}),requireAuth:()=>signed,authedFetch:async(path,opts)=>{
    calls.push(path);
    if(path==='/api/fleet/status') return load(opts);
    if(path.startsWith('/api/work-orders') && !detail) return ok({work_orders:[],total:0});
    if(detail) return detail(new URL(path,'https://example.test'),opts);
    if(path.endsWith('/telemetry')) return ok({engine_id:row.engine_id,points:[]});
    if(path.endsWith('latest')) return ok({engine_id:row.engine_id,
      prediction:{rul_cycles:15,timestamp:'2025-12-30T00:00:00Z',run_id:'<img src=x onerror=bad()>'}});
    return ok({alerts:[],anomalies:[],total:0});
  }};
  configure(w);
  w.eval(script);
  const all=s=>[...d.querySelectorAll(s)];
  const click=text=>all('button').find(b=>b.textContent===text).click();
  function change(input,value){
    Object.getOwnPropertyDescriptor(Object.getPrototypeOf(input),'value').set.call(input,value);
    input.dispatchEvent(new w.Event(input.tagName==='INPUT'?'input':'change',{bubbles:true}));
  }
  return {d,all,click,change,calls,text:()=>d.body.textContent};
}
test('guard prevents anonymous fetch',async t=>{
  const ui=mount(t,undefined,false);await pause();assert.equal(ui.calls.length,0);
});
test('React initialization and multiple cards without duplicates',async t=>{
  const ui=mount(t);await until(()=>ui.all('article').length===2);
  assert.match(ui.text(),/Unavailable/);
  assert.match(ui.text(),/30 min old/);
  assert.equal(ui.calls.length,1);
});
test('dataset, health and search filters',async t=>{
  const ui=mount(t);await until(()=>ui.all('article').length===2);
  ui.change(ui.all('main > .tools select')[0],'FD002');
  await until(()=>ui.all('article').length===1);
  assert.match(ui.all('article')[0].textContent,/FD002/);
  ui.change(ui.all('main > .tools select')[1],'healthy');
  await until(()=>ui.text().includes('No matching'));
  ui.click('Reset filters');await until(()=>ui.all('article').length===2);
  ui.change(ui.all('input')[0],'fd001');
  await until(()=>ui.all('article').length===1);
  assert.match(ui.all('article')[0].textContent,/FD001/);
});
test('selection, XSS-safe prediction and clear',async t=>{
  const ui=mount(t);await until(()=>ui.all('article').length);
  ui.click('Inspect FD001-007');
  await until(()=>ui.text().includes('<img'));
  assert.equal(ui.all('img').length,0);
  assert.match(ui.text(),/Experimental RUL/);
  assert.equal(ui.d.activeElement,ui.all('.details')[0]);
  assert.deepEqual(ui.all('.details dd').map(n=>n.textContent),['21','15','0','0']);
  ui.click('Clear selection');await until(()=>!ui.all('.details').length);
});
test('refresh discards stale selection',async t=>{
  let items=rows;
  const ui=mount(t,()=>ok(fleet(items)));await until(()=>ui.all('article').length);
  ui.click('Inspect FD001-007');await until(()=>ui.all('.details').length);
  items=[];ui.click('Refresh');await until(()=>ui.text().includes('No engines reported'));
  assert.equal(ui.all('.details').length,0);
});
test('empty fleet',async t=>{
  const ui=mount(t,()=>ok(fleet([])));await until(()=>ui.text().includes('No engines reported'));
});
test('stale refresh response is ignored',async t=>{
  let finish,signal;
  const ui=mount(t,opts=>finish?ok(fleet([])):new Promise(resolve=>{finish=resolve;signal=opts.signal;}));
  await until(()=>finish);ui.click('Refresh');await until(()=>ui.text().includes('No engines reported'));
  assert.ok(signal.aborted);finish(ok(fleet(rows)));await pause();assert.equal(ui.all('article').length,0);
});
for(const [status,message] of [[401,'Session expired'],[403,'Access denied'],[503,'Service unavailable']])
  test('visible error '+status,async t=>{
    const ui=mount(t,()=>({status}));await until(()=>ui.text().includes(message));
  });
test('invalid response shows safe error',async t=>{
  const ui=mount(t,()=>ok(fleet([{engine_id:'<script>'}])));await until(()=>ui.text().includes('Invalid service'));
});
test('bounded keyboard controls and responsive grid',async t=>{
  const ui=mount(t,()=>ok(fleet(Array.from({length:13},(_,i)=>({...row,engine_id:'FD001-'+(i+1)})))));
  await until(()=>ui.all('article').length===12);
  assert.equal(ui.all('article button')[0].tabIndex,0);
  ui.click('Next');await until(()=>ui.all('article').length===1);
  assert.match(read('dist/app.css'),/auto-fit/);
  assert.match(read('dist/app.css'),/@media/);
});

function responseFor(url) {
  if(url.pathname==='/api/work-orders') return ok({work_orders:[],total:0});
  const run = url.searchParams.get('run_id');
  const timestamp = new Date(Date.now()-60000).toISOString();
  const a = {timestamp,run_id:'alpha',cycle:31,sensor_1:15,sensor_2:111,operational_setting_1:5,rul_cycles:42};
  const b = {...a,run_id:'beta',cycle:3,sensor_1:77,rul_cycles:0,timestamp:new Date(Date.now()-120000).toISOString()};
  const base = {engine_id:row.engine_id};
  if (url.pathname.endsWith('/latest')) return ok({...base,prediction:a});
  if (url.pathname.endsWith('/telemetry') || url.pathname.endsWith('/history'))
    return ok({...base,run_id:run,points:[a,b].filter(p=>!run || p.run_id===run)});
  return ok({total:0,alerts:[],anomalies:[]});
}
async function inspect(t,detail=responseFor) {
  const ui=mount(t,undefined,true,detail);
  await until(()=>ui.all('article').length);
  ui.click('Inspect FD001-007');
  await until(()=>ui.all('.plots').length);
  return ui;
}
test('three accessible traces, sample tables and channel changes',async t=>{
  const ui=await inspect(t);
  assert.equal(ui.all('figure svg[role=img]').length,3);
  assert.equal(ui.all('figure tbody').length,3);
  assert.equal(ui.all('figure strong')[0].textContent,'15');
  ui.change(ui.all('.details select')[2],'sensor_2');
  await until(()=>ui.all('figure strong')[0].textContent==='111');
});
test('run switch isolates prediction, cycle, histories and counts',async t=>{
  const ui=await inspect(t);
  ui.change(ui.all('.details select')[1],'beta');
  await until(()=>ui.all('.details dd')[1]?.textContent==='0');
  assert.equal(ui.all('.details dd')[0].textContent,'3');
  assert.equal(ui.all('figure strong')[0].textContent,'77');
  await until(()=>ui.calls.some(p=>p.startsWith('/api/work-orders?') && p.includes('run_id=beta')));
  assert.ok(ui.calls.slice(-6).every(path=>path.includes('run_id=beta')));
  assert.ok(!ui.all('.details')[0].textContent.includes('Run alpha'));
});
test('custom run has no invented prediction or telemetry',async t=>{
  const ui=await inspect(t);
  ui.change(ui.all('.details input')[0],'unknown-run');
  await until(()=>!ui.all('form button')[0].disabled);
  ui.click('Load run');
  await until(()=>ui.text().includes('No samples'));
  assert.equal(ui.all('.details dd')[1].textContent,'Unavailable');
  assert.equal(ui.all('figure svg').length,0);
});
test('time window is shared and bounded',async t=>{
  const ui=await inspect(t);
  ui.change(ui.all('.details select')[0],'168');
  await until(()=>ui.calls.filter(path=>path.includes('/rul/history')).length===2);
  const requests=ui.calls.filter(p=>p.includes('points=')).slice(-2).map(p=>new URL(p,'https://example.test').searchParams);
  for (const p of requests) {
    assert.equal(Date.parse(p.get('to'))-Date.parse(p.get('from')),604800000);
    assert.equal(p.get('points'),'200');
  }
  assert.equal(requests[0].get('to'),requests[1].get('to'));
});
test('late telemetry cannot replace a newer run',async t=>{
  let finish,signal;
  const ui=await inspect(t,(url,opts)=>{
    if(url.searchParams.get('run_id')==='beta' && url.pathname.endsWith('/telemetry')){
      signal=opts.signal;
      return new Promise(resolve=>finish=()=>resolve(responseFor(url)));
    }
    return responseFor(url);
  });
  ui.change(ui.all('.details select')[1],'beta');
  await until(()=>finish);
  ui.change(ui.all('.details select')[1],'alpha');
  await until(()=>ui.all('figure strong').length===3);
  assert.ok(signal.aborted);
  finish();await pause();
  assert.equal(ui.all('.details dd')[1].textContent,'42');
});
test('history failure leaves independent telemetry visible',async t=>{
  const ui=await inspect(t,url=>url.pathname.endsWith('/history')?{status:503}:responseFor(url));
  assert.match(ui.text(),/RUL history: Service unavailable/);
  assert.equal(ui.all('figure svg').length,2);
});

const workId='01234567-1234-1234-1234-123456789abc';
function activity(url) {
  const scope={dataset_id:'FD001',unit_id:'7',run_id:url.searchParams.get('run_id')};
  const event={...scope,cycle:31,severity:'critical',status:'open'};
  if (url.pathname==='/api/anomalies') return ok({total:2,anomalies:[
    {...event,event_id:'a',sensor:'sensor_1'}, {...event,event_id:'b',cycle:102,sensor:'sensor_3'}]});
  if (url.pathname==='/api/alerts' && url.searchParams.get('status')==='open')
    return ok({total:1,alerts:[{...event,id:'alert',source_event_id:'a',message:'<img src=x>'}]});
  if (url.pathname==='/api/work-orders') return ok({total:1,work_orders:[{
    ...scope,id:workId,title:'Inspect <script>',planned_date:'2027-01-01',status:'assigned',
    priority:'critical',anomaly_event_id:'a',original_reason:{source_alert_id:'alert'}}]});
  if (url.pathname.endsWith(workId+'/history')) return ok({total:1,history:[{
    order_id:workId,actor_id:'reviewer',occurred_at:'2026-01-10T00:00:00',action:'assigned',version:1,sequence:0}]});
  return responseFor(url);
}

test('markers only at matching cycles and independently toggleable',async t=>{
  const ui=await inspect(t,activity);
  assert.equal(ui.all('figure:first-child svg .anomaly-pin').length,1);
  assert.equal(ui.all('figure:not(:first-child) svg .anomaly-pin').length,0);
  assert.equal(ui.all('figure svg .alert-pin').length,3);
  assert.match(ui.text(),/Cycle 102/);
  ui.all('.overlay-controls input')[0].click();
  await until(()=>!ui.all('svg .anomaly-pin').length);
  assert.equal(ui.all('figure svg .alert-pin').length,3);
  ui.all('.overlay-controls input')[1].click();
  await until(()=>!ui.all('figure svg .alert-pin').length);
  assert.match(ui.text(),/Active events · 3/);
  assert.equal(ui.all('.records img').length,0);
});
test('work orders scoped to engine and run with safe history and source IDs',async t=>{
  const ui=await inspect(t,activity);
  await until(()=>ui.text().includes(workId));
  const path=ui.calls.find(p=>p.startsWith('/api/work-orders?'));
  const params=new URL(path,'https://example.test').searchParams;
  assert.deepEqual(Object.fromEntries(params),{dataset_id:'FD001',unit_id:'7',run_id:'alpha',limit:'10',offset:'0'});
  assert.match(ui.text(),/Inspect <script>/);
  assert.match(ui.text(),/Alert alert/);
  assert.equal(ui.all('.records script').length,0);
  ui.click('View history');
  await until(()=>ui.text().includes('reviewer'));
  ui.click('Hide history');
  await until(()=>!ui.text().includes('reviewer'));
});
test('foreign order and event fail closed without hiding independent data',async t=>{
  const ui=await inspect(t,url=>{
    if(['/api/work-orders','/api/anomalies'].includes(url.pathname)) url.searchParams.set('run_id','wrong');
    return activity(url);
  });
  await until(()=>ui.text().includes('Work orders: Invalid'));
  assert.equal(ui.all('svg .anomaly-pin').length,0);
  assert.equal(ui.all('figure svg .alert-pin').length,3);
  assert.equal(ui.text().includes(workId),false);
});
test('auto refresh pauses while hidden, keeps run and clears vanished selection',async t=>{
  let timer,period,hidden=true,items=rows;
  const ui=mount(t,()=>ok(fleet(items)),true,responseFor,w=>{
    Object.defineProperty(w.document,'visibilityState',{get:()=>hidden?'hidden':'visible'});
    w.setInterval=(callback,ms)=>{timer=callback;period=ms;return 1;};
    w.clearInterval=()=>{timer=null;};
  });
  await until(()=>ui.all('article').length);
  assert.equal(timer,undefined);
  ui.click('Inspect FD001-007');await until(()=>ui.all('.plots').length);
  ui.change(ui.all('.details select')[1],'beta');
  await until(()=>ui.all('.details dd')[1]?.textContent==='0');
  ui.change(ui.all('header select')[0],'30');await until(()=>timer);
  assert.equal(period,30000);
  const before=ui.calls.length;
  timer();await pause();assert.equal(ui.calls.length,before);
  hidden=false;timer();
  await until(()=>ui.calls.length>before+7 && ui.all('.details dd')[0]?.textContent==='3');
  assert.equal(ui.all('.details select')[1].value,'beta');
  items=[];await until(()=>timer);timer();
  await until(()=>ui.text().includes('No engines reported'));
  assert.equal(ui.all('.details').length,0);
  ui.change(ui.all('header select')[0],'0');await until(()=>!timer);
});
test('PMS dashboard links back to authenticated Digital Twin',()=>{
  assert.match(read('../dashboard/index.html'),/href="\.\.\/digital-twin\/index\.html"/);
  assert.ok(read('index.html').indexOf('auth-shared.js')<read('index.html').indexOf('dist/app.js'));
});

for (const role of ['admin','maintenance_engineer','viewer','floor_operator']) {
  test('Stage 4 account navigation '+role,async t=>{
    const ui=mount(t,undefined,true,null,w=>{w.Auth.fetchMe=async()=>({role});});
    await until(()=>ui.all('article').length);
    assert.equal(ui.all('nav a[href$="users.html"]').length,role==='admin'?1:0);
    assert.match(ui.all('nav')[0].textContent,new RegExp(role.replaceAll('_',' ')));
  });
}
test('Stage 4 sensor stations, event identity and alert audit',async t=>{
  const ui=await inspect(t,url=>url.pathname.endsWith('/audit')?
    ok({alert_id:'alert',audit:[{action:'created',timestamp:'2026-01-01T00:00:00'}]}):activity(url));
  assert.equal(ui.all('.stations button').length,21);
  assert.match(ui.all('.stations button')[0].textContent,/critical/);
  assert.match(ui.all('.stations button')[0].textContent,/▼ 1/);
  assert.match(ui.text(),/Source anomaly a/);
  ui.click('Alert history');await until(()=>ui.text().includes('Notification delivery is unconfirmed'));
  ui.all('.stations button[aria-label^="sensor_2 "]')[0].click();
  await until(()=>ui.all('figure strong')[0].textContent==='111');
  assert.match(ui.text(),/sensor_2 · LPC outlet temperature/);
  assert.equal(ui.all('.anomaly-pin:is(g)').length,0);
  ui.click('Show all 21 channels');await until(()=>ui.all('figure').length===23);
  assert.equal(ui.all('g.anomaly-pin').length,1);
});
for(const [value,band] of [[120,'Above warning'],[50,'Warning'],[25,'Critical'],[0,'Critical'],[null,'Unavailable']]){
  test('Stage 4 gauge '+value,async t=>{
    const ui=await inspect(t,url=>{
      if(url.pathname.endsWith('/latest'))return ok({engine_id:row.engine_id,prediction:value===null?null:
        {timestamp:new Date(Date.now()-30000).toISOString(),run_id:'alpha',rul_cycles:value}});
      if(url.pathname.endsWith('/history'))return ok({engine_id:row.engine_id,run_id:'alpha',points:[]});
      return responseFor(url);
    });
    assert.equal(ui.all('.gauge')[0].dataset.band,band);
    assert.equal(ui.all('.gauge text')[0].textContent,String(value??'—'));
  });
}
for(const seconds of [60,300])test('Stage 4 polling and recovery '+seconds,async t=>{
  let timer,period,n=0;
  const ui=mount(t,()=>++n===2?{status:503}:ok(fleet(rows)),true,null,w=>{
    w.setInterval=(f,ms)=>{timer=f;period=ms;return 1;};
    w.clearInterval=()=>{timer=null;};
    Object.defineProperty(w.document,'visibilityState',{value:'visible'});
  });
  await until(()=>ui.all('article').length);
  ui.change(ui.all('main > .tools select')[0],'FD002');
  ui.change(ui.all('header select')[0],String(seconds));await until(()=>timer);
  assert.equal(period,seconds*1000);
  timer();await until(()=>ui.text().includes('Service unavailable'));
  ui.click('Refresh');await until(()=>ui.all('article').length===1);
  assert.match(ui.all('article')[0].textContent,/FD002/);
});
test('Stage 4 WebSocket binds run and rejects mixed frames',async t=>{
  let socket;
  const ui=mount(t,undefined,true,responseFor,w=>{
    w.API_BASE='https://example.test';
    w.Auth.getAccessToken=()=> 'synthetic';
    w.WebSocket=class {
      constructor(url){socket=this;this.url=url;}
      send(token){this.sent=token;}
      close(){this.closed=true;}
    };
  });
  await until(()=>ui.all('article').length);
  ui.click('Inspect FD001-007');await until(()=>ui.all('.plots').length);
  ui.click('Start live telemetry');await until(()=>socket);
  assert.equal(socket.url,'wss://example.test/api/engines/FD001-007/stream?run_id=alpha');
  socket.onopen();assert.equal(socket.sent,'synthetic');
  const frame={engine_id:row.engine_id,run_id:'alpha',points:[{run_id:'alpha',cycle:32,sensor_1:99,timestamp:new Date().toISOString()}]};
  socket.onmessage({data:JSON.stringify(frame)});
  await until(()=>ui.all('figure strong')[0].textContent==='99');
  socket.onmessage({data:JSON.stringify({...frame,run_id:'wrong'})});
  await until(()=>ui.text().includes('Invalid stream data'));
  assert.ok(socket.closed);
});
