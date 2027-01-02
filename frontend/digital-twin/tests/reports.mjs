// Invoked by module12_dashboard_checks.py with synthetic FastAPI results on stdin.
import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import {JSDOM} from 'jsdom';

const fixtures = JSON.parse(readFileSync(0,'utf8'));
const read = name => readFileSync(name,'utf8');
const pause = () => new Promise(resolve=>setTimeout(resolve,10));
async function until(test, message) {
  for (let i=0;i<300;i++) { if (test()) return; await pause(); }
  assert.fail(message);
}

function mount(role) {
  const dom = new JSDOM(read('reports.html'),{url:'https://example.test/digital-twin/reports.html',runScripts:'outside-only'});
  const w = dom.window, d = w.document;
  const requests = [], files = [], urls = new Map();
  const ui = {w,d,requests,files,urls,status:200,invalid:false};
  w.matchMedia = ()=>({matches:false});
  w.localStorage.setItem('pms_session',JSON.stringify({accessToken:'offline',generation:'one'}));
  w.URL.createObjectURL = blob => {const url='blob:test-'+files.length; urls.set(url,blob); return url;};
  w.URL.revokeObjectURL = url => urls.delete(url);
  w.HTMLAnchorElement.prototype.click = function(){files.push([this.download,urls.get(this.href)]);};
  w.fetch = async (path,options)=>{
    const u = new URL(path);
    assert.equal(u.origin,'https://example.test');
    assert.equal(options.headers.Authorization,'Bearer offline');
    if (u.pathname==='/api/auth/me') return Response.json({role,id:'a',email:'test@example.test',full_name:'Test'});
    assert.ok(u.pathname.startsWith('/api/reports/'));
    assert.equal(options.cache,'no-store');
    requests.push(u);
    if (ui.detail) return Response.json({detail:ui.detail},{status:422});
    if (ui.status === 422) return new Response('private detail',{status:422,headers:{'X-Report-Source-Limit':'5000'}});
    if (ui.status !== 200) return new Response('private detail',{status:ui.status});
    if (ui.invalid) return new Response('<html>invalid</html>');
    const [, , ,type,exportName] = u.pathname.split('/');
    if (exportName) {
      const fmt=exportName.split('.')[1];
      return new Response(Buffer.from(fixtures[fmt],'base64'),{headers:{'Content-Type':fmt==='pdf'?'application/pdf':'text/csv; charset=utf-8'}});
    }
    return Response.json(u.searchParams.get('offset')==='10' ? fixtures.next : fixtures[type]);
  };
  w.eval(read('../authentication/auth-shared.js')+'\nwindow.Auth=Auth;');
  w.eval(read('dist/reports.js'));
  ui.text=()=>d.body.textContent;
  ui.button=name=>[...d.querySelectorAll('button')].find(b=>b.textContent===name);
  ui.change=(name,value)=>{
    const field=d.querySelector('[name="'+name+'"]');
    Object.getOwnPropertyDescriptor(Object.getPrototypeOf(field),'value').set.call(field,value);
    field.dispatchEvent(new w.Event(field.tagName==='SELECT'?'change':'input',{bubbles:true}));
  };
  ui.done=async label=>until(()=>ui.button('Generate') && !ui.button('Generate').disabled && ui.text().includes(label),label);
  return ui;
}

for (const role of ['viewer','floor_operator','unknown']) {
  const ui=mount(role);
  await until(()=>ui.d.querySelector('[role=alert]'),'denied role');
  assert.equal(ui.requests.length,0);
  assert.equal(ui.d.querySelector('form'),null);
  ui.w.close();
}

const ui=mount('maintenance_engineer');
await ui.done('lstm_24');
for (const [name,value] of Object.entries({dataset_id:'FD001',unit_id:'001',run_id:'run-a',limit:'10',
  start:'2025-01-01T00:00',end:'2025-01-02T00:00'})) ui.change(name,value);
await pause();
ui.button('Generate').click();
await ui.done('Detail page 1 of 2');
for (const text of ['75.25','sensor_2','47','100%','Stale','no telemetry identity']) assert.ok(ui.text().includes(text),text);
assert.equal(ui.d.querySelectorAll('figure svg').length,1);
ui.button('Next').click();
await ui.done('Detail page 2 of 2');
const applied=ui.requests.at(-1);
assert.deepEqual(Object.fromEntries(applied.searchParams),{dataset_id:'FD001',unit_id:'1',run_id:'run-a',
  start:'2025-01-01T00:00:00Z',end:'2025-01-02T00:00:00Z',limit:'10',offset:'10'});
ui.change('run_id','different');
await ui.done('Filters edited');
for (const fmt of ['pdf','csv']) {
  const button=ui.button('Download '+fmt.toUpperCase());
  button.click(); button.click();
  await ui.done(fmt.toUpperCase()+' download requested');
  const [filename,blob]=ui.files.at(-1);
  assert.equal(filename,'pms-summary-20250101T0000Z-20250102T0000Z-offset10.'+fmt);
  assert.deepEqual(Buffer.from(await blob.arrayBuffer()),Buffer.from(fixtures[fmt],'base64'));
  assert.equal(ui.requests.at(-1).search,applied.search);
  assert.equal(ui.requests.at(-1).pathname,'/api/reports/summary/export.'+fmt);
}
assert.equal(ui.files.length,2);
ui.invalid=true;
ui.button('Download CSV').click();
await ui.done('Download failed');
assert.ok(ui.text().includes('sensor_2'));
assert.equal(ui.files.length,2);
ui.invalid=false;
ui.status=422;
for (const [half,start,end] of [['first','2025-01-01T00:00','2025-01-01T12:00'],
                                ['second','2025-01-01T12:00','2025-01-02T00:00']]) {
  ui.change('start','2025-01-01T00:00'); ui.change('end','2025-01-02T00:00');
  await pause();
  ui.button('Generate').click();
  await ui.done('5000 source records');
  assert.ok(!ui.text().includes('private detail'));
  assert.ok(ui.text().includes('sensor_2'));
  const before=ui.requests.length;
  ui.button('Use '+half+' half').click();
  await pause();
  assert.equal(ui.d.querySelector('[name=start]').value,start);
  assert.equal(ui.d.querySelector('[name=end]').value,end);
  assert.equal(ui.requests.length,before);
  assert.ok(!ui.button('Download CSV'));
  ui.status=200;
  ui.button('Generate').click();
  await ui.done('sensor_2');
  assert.equal(ui.requests.at(-1).searchParams.get('offset'),'0');
  ui.status=422;
}
// A dense second half can be divided again without discarding the earlier interval.
ui.button('Generate').click();
await ui.done('5000 source records');
ui.button('Use first half').click();
await ui.done('Interval 2 of 3');
const ranges = [];
ui.button('Previous interval').click();
await ui.done('Interval 1 of 3');
ui.status=200;
for (let i=0;i<3;i++) {
  if (i) {
    ui.button('Next interval').click();
    await ui.done('Interval '+(i+1)+' of 3');
  }
  ui.button('Generate').click();
  await ui.done('sensor_2');
  const params = ui.requests.at(-1).searchParams;
  ranges.push([params.get('start'),params.get('end')]);
  assert.equal(params.get('run_id'),'different');
  ui.button('Download CSV').click();
  await ui.done('CSV download requested.');
  assert.equal(ui.requests.at(-1).searchParams.toString(),params.toString());
}
assert.deepEqual(ranges,[
  ['2025-01-01T00:00:00Z','2025-01-01T12:00:00Z'],
  ['2025-01-01T12:00:00Z','2025-01-01T18:00:00Z'],
  ['2025-01-01T18:00:00Z','2025-01-02T00:00:00Z']
]);
assert.equal(new Set(ui.files.slice(-3).map(([name])=>name)).size,3);
assert.ok(ui.button('Next interval').disabled);
for (const [detail,expected] of [
  ['PDF exceeds 200 pages. Narrow the filters or choose CSV.', 'PDF exceeds 200 pages'],
  ['Row too large for PDF. Choose CSV.', 'too large for PDF'],
  ['Export too large. Narrow the report selection.', 'Export too large'],
  ['private detail', 'Check the filters and date range']
]) {
  ui.detail=detail;
  ui.button('Download PDF').click();
  await ui.done(expected);
  assert.ok(!ui.text().includes('private detail'));
  assert.ok(!ui.button('Use first half'));
}
ui.detail=null;
ui.status=503;
ui.button('Generate').click();
await ui.done('Report unavailable');
assert.ok(!ui.text().includes('private detail'));
ui.status=200;
ui.change('run_id','run-a');
for (const [type,title] of [['anomalies','Anomaly frequency'],['maintenance','Maintenance effectiveness'],
  ['rul-trends','RUL trends'],['model-performance','Model performance']]) {
  if (type==='model-performance') {ui.change('unit_id','');ui.change('run_id','');}
  ui.change('type',type);
  await pause();
  ui.button('Generate').click();
  await ui.done(title+' · FD001');
  assert.equal(ui.requests.at(-1).pathname,'/api/reports/'+type);
  assert.equal(ui.requests.at(-1).searchParams.get('offset'),'0');
  assert.equal(ui.d.querySelectorAll('section').length,1);
}
assert.match(ui.text(),/2\.375/);
assert.match(ui.text(),/3\.75/);
const count=ui.requests.length;
ui.change('run_id','bad input');
await pause();
ui.button('Generate').click();
await ui.done('Use letters');
ui.change('run_id','');
ui.change('dataset_id','');
ui.change('unit_id','2');
await pause();
ui.button('Generate').click();
await ui.done('Choose a dataset');
ui.change('unit_id','');
ui.change('start','2024-01-01T00:00');
await pause();
ui.button('Generate').click();
await ui.done('up to 30 days');
assert.equal(ui.requests.length,count);
await until(()=>ui.urls.size===0,'release object URLs');
ui.status=403;
ui.button('Download PDF').click();
await until(()=>ui.text().includes('access denied'),'access revoked');
assert.equal(ui.d.querySelector('table'),null);
ui.w.close();

const admin=mount('admin');
await admin.done('Download CSV');
admin.w.localStorage.clear();
admin.w.dispatchEvent(new admin.w.Event('storage'));
await until(()=>admin.text().includes('Session changed'),'session cleared');
assert.equal(admin.d.querySelector('form'),null);
admin.w.close();
console.log('UT-48 passed');
