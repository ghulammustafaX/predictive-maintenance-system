import test from 'node:test';
import assert from 'node:assert/strict';
import {createClient, parseFleet} from '../src/api.js';

const generated_at = '2026-02-02T12:00:00Z';
const row = {engine_id:'FD001-007',latest_cycle:103,last_seen_at:'2026-02-02T11:45:00Z',
  status:'healthy',active_alert_count:0,active_anomaly_count:0,rul_cycles:null};
const parse = (...fleet) => parseFleet({generated_at,fleet}).engines;
const response = data => ({ok:true,json:async()=>data});

test('composite identities preserve datasets',()=>{
  assert.deepEqual(parse(row,{...row,engine_id:'FD002-7'}).map(e=>e.id),['FD001-007','FD002-007']);
});
test('deduplication chooses latest nonfuture record',()=>{
  const engines=parse({...row,engine_id:'FD001-7',last_seen_at:'2026-02-02T10:45:00Z'},row,
    {...row,last_seen_at:'2026-02-02T13:00:00Z'});
  assert.equal(engines.length,1);
  assert.equal(engines[0].age,900000);
});
test('missing RUL and placeholder counts are unavailable',()=>{
  const [e]=parse(row);
  assert.deepEqual([e.rul,e.alerts,e.anomalies],[null,null,null]);
  assert.equal(parse({...row,rul_cycles:0})[0].rul,0);
});
test('no fabricated health for missing or future telemetry',()=>{
  for (const change of [{last_seen_at:null},{latest_cycle:null},{status:'future'},{status:'other'}])
    assert.equal(parse({...row,...change})[0].health,'unknown');
});
for (const status of ['healthy','warning','critical','offline'])
  test('retain '+status,()=>assert.equal(parse({...row,status})[0].health,status));
test('reject malformed data and inconsistent scope',()=>{
  for (const bad of [{engine_id:'../fd'}, {dataset_id:'FD003'}, {unit_id:'3'}, {latest_cycle:-1},
    {last_seen_at:'bad'}, {rul_cycles:Infinity}]) assert.throws(()=>parse({...row,...bad}));
  assert.throws(()=>parseFleet({fleet:[]}));
});
for(const [status,error] of [[401,/expired/],[403,/denied/],[503,/unavailable/]])
  test('HTTP '+status,async()=>assert.rejects(createClient({authedFetch:async()=>({status})}).fleet(),error));
test('expired shared auth error',async()=>{
  await assert.rejects(createClient({authedFetch:async()=>{throw Object.assign(Error(),{status:401});}}).fleet(),/expired/);
});
test('deadline aborts request',async()=>{
  let signal;
  const client=createClient({authedFetch:(p,o)=>{signal=o.signal;return new Promise(()=>{});}},10);
  await assert.rejects(client.fleet(),/timed out/);
  assert.ok(signal.aborted);
});
test('invalid JSON',async()=>{
  await assert.rejects(createClient({authedFetch:async()=>({ok:true,json:()=>{throw Error();}})}).fleet(),/Invalid/);
});
test('all engine clients preserve identity and bound requests',async()=>{
  const paths=[];
  const client=createClient({authedFetch:async path=>{
    paths.push(path);
    return response({engine_id:row.engine_id,points:[],prediction:null,alerts:[],anomalies:[],total:0});
  }});
  await client.latest(row.engine_id);
  for(const method of ['telemetry','rulHistory']) await client[method](row.engine_id,undefined,'run-2');
  for(const method of ['alerts','anomalies']) await client[method](row.engine_id,undefined,'open','run-2');
  assert.equal(paths[0],'/api/engines/FD001-007/rul/latest');
  assert.ok(paths.slice(1,3).every(p=>p.includes('points=200&run_id=run-2')));
  assert.ok(paths.slice(3).every(p=>p.includes('dataset_id=FD001&unit_id=7&limit=25&status=open&run_id=run-2')));
});
test('reject foreign engine response',async()=>{
  const client=createClient({authedFetch:async()=>response({engine_id:'FD002-007',prediction:null})});
  await assert.rejects(client.latest(row.engine_id),/Invalid/);
});

test('reject mixed run history even with matching engine',async()=>{
  const client=createClient({authedFetch:async()=>response({engine_id:row.engine_id,run_id:'a',
    points:[{timestamp:generated_at,rul_cycles:10,run_id:'b'}]})});
  await assert.rejects(client.rulHistory(row.engine_id,undefined,'a'),/Invalid/);
});
test('reject out of window telemetry',async()=>{
  const client=createClient({authedFetch:async()=>response({engine_id:row.engine_id,
    points:[{timestamp:generated_at,run_id:'a'}]})});
  await assert.rejects(client.telemetry(row.engine_id,undefined,'a',
    {from:'2026-02-02T11:00:00Z',to:generated_at}),/Invalid/);
});
