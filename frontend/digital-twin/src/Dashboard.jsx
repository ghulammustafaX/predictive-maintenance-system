import React, {useState, useEffect, useRef} from 'react';
import {useFleet} from './hooks.js';
import RunPanel from './RunPanel.jsx';

const statuses = ['healthy','warning','critical','offline','unknown'];
const pageSize = 12;
const show = value => value ?? 'Unavailable';
const utc = stamp => new Date(stamp).toISOString().slice(0,19).replace('T',' ')+' UTC';

function freshness(engine) {
  if (!engine.seen) return 'No timestamp';
  if (engine.future) return 'Future timestamp';
  const minutes = Math.floor(engine.age / 60000);
  if (minutes < 1) return 'Under 1 min';
  return minutes < 60 ? minutes+' min old' : Math.floor(minutes/60)+' h '+minutes%60+' min old';
}

function Badge({status}) {
  return <span className={'signal '+status}>{status}</span>;
}

function Facts({engine}) {
  return <dl>
    <div><dt>Cycle</dt><dd>{show(engine.cycle)}</dd></div>
    <div><dt>RUL · cycles</dt><dd>{show(engine.rul)}</dd></div>
    <div><dt>Open anomalies</dt><dd>{show(engine.anomalies)}</dd></div>
    <div><dt>Active alerts</dt><dd>{show(engine.alerts)}</dd></div>
  </dl>;
}

function Details({api, engine, clear}) {
  const panel = useRef(null);
  useEffect(() => { panel.current.focus(); }, []);
  return <section ref={panel} tabIndex={-1} className="details" aria-label="Selected engine" aria-live="polite">
    <div className="line"><h2>{engine.id}</h2><Badge status={engine.health}/>
      <button onClick={clear}>Clear selection</button></div>
    <p>Dataset {engine.dataset} · Unit {engine.unit} · {freshness(engine)}</p>
    <RunPanel api={api} engine={engine} />
  </section>;
}

function Fleet({api, data, filters, change}) {
  const trigger = useRef(null);
  const [selected,select] = useState(null);
  const [page,setPage] = useState(0);
  const {dataset,health,search} = filters;
  const matching = data.engines.filter(e => (!dataset || e.dataset===dataset) &&
    (!health || e.health===health) && e.id.includes(search.trim().toUpperCase()));
  useEffect(() => {
    if (selected && !matching.some(e=>e.id===selected)) select(null);
    if (page && page*pageSize >= matching.length) setPage(0);
  },[data,filters,selected,page]);
  const current = matching.find(e=>e.id===selected);
  function move(next) { setPage(next); select(null); }
  function update(key) {
    return event => { move(0); change({...filters,[key]:event.target.value}); };
  }
  return <>
    <div className="summary" aria-label="Fleet totals">
      <div>All engines<strong>{data.engines.length}</strong></div>
      {statuses.map(status=><div key={status}><Badge status={status}/>
        <strong>{data.engines.filter(e=>e.health===status).length}</strong></div>)}
    </div>
    <div className="tools">
      <label>Search engines<input type="search" placeholder="FD001-007" value={search} onChange={update('search')}/></label>
      <label>Dataset<select value={dataset} onChange={update('dataset')}><option value="">All datasets</option>
        {['FD001','FD002','FD003','FD004'].map(d=><option key={d}>{d}</option>)}</select></label>
      <label>Telemetry status<select value={health} onChange={update('health')}><option value="">All statuses</option>
        {statuses.map(s=><option key={s}>{s}</option>)}</select></label>
      <button onClick={()=>{move(0);change({dataset:'',search:'',health:''});}}>Reset filters</button>
    </div>
    <p role="status">{!data.engines.length ? 'No engines reported.' : !matching.length ? 'No matching engines.' :
      matching.length+' engines · Snapshot '+utc(data.at)}</p>
    {current && <Details key={current.id} api={api} engine={current} clear={()=>{select(null);trigger.current?.focus();}}/>}
    <div className="cards">{matching.slice(page*pageSize,(page+1)*pageSize).map(e =>
      <article key={e.id} className={e.id===selected?'chosen':''}>
        <div className="line"><h2>{e.id}</h2><Badge status={e.health}/></div>
        <p>{e.dataset} · Unit {e.unit}</p>
        <Facts engine={e}/>
        <p>Last telemetry · {freshness(e)}<br/>{e.seen ? utc(e.seen) : 'Unavailable'}</p>
        <button aria-pressed={e.id===selected} onClick={event=>{trigger.current=event.currentTarget;select(e.id);}}>Inspect {e.id}</button>
      </article>)}</div>
    {matching.length>pageSize && <div className="line">
      <button disabled={!page} onClick={()=>move(page-1)}>Previous</button>
      Page {page+1} of {Math.ceil(matching.length/pageSize)}
      <button disabled={(page+1)*pageSize>=matching.length} onClick={()=>move(page+1)}>Next</button>
    </div>}
  </>;
}

export default function Dashboard({api,role}) {
  const [revision,refresh] = useState(0);
  const [filters,change] = useState({dataset:'',health:'',search:''});
  const [seconds,setSeconds] = useState(0);
  const {data,error,pending} = useFleet(api,revision,seconds);
  return <>
    <nav aria-label="PMS">
      <a href="../dashboard/index.html">PMS Dashboard</a>
      <a href="./index.html" aria-current="page">Digital Twin</a>
      <a href="../dashboard/alerts.html">Alerts</a><a href="../dashboard/anomalies.html">Anomalies</a>
      <a href="../dashboard/work-orders.html">Work orders</a><a href="../dashboard/maintenance-calendar.html">Calendar</a>
      {['admin','maintenance_engineer'].includes(role) && <a href="./reports.html">Reports</a>}
      {role==='admin' && <a href="../dashboard/users.html">Users</a>}
      <span>{role.replaceAll('_',' ')}</span>
    </nav>
    <main>
      <header className="line"><h1>Engine fleet</h1>
        <div className="tools">
          <label>Auto refresh<select value={seconds} onChange={e=>setSeconds(Number(e.target.value))}>
            <option value="0">Off</option><option value="30">30 seconds</option>
            <option value="60">1 minute</option><option value="300">5 minutes</option>
          </select></label>
          <button className="primary" onClick={()=>refresh(n=>n+1)}>Refresh</button>
        </div>
      </header>
      {pending && data && <p role="status">Refreshing fleet…</p>}
      <p>Status reflects telemetry freshness only. Mechanical health is not assessed. Inspect an engine for its latest prediction and active records.</p>
      {error ? <p role="alert">{error} Refresh to retry.</p> : data ?
        <Fleet api={api} data={data} filters={filters} change={change}/> :
        <p role="status">Loading engine fleet…</p>}
    </main>
  </>;
}
