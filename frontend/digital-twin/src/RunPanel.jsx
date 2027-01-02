import React, {useEffect, useId, useState} from 'react';

import {Twin} from './Twin.jsx';
import {useStream} from './live.js';
import {activeEvents, Markers, EventList, Orders} from './Activity.jsx';

const validRun = value => typeof value === 'string' && /^[A-Za-z0-9._-]{1,128}$/.test(value);
const time = point => Date.parse(point.timestamp);
const utc = value => new Date(value).toISOString().slice(0,19).replace('T',' ');
const show = value => value ?? 'Unavailable';
const sensors = Array.from({length:21},(_,i)=>'sensor_'+(i+1));
const settings = Array.from({length:3},(_,i)=>'operational_setting_'+(i+1));
const sorted = points => [...(points || [])].sort((a,b)=>time(a)-time(b));

function Chart({title,points,field,color,events}) {
  const values = points.filter(p=>Number.isFinite(p[field]));
  if (!values.length) return <figure><figcaption>{title}</figcaption><p>No samples in this window.</p></figure>;
  const first = time(points[0]), last = time(points.at(-1));
  const low = Math.min(...values.map(p=>p[field])), high = Math.max(...values.map(p=>p[field]));
  const x = p => first===last ? 200 : 10+380*(time(p)-first)/(last-first);
  const y = p => low===high ? 65 : 120-110*(p[field]-low)/(high-low);
  const path = points.map((p,i)=>Number.isFinite(p[field]) ?
    (i && Number.isFinite(points[i-1][field]) ? 'L':'M')+x(p)+' '+y(p) : '').join(' ');
  const latest = values.at(-1);
  return <figure style={{'--trace':color}}>
    <figcaption>{title}<strong>{latest[field]}</strong></figcaption>
    <p>Min {low} · Max {high} · {values.length} samples</p>
    <svg viewBox="0 0 400 130" role="img" aria-label={title+' over time, last sample '+latest[field]}>
      {[10,65,120].map(v=><line key={v} x1="0" x2="400" y1={v} y2={v} stroke="var(--border)"/>)}
      <path d={path} fill="none" stroke="var(--trace)" strokeWidth="2.5"/>
      {values.map((p,i)=><circle key={i} cx={x(p)} cy={y(p)} r="2.4" fill="var(--trace)">
        <title>{utc(time(p))} UTC · {p[field]}</title></circle>)}
      <Markers points={points} field={field} events={events} x={x}/>
    </svg>
    <div className="line"><small>{utc(first)}</small><small>{utc(last)} UTC</small></div>
    <details><summary>View samples</summary><div className="samples" tabIndex={0}>
      <table><thead><tr><th>UTC</th><th>Cycle</th><th>Value</th></tr></thead>
        <tbody>{values.map((p,i)=><tr key={i}><td>{utc(time(p))}</td><td>{show(p.cycle)}</td><td>{p[field]}</td></tr>)}</tbody>
      </table></div></details>
  </figure>;
}

function Trends({api,id,run,range,latest,fleetCycle}) {
  const [all,showAll] = useState(false);
  const [live,enable] = useState(false);
  const stream = useStream(id,run,live);
  const [sensor,setSensor] = useState(sensors[0]);
  const [setting,setSetting] = useState(settings[0]);
  const [overlays,toggle] = useState({Anomaly:true,Alert:true});
  const [data,setData] = useState(null);
  useEffect(()=>{
    const controller = new AbortController();
    const s = controller.signal;
    Promise.allSettled([
      run ? api.telemetry(id,s,run,range) : [],
      run ? api.rulHistory(id,s,run,range) : [],
      api.anomalies(id,s,'open',run),api.alerts(id,s,'open',run),api.alerts(id,s,'acknowledged',run)
    ]).then(results=>{
      if (s.aborted) return;
      const [samples,history,anomalies,open,ack] = results.map(r=>r.value);
      const events = activeEvents(anomalies,open,ack);
      const truncated = [anomalies,open,ack].some(page=>page?.total>25);
      setData({range,events,truncated,incomplete:!anomalies || !open || !ack,samples:sorted(samples),history:sorted(history),anomalies:anomalies?.total,
        alerts:open && ack ? open.total+ack.total : null,
        errors:results.flatMap((r,i)=>r.status==='rejected' ?
          [['Telemetry','RUL history','Anomalies','Open alerts','Acknowledged alerts'][i]+': '+r.reason.message] : [])});
    });
    return ()=>controller.abort();
  },[api,id,run,range]);
  if (data?.range!==range) return <p role="status">Loading engine evidence…</p>;
  const {history} = data;
  const combined=new Map(data.samples.map(p=>[p.timestamp,p]));
  for (const point of stream.points || []) combined.set(point.timestamp,point);
  const samples=sorted([...combined.values()]).slice(-200);
  const visible = data.events.filter(e=>overlays[e.kind]);
  const unmapped = visible.filter(e=>!e.cycle || (e.kind==='Anomaly'
    ? !samples.some(p=>p.cycle===e.cycle && Number.isFinite(p[e.label]) && (all || e.label===sensor))
    : !samples.some(p=>p.cycle===e.cycle && (Number.isFinite(p[sensor]) || Number.isFinite(p[setting]))) &&
      !history.some(p=>p.cycle===e.cycle)));
  const same = latest && (run ? latest.run_id===run : !validRun(latest.run_id));
  const last = history.at(-1);
  const useLatest = same && (!last || time(latest)>=time(last));
  const prediction = useLatest ? latest : last;
  const cycle = samples.filter(p=>p.cycle!=null).at(-1)?.cycle;
  return <div aria-live="polite">
    <dl>
      <div><dt>{run ? 'Last sampled cycle' : 'Fleet cycle'}</dt><dd>{show(run ? cycle : fleetCycle)}</dd></div>
      <div><dt>{useLatest?'Latest RUL':'Last sampled RUL'} · cycles</dt><dd>{show(prediction?.rul_cycles)}</dd></div>
      <div><dt>Open anomalies</dt><dd>{show(data.anomalies)}</dd></div>
      <div><dt>Active alerts</dt><dd>{show(data.alerts)}</dd></div>
    </dl>
    {prediction && <p>Experimental RUL · {utc(time(prediction))} UTC · Run {prediction.run_id || 'unavailable'}
      {Date.now()-time(prediction)>86400000 && ' · Stale prediction (over 24 hours)'}
      {time(prediction)<Date.parse(range.from) && ' · Outside chart window'}</p>}
    <p>Active counts cover {run?'this run':'all runs'} across all dates.</p>
    {data.errors.map(error=><p key={error} role="alert">{error}</p>)}
    {!run ? <p>No selectable run found. Enter a known run ID to load charts.</p> : <>
      <Twin sensor={sensor} setSensor={setSensor} points={samples} events={data.events} prediction={prediction}/>
      <div className="line">
        <button aria-pressed={live} onClick={()=>enable(!live)}>{live?'Stop live telemetry':'Start live telemetry'}</button>
        <span role="status">{live?stream.message:'Snapshot mode'}</span>
        <button aria-pressed={all} onClick={()=>showAll(!all)}>{all?'Selected channel only':'Show all 21 channels'}</button>
      </div>
      {live && <p>Live sensor samples extend the UTC snapshot, up to 200 points. RUL and events update on refresh.</p>}
      {unmapped.length>0 && <p>{unmapped.length} active events have no matching visible channel and cycle.</p>}
      {(samples.length===200 || history.length===200) && <p role="status">200-point limit reached. Later samples may be missing. Choose a shorter window.</p>}
      <div className="tools">
        <label>Sensor<select value={sensor} onChange={e=>setSensor(e.target.value)}>
          {sensors.map(name=><option key={name}>{name}</option>)}</select></label>
        <label>Operating setting<select value={setting} onChange={e=>setSetting(e.target.value)}>
          {settings.map(name=><option key={name}>{name}</option>)}</select></label>
      </div>
      <fieldset className="overlay-controls"><legend>Chart overlays · active events</legend>
        {Object.keys(overlays).map(kind=><label key={kind}>
          <input type="checkbox" checked={overlays[kind]} onChange={()=>toggle(prev=>({...prev,[kind]:!prev[kind]}))}/>
          <span className={kind==='Alert'?'alert-pin':'anomaly-pin'}>{kind==='Alert'?'▼ Alerts':'◆ Anomalies'}</span>
        </label>)}
      </fieldset>
      <div className="plots">
        {(all?sensors:[sensor]).map(name=><Chart key={name} events={visible} title={name} field={name} points={samples} color="var(--status-ok)"/>)}
        <Chart events={visible} title={setting} field={setting} points={samples} color="var(--accent-light)"/>
        <Chart events={visible} title="Remaining life · cycles" field="rul_cycles" points={history} color="var(--text)"/>
      </div>
      <EventList api={api} id={id} run={run} events={data.events} truncated={data.truncated} incomplete={data.incomplete}/>
    </>}
  </div>;
}

export default function RunPanel({api,engine}) {
  const [hours,setHours] = useState(24);
  const [custom,setCustom] = useState('');
  const [selected,select] = useState('');
  const [source,setSource] = useState(null);
  const options = useId();
  useEffect(()=>{
    const controller = new AbortController();
    const s = controller.signal;
    const end = Date.now();
    const range = {from:new Date(end-hours*3600000).toISOString(),to:new Date(end).toISOString()};
    Promise.allSettled([api.telemetry(engine.id,s,undefined,range),api.latest(engine.id,s)]).then(([t,r])=>{
      if (s.aborted) return;
      const samples = sorted(t.value);
      const future = r.value && time(r.value)>end;
      const latest = future ? null : r.value;
      const runs = [...new Set([...samples.reverse().map(p=>p.run_id),latest?.run_id].filter(validRun))];
      if (runs.length) select(previous=>previous || runs[0]);
      setSource({hours,range,runs,latest,errors:[t.reason?.message,r.reason?.message,
        future?'Future prediction excluded.':null].filter(Boolean)});
    });
    return ()=>controller.abort();
  },[api,engine,hours]);
  const ready = source?.hours===hours;
  const runs = ready ? source.runs : [];
  const run = selected || runs[0] || '';
  return <>
    <div className="tools">
      <label>Chart window<select value={hours} onChange={e=>{setSource(null);setHours(Number(e.target.value));}}>
        <option value="1">Last hour</option><option value="6">Last 6 hours</option>
        <option value="24">Last day</option><option value="168">Last 7 days</option>
      </select></label>
      <label>Observed run<select disabled={!ready || !run} value={run} onChange={e=>select(e.target.value)}>
        {!run && <option value="">No run</option>}
        {[...new Set([...runs,selected].filter(Boolean))].map(name=><option key={name}>{name}</option>)}
      </select></label>
      <form className="tools" onSubmit={event=>{
        event.preventDefault();
        if (validRun(custom)) { select(custom); setCustom(''); }
      }}>
        <label htmlFor={options}>Known run ID<input id={options} value={custom} maxLength={128} required
          onChange={e=>setCustom(e.target.value)}/></label>
        <button disabled={!validRun(custom)}>Load run</button>
      </form>
    </div>
    {ready ? <>
      {source.errors.map((error,i)=><p key={i} role="alert">{error}</p>)}
      <p>{run ? 'Run '+run+' · ' : ''}{utc(source.range.from)} – {utc(source.range.to)} UTC</p>
      <Trends key={run} fleetCycle={engine.cycle} api={api} id={engine.id} run={run} range={source.range} latest={source.latest}/>
      {run && <Orders key={'orders:'+run} api={api} id={engine.id} run={run} range={source.range}/>}
    </> : <p role="status">Finding runs…</p>}
  </>;
}
