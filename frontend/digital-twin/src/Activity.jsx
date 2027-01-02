import React, {useEffect, useState} from 'react';

export function activeEvents(anomalies, open, acknowledged) {
  const events = new Map();
  function add(kind, row, id, label) {
    if (typeof id !== 'string' || !id || typeof label !== 'string' || typeof row.severity !== 'string') return;
    const key = kind+':'+id;
    const cycle = Number.isSafeInteger(row.cycle) && row.cycle>0 ? row.cycle : null;
    events.set(key,{kind,key,id,cycle,label,source:typeof row.source_event_id==="string"?row.source_event_id:null,severity:row.severity,status:row.status});
  }
  for (const row of anomalies?.anomalies || []) add('Anomaly',row,row.event_id,row.sensor);
  for (const page of [open,acknowledged]) {
    for (const row of page?.alerts || []) add('Alert',row,row.id,row.message);
  }
  return [...events.values()].sort((a,b)=>(b.cycle||0)-(a.cycle||0));
}

export function Markers({points,field,events,x}) {
  const markers = new Map();
  for (const event of events) {
    if (!event.cycle || (event.kind==='Anomaly' && event.label!==field)) continue;
    const point = points.find(p=>p.cycle===event.cycle && Number.isFinite(p[field]));
    if (!point) continue;
    const key = event.kind+event.cycle;
    if (!markers.has(key)) markers.set(key,{point,kind:event.kind,labels:[]});
    markers.get(key).labels.push(event.severity+' · '+event.label);
  }
  return [...markers].map(([key,{point,kind,labels}])=>
    <g key={key} className={kind==='Alert'?'alert-pin':'anomaly-pin'} transform={'translate('+x(point)+' 0)'}>
      <title>{kind} · cycle {point.cycle} · {labels.join(' / ')}</title>
      <line y1="10" y2="120" stroke="currentColor" strokeDasharray="4 4"/>
      <path fill="currentColor" d={kind==='Alert'?'M0 128l-6-11h12Z':'M0 1l6 6-6 6-6-6Z'}/>
    </g>);
}

function Audit({api,id,run,alert}) {
  const [rows,set]=useState(null);
  useEffect(()=>{
    const c=new AbortController();
    api.audit(id,run,alert,c.signal).then(result=>{if(!c.signal.aborted) set(result);},
      ()=>{if(!c.signal.aborted) set(false);});
    return ()=>c.abort();
  },[api,id,run,alert]);
  if (!rows) return <p>{rows===null?'Loading history…':'Alert history unavailable.'}</p>;
  return <div>{rows.map((a,i)=><p key={i}>{a.action} · {a.timestamp} UTC</p>)}
    <small>Up to 25 audit entries. Notification delivery is unconfirmed.</small></div>;
}

export function EventList({api,id,run,events,truncated,incomplete}) {
  const [expanded,expand]=useState(null);
  return <section className="records">
    <h3>Active events · {events.length} loaded</h3>
    <p>Markers use matching sampled cycles only. Lists include active records outside the chart window.</p>
    {truncated && <p>Showing up to 25 records per status. Some markers may be missing.</p>}
    {incomplete && <p>Event data is incomplete.</p>}
    {!events.length && !incomplete && <p>No active events for this run.</p>}
    <ul>{events.map(e=><li key={e.key}>
      <b className={e.kind==='Alert'?'alert-pin':'anomaly-pin'}>{e.kind==='Alert'?'▼ Alert':'◆ Anomaly'}</b>
      {' · '+e.severity+' · '+e.status+' · Cycle '+(e.cycle??'unavailable')+' · '+e.label}
      <small>{e.id}{e.source && ' · Source anomaly '+e.source}</small>
      {e.kind==='Alert' && <button aria-expanded={expanded===e.id}
        onClick={()=>expand(expanded===e.id?null:e.id)}>Alert history</button>}
      {e.kind==='Alert' && expanded===e.id && <Audit api={api} id={id} run={run} alert={e.id}/>}
    </li>)}</ul>
  </section>;
}

function Pager({offset,total,change}) {
  if (total<=10 && !offset) return null;
  return <div className="line">
    <button disabled={!offset} onClick={()=>change(offset-10)}>Previous</button>
    <span>Page {offset/10+1} · {total} records</span>
    <button disabled={offset+10>=total || offset>=100000} onClick={()=>change(offset+10)}>Next</button>
  </div>;
}

function usePage(api,id,run,range,offset) {
  const [state,setState] = useState({});
  useEffect(()=>{
    const c = new AbortController();
    const request = run ? api.orders(id,c.signal,run,offset) : api.orderHistory(id,c.signal,offset);
    request.then(data=>{
      if (!c.signal.aborted) setState({id,run,range,offset,data});
    },error=>{
      if (!c.signal.aborted) setState({id,run,range,offset,error:error.message});
    });
    return ()=>c.abort();
  },[api,id,run,range,offset]);
  return state.range===range && state.id===id && state.run===run && state.offset===offset ? state : {};
}

function History({api,id,range}) {
  const [offset,change]=useState(0);
  const {data,error}=usePage(api,id,null,range,offset);
  if (error) return <p role="alert">{error}</p>;
  if (!data) return <p>Loading history…</p>;
  return <>
    {!data.total && <p>No recorded events.</p>}
    <ol>{data.history.map(h=><li key={h.version+'-'+h.sequence}>
      {h.occurred_at.replace('T',' ')} UTC · {h.action} · {h.actor_id}
    </li>)}</ol>
    <Pager offset={offset} total={data.total} change={change}/>
  </>;
}

export function Orders({api,id,run,range}) {
  const [offset,change]=useState(0);
  const [expanded,expand]=useState(null);
  const {data,error}=usePage(api,id,run,range,offset);
  return <section className="records">
    <div className="line"><h3>Work orders {data && '· '+data.total}</h3>
      <a href="../dashboard/work-orders.html">Manage work orders</a></div>
    {error ? <p role="alert">Work orders: {error}</p> : !data ? <p>Loading orders…</p> : <>
      {!data.total && <p>No work orders for this run.</p>}
      <ul>{data.work_orders.map(o=><li key={o.id}>
        <b>{o.title}</b> · {o.priority} · {o.status.replaceAll('_',' ')}
        <p>Planned {o.planned_date} · Engineer {o.assigned_engineer_id || 'unassigned'}</p>
        <small>{o.id}</small>
        {o.anomaly_event_id && <small>Anomaly {o.anomaly_event_id}</small>}
        {typeof o.original_reason?.source_alert_id==='string' && <small>Alert {o.original_reason.source_alert_id}</small>}
        <button aria-expanded={expanded===o.id} onClick={()=>expand(expanded===o.id?null:o.id)}>
          {expanded===o.id?'Hide history':'View history'}</button>
        {expanded===o.id && <History api={api} id={o.id} range={range}/>}
      </li>)}</ul>
      <Pager offset={offset} total={data.total} change={value=>{expand(null);change(value);}}/>
    </>}
  </section>;
}
