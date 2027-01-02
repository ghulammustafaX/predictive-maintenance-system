import React from 'react';

const fmt = n => n == null ? 'N/A' : typeof n === 'number' ? n.toLocaleString('en-US',{maximumFractionDigits:4}) : String(n);
const percent = n => n == null ? 'N/A' : fmt(n*100)+'%';
const label = key => key.replaceAll('_',' ');

function Grid({title, headers, rows}) {
  if (!rows.length) return null;
  return <div className="scroll" tabIndex={0} role="region" aria-label={title}>
    <table><caption>{title}</caption>
      <thead><tr>{headers.map(h=><th key={h} scope="col">{h}</th>)}</tr></thead>
      <tbody>{rows.map((row,i)=><tr key={i}>{row.map((value,j)=>
        <td key={j} title={value == null ? undefined : String(value)}>{fmt(value)}</td>)}</tr>)}</tbody>
    </table>
  </div>;
}

function KPIs({values}) {
  return <dl className="kpis">{Object.entries(values).map(([key,value])=>
    <div key={key}><dt>{key}</dt><dd>{fmt(value)}</dd></div>)}</dl>;
}

function Distribution({title, values}) {
  const entries = Object.entries(values || {});
  if (!entries.length) return null;
  const max = Math.max(...entries.map(([,n])=>n),1);
  return <div className="distribution"><h3>{title}</h3>
    <div tabIndex={0} aria-label={title} role="region">{entries.map(([name,n])=>
      <div className="bar" key={name}><span>{title==='Current status' ? label(name) : name}</span>
        <span aria-hidden="true"><i style={{width:(n/max*100)+'%'}}/></span><b>{n}</b></div>)}</div>
  </div>;
}

const engine = s => s.dataset_id+'-'+String(s.unit_id).padStart(3,'0');
function History({items}) {
  const groups = new Map();
  for (const point of items) {
    const key = JSON.stringify([point.dataset_id,point.unit_id,point.run_id,point.model_version]);
    if (!groups.has(key)) groups.set(key,[]);
    groups.get(key).push(point);
  }
  return <div className="charts">{[...groups].map(([key,group])=>{
    if (group.length < 2) return null;
    const first=group[0], last=group.at(-1);
    const max = Math.max(1,...group.map(p=>p.rul));
    const points = group.map((p,i)=>[4+392*i/(group.length-1),96-90*p.rul/max]);
    return <figure key={key}><figcaption>{engine(first)} · {first.run_id} · {first.model_version ?? 'N/A'}</figcaption>
      <svg viewBox="0 0 400 110" role="img" aria-label="RUL cycles by observation on this page">
        <path d="M4 6H396 M4 51H396 M4 96H396" stroke="currentColor" opacity=".15"/>
        <polyline points={points.map(p=>p.join(',')).join(' ')} stroke="currentColor" fill="none" strokeWidth="2.5"/>
        {points.map(([x,y],i)=><circle key={i} cx={x} cy={y} r="3" fill="currentColor">
          <title>{group[i].timestamp} · {group[i].rul} cycles</title></circle>)}
      </svg>
      <div className="row"><small>Cycle {first.cycle} · {fmt(first.rul)} remaining</small>
        <small>Cycle {last.cycle} · {fmt(last.rul)} remaining</small></div>
    </figure>;
  })}</div>;
}

function Rul({result:r}) {
  if (!r.available) return <p>No valid predictions for this selection.</p>;
  return <>
    <Grid title="Engine series · RUL in cycles"
      headers={['Engine','Run','Model','Points','Latest UTC','Cycle','Latest','Change','Mean','Minimum','Freshness']}
      rows={r.series.map(s=>[engine(s),s.run_id,s.model_version,s.count,s.latest.timestamp,s.latest.cycle,
        s.latest.rul,s.latest.change,s.average,s.minimum,s.stale?'Stale (>24h)':'Recent'])}/>
    <Grid title="Dataset comparison · RUL in cycles" headers={['Dataset','Run','Model','Points','Mean','Minimum']}
      rows={r.datasets.map(s=>[s.dataset_id,s.run_id,s.model_version,s.count,s.average,s.minimum])}/>
    <p>History shows {r.observations.items.length} of {r.observations.total} observations. Each line follows one engine, run and model on this page.</p>
    <History items={r.observations.items}/>
    <Grid title="Prediction history" headers={['Time UTC','Engine','Run','Model','Cycle','RUL (cycles)','Change (cycles)']}
      rows={r.observations.items.map(p=>[p.timestamp,engine(p),p.run_id,p.model_version,p.cycle,p.rul,p.change])}/>
  </>;
}

function Anomalies({result:a}) {
  if (!a.available) return <p>No matching anomaly events.</p>;
  return <><KPIs values={{'Distinct events':a.total,Resolved:a.resolved,Unresolved:a.unresolved}}/>
    <div className="charts">{Object.entries({severity:'Severity',daily:'Daily · UTC',weekly:'Week starting Monday · UTC',
      dataset_id:'Dataset',engine:'Engine',sensor:'Sensor',detection_method:'Detection method'}).map(([k,title])=>
        <Distribution key={k} title={title} values={a[k]}/>)}</div></>;
}

function Maintenance({result:m}) {
  if (!m.available) return <p>No work orders created in this interval.</p>;
  return <><KPIs values={{'Work orders':m.total,Eligible:m.eligible,'Completion rate':percent(m.completion_rate),
    'Verification rate':percent(m.verification_rate),'Mean duration (min)':m.average_duration_minutes,
    'Recorded durations':m.duration_count,'Rejected reviews':m.rejected_reviews}}/>
    <p>Completion includes verified orders and excludes cancellations from eligibility. Verification uses completed work as its denominator.</p>
    <div className="charts"><Distribution title="Current status" values={m.status}/>
      <Distribution title="Priority" values={m.priority}/><Distribution title="Active orders by engineer" values={m.engineer_workload}/></div></>;
}

function Models({result:m}) {
  return <>
    {m.invalid_files > 0 && <p>Invalid evidence files excluded: {m.invalid_files}</p>}
    {!m.available ? <p>{m.reason || 'No matching labeled test evidence.'}</p> : <>
      <p>{m.items.length} of {m.total} evaluations. Checkpoint time is used for filtering when evaluation time is unavailable.</p>
      <Grid title="Labeled test evidence" headers={['Dataset','Model','Version','Training run','Split','Windows','RMSE (cycles)','MAE (cycles)','Evaluated UTC','Checkpoint UTC','Artifact']}
        rows={m.items.map(e=>[e.dataset_id,e.model_name,e.version,e.training_run,e.split,e.sample_count,e.rmse,e.mae,e.evaluated_at,e.checkpoint_at,e.artifact])}/>
    </>}
  </>;
}

export default function Results({data}) {
  const {rul,anomalies,maintenance,model_performance:models} = data;
  return <>
    {rul && anomalies && maintenance && models && <div className="overview">
      <KPIs values={{'RUL observations':rul.observations.total,'Open anomalies':anomalies.unresolved,
        'Work orders':maintenance.total,'Completion rate':percent(maintenance.completion_rate),
        'Test evaluations':models.available ? models.total : null}}/>
    </div>}
    {[['rul','RUL trends',Rul],['anomalies','Anomaly frequency',Anomalies],
    ['maintenance','Maintenance effectiveness',Maintenance],['model_performance','Model performance',Models]]
    .map(([key,title,Panel])=>data[key] && <section key={key}><h2>{title}</h2><Panel result={data[key]}/></section>)}
  </>;
}
