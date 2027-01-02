import React from 'react';

// C-MAPSS Damage Propagation Modeling, participant sensor table, in file order.
const names = [
  'Fan inlet temperature','LPC outlet temperature','HPC outlet temperature','LPT outlet temperature',
  'Fan inlet pressure','Bypass duct pressure','HPC outlet pressure','Fan speed','Core speed',
  'Engine pressure ratio','HPC outlet static pressure','Fuel flow / Ps30','Corrected fan speed',
  'Corrected core speed','Bypass ratio','Burner fuel-air ratio','Bleed enthalpy','Demanded fan speed',
  'Demanded corrected fan speed','HPT coolant bleed','LPT coolant bleed'
];
const sections = [
  ['Inlet',[1,5]], ['Fan',[8,13]], ['LPC',[2]], ['HPC',[3,7,11]],
  ['Burner',[16]], ['HPT',[20]], ['LPT',[4,21]], ['Bypass',[6]],
  ['Core & derived signals',[9,10,12,14,15,17,18,19]]
];

export function Gauge({prediction}) {
  const value = prediction?.rul_cycles;
  const available = Number.isFinite(value);
  const band = !available ? 'Unavailable' : value<=30 ? 'Critical' : value<=60 ? 'Warning' : 'Above warning';
  const color = !available ? 'var(--muted)' : value<=30 ? 'var(--status-danger)' :
    value<=60 ? '#d68a12' : 'var(--status-ok)';
  return <div className="gauge" data-band={band}>
    <svg role="img" aria-label={'Experimental remaining life: '+(available?value+' cycles · ':'')+band} viewBox="0 0 220 126">
      <path d="M20 106A90 90 0 0 1 200 106" stroke="var(--border)" strokeWidth="14" fill="none"/>
      {available && <path d="M20 106A90 90 0 0 1 200 106" fill="none" stroke={color} strokeWidth="14"
        pathLength="125" strokeDasharray={Math.min(125,value)+' 125'}/>}
      <text x="110" y="86" textAnchor="middle" fontSize="28">{value ?? '—'}</text>
      <text x="110" y="108" textAnchor="middle">RUL · cycles</text>
    </svg>
    <b>{band}</b><small>Experimental · scale 0–125 cycles</small>
  </div>;
}

export function Twin({sensor,setSensor,points,events,prediction}) {
  const sample = points.findLast(p=>Number.isFinite(p[sensor]));
  const anomalies = events.filter(e=>e.kind==='Anomaly');
  const linked = name => anomalies.filter(e=>e.label===name);
  const alerts = events.filter(e=>e.kind==='Alert');
  const alertCount = name => alerts.filter(a=>linked(name).some(e=>a.source===e.id)).length;
  return <section className="twin" aria-label="Engine schematic">
    <div className="engine-view">
      <div tabIndex={0} role="region" aria-label="Engine stations">
        <h3>C-MAPSS · engine stations</h3>
        <svg className="engine" role="img" aria-label="Conceptual turbofan flow: inlet, fan, low and high pressure compressors, burner, high and low pressure turbines and bypass" viewBox="0 0 700 184">
          <path d="M12 43Q20 12 100 13H482L655 52H201L158 39Z" fill="var(--border)" stroke="currentColor"/>
          <text x="335" y="38">Bypass</text>
          <path d="M12 148L144 158H485L679 135H203Z" fill="var(--border)"/>
          {sections.slice(0,7).map(([name,ids],i)=>{
            const selected = ids.some(n=>sensor==='sensor_'+n);
            const alarm = ids.some(n=>linked('sensor_'+n).length);
            const alert = ids.some(n=>alertCount('sensor_'+n));
            return <g key={name} transform={'translate('+(i*98+9)+' 0)'}>
              <path d={['M0 64H90V132H0Z','M0 40L90 65V131L0 156Z','M0 65L90 78V118L0 131Z',
                'M0 78L90 86V110L0 118Z','M0 86Q45 39 90 86V110Q45 157 0 110Z',
                'M0 86L90 74V122L0 110Z','M0 74L90 62V134L0 122Z'][i]}
                fill={selected?'var(--accent-light)':'var(--bg-soft)'} stroke="currentColor"/>
              <text x="45" y="179" textAnchor="middle">{name}</text>
              <text x="45" y="61" className="alert-pin">{alarm?'◆':''}{alert?'▼':''}</text>
            </g>;
          })}
        </svg>
      </div>
      <Gauge prediction={prediction}/>
    </div>
    <p>Conceptual stations, not physical mounting coordinates. Select a numbered channel to inspect its samples.</p>
    <div className="stations">{sections.map(([name,ids])=><div key={name}><b>{name}</b>
      {ids.map(n=>{
        const key='sensor_'+n;
        const severity=[...new Set(linked(key).map(e=>e.severity))].join(', ');
        const count=alertCount(key);
        return <button key={key} aria-label={key+' '+names[n-1]+' '+severity+' · '+count+' linked alerts'}
          aria-pressed={sensor===key} onClick={()=>setSensor(key)}>{n}
          {severity && <small>◆ {severity}</small>}{count>0 && <small>▼ {count}</small>}
        </button>;
      })}</div>)}</div>
    <p role="status"><b>{sensor} · {names[Number(sensor.split('_')[1])-1]}</b> · {sample ?
      sample[sensor]+' · Cycle '+(sample.cycle??'unavailable')+' · '+sample.timestamp : 'No reading in this window'}</p>
    <p>◆ Active anomalies by severity · ▼ alerts linked by source event · {alerts.length} loaded alerts across this run</p>
  </section>;
}
