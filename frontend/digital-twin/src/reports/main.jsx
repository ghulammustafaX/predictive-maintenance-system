import React, {useEffect,useRef,useState} from 'react';
import {createRoot} from 'react-dom/client';
import {defaults,request,save,selection,types} from './api.js';
import Results from './Results.jsx';
import './reports.css';

const root = createRoot(document.getElementById('reports'));
const allowed = role => ['admin','maintenance_engineer'].includes(role);
function Denied({message}) {
  return <main><p role="alert">{message}</p><a href="../dashboard/index.html">Return to PMS Dashboard</a></main>;
}

class ReportBoundary extends React.Component {
  state = {failed:false};
  static getDerivedStateFromError() { return {failed:true}; }
  render() {
    return this.state.failed ? <p role="alert">Invalid report data. Generate the report again.</p> : this.props.children;
  }
}

function NarrowRange({form,choose,count}) {
  const start = Date.parse(form.start+'Z'), end = Date.parse(form.end+'Z');
  // Split at minute precision. Each boundary belongs only to the later interval.
  if (end-start < 120000 || count >= 64)
    return <p>Cannot split further. Narrow by dataset, unit or run.</p>;
  const mid = new Date(start+Math.floor((end-start)/120000)*60000).toISOString().slice(0,16);
  const halves = [{...form,end:mid},{...form,start:mid}];
  return <div className="row">
    <button onClick={()=>choose(halves,0)}>Use first half</button>
    <button onClick={()=>choose(halves,1)}>Use second half</button>
    <small>Split at {mid.replace('T',' ')} UTC. Select a range, then Generate. Both halves stay available.</small>
  </div>;
}

function Filters({form,update,submit,busy}) {
  const field = key => ({name:key,value:form[key],onChange:e=>update({...form,[key]:e.target.value})});
  return <form onSubmit={submit} className="filters" aria-label="Report selection">
    <label>Report<select {...field('type')}>{Object.entries(types).map(([type,title])=>
      <option key={type} value={type}>{title}</option>)}</select></label>
    <label>Dataset<select {...field('dataset_id')}><option value="">All datasets</option>
      {['FD001','FD002','FD003','FD004'].map(d=><option key={d}>{d}</option>)}</select></label>
    <label>Unit ID<input {...field('unit_id')} inputMode="numeric" maxLength={6} placeholder="All units"/></label>
    <label>Run ID<input {...field('run_id')} maxLength={128} placeholder="All runs"/></label>
    <label>Start · UTC<input {...field('start')} type="datetime-local" required/></label>
    <label>End · UTC (exclusive)<input {...field('end')} type="datetime-local" required/></label>
    <label>Detail rows<select {...field('limit')}>{[10,25,50,100].map(n=><option key={n}>{n}</option>)}</select></label>
    <div className="actions"><button type="button" onClick={()=>update(defaults())}>Reset</button>
      <button className="primary" disabled={busy}>Generate</button></div>
    <small>Up to 30 days. Model evidence is dataset-wide and unavailable with a unit or run filter.</small>
  </form>;
}

function Dashboard({role, generation}) {
  const [form,update] = useState(defaults);
  const [report,setReport] = useState(null);
  // Store only the unsaved filter choices. Each read stays within the server's cap.
  const [intervals,setIntervals] = useState([]);
  const position = intervals.indexOf(form);
  const revision = useRef(0);
  const [busy,setBusy] = useState('');
  const [error,setError] = useState('');
  const [oversized,setOversized] = useState(null);
  const [notice,setNotice] = useState('');
  const active = useRef(null);
  const current = () => Auth.readTokens().generation === generation;

  function selectInterval(ranges,index) {
    setIntervals(ranges);
    update(ranges[index]);
    setReport(null);
    setError('');
    setNotice('');
    setOversized(null);
  }

  function split(halves,index) {
    const ranges = intervals.length ? [...intervals] : [form];
    const at = intervals.length ? position : 0;
    ranges.splice(at,1,...halves);
    selectInterval(ranges,at+index);
  }

  function deny(message) {
    active.current?.abort();
    root.render(<Denied message={message}/>);
  }

  async function load(snapshot,format='') {
    if (active.current) return;
    if (!current()) return deny('Session changed. Reload to verify access.');
    const controller = new AbortController();
    active.current = controller;
    setError(''); setOversized(null); setNotice(''); setBusy(format || 'report');
    let timer;
    const deadline = new Promise((_,reject)=>{
      timer = setTimeout(()=>{controller.abort(); reject(Error());},30000);
    });
    try {
      const result = await Promise.race([request(snapshot,format,controller.signal),deadline]);
      if (controller.signal.aborted) throw Error();
      if (!current()) return deny('Session changed. Reload to verify access.');
      if (format) {
        save(result,snapshot,format);
        setNotice(format.toUpperCase()+' download requested.');
      } else setReport({snapshot,data:result,revision:++revision.current});
    } catch (e) {
      if (e.status === 401 || e.status === 403 || !current()) return deny('Report access denied or session expired.');
      if (Number.isSafeInteger(e.sourceLimit) && e.sourceLimit > 0) {
        setOversized(snapshot.form);
        setError('More than '+e.sourceLimit+' source records. Shorten the UTC range or select a dataset, unit or run. Changing the page size will not reduce the source count.');
        return;
      }
      setError(e.status===422 ? (e.advice || 'Check the filters and date range, then try again.') :
        e.status===429 ? 'Too many requests. Wait before retrying.' :
        controller.signal.aborted ? 'Request timed out. Try again.' :
        format ? 'Download failed. Your displayed report is unchanged. Try again.' :
        'Report unavailable. Check the connection and try again.');
    } finally {
      clearTimeout(timer);
      active.current=null;
      setBusy('');
    }
  }

  useEffect(()=>{
    const verify = () => { if (!current()) deny('Session changed. Reload to verify access.'); };
    window.addEventListener('storage',verify);
    window.addEventListener('pageshow',verify);
    load(selection(form));
    return ()=>{
      active.current?.abort();
      window.removeEventListener('storage',verify);
      window.removeEventListener('pageshow',verify);
    };
  },[]);

  function submit(event) {
    event.preventDefault();
    setNotice('');
    try { load(selection(form)); } catch (e) { setError(e.message); }
  }

  const applied = report?.snapshot.form;
  const offset = report?.snapshot.offset;
  const total = Math.max(report?.data.rul?.observations.total || 0,report?.data.model_performance?.total || 0);
  const limit = Number(applied?.limit);
  return <>
    <nav aria-label="PMS"><a href="../dashboard/index.html">PMS Dashboard</a>
      <a href="./index.html">Digital Twin</a><a aria-current="page" href="./reports.html">Reports</a>
      <a href="../dashboard/work-orders.html">Work orders</a><span>{role.replaceAll('_',' ')}</span></nav>
    <main>
      <header><small>Predictive maintenance</small><h1>Reports &amp; analytics</h1></header>
      <Filters form={form} update={next=>{setIntervals([]);update(next);}} submit={submit} busy={!!busy}/>
      {position>=0 && <div className="row pager" aria-label="Report intervals">
        <button disabled={!!busy || position===0} onClick={()=>selectInterval(intervals,position-1)}>Previous interval</button>
        <span>Interval {position+1} of {intervals.length}</span>
        <button disabled={!!busy || position===intervals.length-1} onClick={()=>selectInterval(intervals,position+1)}>Next interval</button>
        <small>Generate each interval separately. Totals and downloads cover the selected interval only. Editing filters clears the interval list.</small>
      </div>}
      {error && <p role="alert">{error}</p>}
      {oversized === form && <NarrowRange form={form} choose={split} count={intervals.length}/>}
      <div role="status">{busy ? (busy==='report'?'Generating report…':'Preparing '+busy.toUpperCase()+'…') : notice}</div>
      {report && <>
        <div className="row applied">
          <div><h2>{types[applied.type]} · {applied.dataset_id || 'All datasets'}{applied.unit_id && ' / Unit '+applied.unit_id}
            {applied.run_id && ' / '+applied.run_id}</h2>
            <p>{applied.start.replace('T',' ')} to {applied.end.replace('T',' ')} UTC · End excluded</p>
          </div>
          <div className="actions">{['pdf','csv'].map(f=>
            <button key={f} disabled={!!busy} onClick={()=>load(report.snapshot,f)}>Download {f.toUpperCase()}</button>)}</div>
        </div>
        {applied !== form && <p className="pending">Filters edited. Generate to apply them. Downloads use the displayed selection.</p>}
        <small>Downloads re-read the selected interval and include this detail page. KPIs cover the full selection. N/A means unavailable.</small>
        {(total>limit || offset>0) && <div className="row pager">
          <button disabled={!!busy || offset===0} onClick={()=>load(selection(applied,offset-limit))}>Previous</button>
          <span>Detail page {1+offset/limit} of {Math.max(1,Math.ceil(total/limit))}</span>
          <button disabled={!!busy || offset+limit>=total} onClick={()=>load(selection(applied,offset+limit))}>Next</button>
        </div>}
        <ReportBoundary key={report.revision}><Results data={report.data}/></ReportBoundary>
      </>}
    </main>
  </>;
}

if (Auth.requireAuth()) {
  const generation = Auth.readTokens().generation;
  Auth.fetchMe().then(({role})=>{
    root.render(allowed(role) && generation===Auth.readTokens().generation ?
      <Dashboard role={role} generation={generation}/> :
      <Denied message="Reports require an administrator or maintenance engineer account."/>);
  }).catch(()=>root.render(<Denied message="Unable to verify access. Sign in again."/>));
}
