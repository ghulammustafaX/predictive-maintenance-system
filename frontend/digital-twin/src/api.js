const valid = condition => {
  if (!condition) throw new Error('Invalid service response.');
};
const count = n => Number.isSafeInteger(n) && n >= 0;
const rul = n => Number.isFinite(n) && n >= 0;
const timestamp = value => typeof value === 'string' && /^\d{4}-\d\d-\d\dT.*(Z|[+-]\d\d:\d\d)$/.test(value) && Number.isFinite(Date.parse(value));

export function identity(value) {
  const match = typeof value === 'string' && /^(FD00[1-4])-(\d{1,6})$/.exec(value);
  valid(match && Number(match[2]) > 0);
  const unit = String(Number(match[2]));
  return { id: match[1] + '-' + unit.padStart(3, '0'), dataset: match[1], unit };
}

export function parseFleet(data) {
  valid(timestamp(data?.generated_at) && Array.isArray(data.fleet) && data.fleet.length <= 5000);
  const at = Date.parse(data.generated_at);
  const unique = new Map();
  for (const row of data.fleet) {
    const engine = identity(row?.engine_id);
    const { latest_cycle: cycle, last_seen_at: seen, status } = row;
    valid((cycle == null || count(cycle)) && (seen == null || timestamp(seen)) &&
      (row.rul_cycles == null || rul(row.rul_cycles)) &&
      (row.dataset_id == null || row.dataset_id === engine.dataset) &&
      (row.unit_id == null || Number(row.unit_id) === Number(engine.unit)));
    const age = seen ? at - Date.parse(seen) : null;
    const future = age < 0 || status === 'future';
    const known = ['healthy','warning','critical','offline'].includes(status);
    const health = known && !future && (status === 'offline' || (seen && cycle != null)) ? status : 'unknown';
    const rank = !seen ? -2 : future ? -1 : Date.parse(seen);
    if (unique.has(engine.id) && unique.get(engine.id).rank >= rank) continue;
    // The current backend fills both count fields with literal zero placeholders.
    const positive = n => count(n) && n > 0 ? n : null;
    unique.set(engine.id, { ...engine, rank, health, cycle, seen, age, future,
      rul: future ? null : row.rul_cycles ?? null,
      anomalies: positive(row.active_anomaly_count), alerts: positive(row.active_alert_count) });
  }
  return { at: data.generated_at, engines: [...unique.values()].sort((a,b) => a.id.localeCompare(b.id)) };
}

export function createClient(auth, timeout = 12000) {
  async function read(path, signal) {
    const controller = new AbortController();
    let timer;
    const abort = () => controller.abort();
    if (signal?.aborted) throw new DOMException('Cancelled', 'AbortError');
    signal?.addEventListener('abort', abort, { once: true });
    const errors = {401:'Session expired. Sign in again.',403:'Access denied for this account.'};
    async function fetchData() {
      let response;
      try {
        response = await auth.authedFetch(path, {signal:controller.signal});
      } catch (error) {
        throw new Error(errors[error.status] || 'Service unavailable. Try again.');
      }
      if (!response.ok) throw new Error(errors[response.status] || 'Service unavailable. Try again.');
      try { return await response.json(); }
      catch { throw new Error('Invalid service response.'); }
    }
    try {
      return await Promise.race([fetchData(), new Promise((_, reject) => {
        timer = setTimeout(() => { reject(new Error('Request timed out. Try again.')); abort(); }, timeout);
        controller.signal.onabort = () => reject(new DOMException('Cancelled','AbortError'));
      })]);
    } finally {
      clearTimeout(timer);
      signal?.removeEventListener('abort',abort);
    }
  }

  async function series(value, route, signal, run, range) {
    const {id} = identity(value);
    const params = new URLSearchParams();
    if (route !== 'rul/latest') params.set('points','200');
    if (run) params.set('run_id',run);
    if (range) {
      params.set('from',range.from);
      params.set('to',range.to);
    }
    const data = await read('/api/engines/'+id+'/'+route+(params.size?'?'+params:''),signal);
    valid(data?.engine_id === id);
    if (route === 'rul/latest') {
      const p = data.prediction;
      valid(p === null || (rul(p?.rul_cycles) && timestamp(p.timestamp) && typeof p.run_id === 'string'));
      return p;
    }
    valid(!run || data.run_id == null || data.run_id === run);
    valid(Array.isArray(data.points) && data.points.length <= 200 && data.points.every(p =>
      timestamp(p?.timestamp) && (p.cycle == null || count(p.cycle)) &&
      (!range || (Date.parse(p.timestamp) >= Date.parse(range.from) && Date.parse(p.timestamp) < Date.parse(range.to))) &&
      (!run || p.run_id === run) && (route === 'telemetry' || rul(p.rul_cycles))));
    return data.points;
  }

  async function history(value, kind, signal, status, run) {
    const {dataset,unit} = identity(value);
    const params = new URLSearchParams({dataset_id:dataset,unit_id:unit,limit:'25'});
    if (status) params.set('status',status);
    if (run) params.set('run_id',run);
    const data = await read('/api/'+kind+'?'+params,signal);
    valid(count(data?.total) && Array.isArray(data[kind]) && data[kind].length <= 25 &&
      data[kind].every(r => r?.dataset_id === dataset && String(r.unit_id) === unit &&
        (!run || r.run_id === run) && (!status || r.status === status)));
    valid(data[kind].every(r => typeof r.severity === 'string' &&
      (kind === 'anomalies' ? typeof r.event_id === 'string' && typeof r.sensor === 'string' :
        typeof r.id === 'string' && typeof r.message === 'string')));
    return data;
  }
  return {
    async audit(value,run,alert,signal) {
      const {dataset,unit}=identity(value);
      valid(/^[A-Za-z0-9_-]{1,128}$/.test(alert));
      const params=new URLSearchParams({dataset_id:dataset,unit_id:unit,run_id:run,limit:'25'});
      const data=await read('/api/alerts/'+alert+'/audit?'+params,signal);
      valid(data?.alert_id===alert && Array.isArray(data.audit) && data.audit.length<=25 &&
        data.audit.every(a=>typeof a?.action==='string' && typeof a.timestamp==='string'));
      return data.audit;
    },
    async orders(value,signal,run,offset=0) {
      const {dataset,unit} = identity(value);
      valid(run && count(offset) && offset<=100000);
      const params = new URLSearchParams({dataset_id:dataset,unit_id:unit,run_id:run,limit:'10',offset});
      const data = await read('/api/work-orders?'+params,signal);
      valid(count(data?.total) && Array.isArray(data.work_orders) && data.work_orders.length<=10 &&
        data.work_orders.every(o=>o?.dataset_id===dataset && o.unit_id===unit && o.run_id===run &&
          /^[a-f0-9-]{36}$/i.test(o.id) && ['title','status','planned_date','priority'].every(k=>typeof o[k]==='string') &&
          [o.assigned_engineer_id,o.anomaly_event_id].every(v=>v==null || typeof v==='string')));
      return data;
    },
    async orderHistory(id,signal,offset=0) {
      valid(/^[a-f0-9-]{36}$/i.test(id) && count(offset) && offset<=100000);
      const data = await read('/api/work-orders/'+id+'/history?limit=10&offset='+offset,signal);
      valid(count(data?.total) && Array.isArray(data.history) && data.history.length<=10 &&
        data.history.every(h=>h?.order_id===id && ['action','actor_id','occurred_at'].every(k=>typeof h[k]==='string')));
      return data;
    },
    fleet: async signal => parseFleet(await read('/api/fleet/status',signal)),
    telemetry: (id,s,run,range) => series(id,'telemetry',s,run,range),
    latest: (id,s) => series(id,'rul/latest',s),
    rulHistory: (id,s,run,range) => series(id,'rul/history',s,run,range),
    anomalies: (id,s,status,run) => history(id,'anomalies',s,status,run),
    alerts: (id,s,status,run) => history(id,'alerts',s,status,run)
  };
}
