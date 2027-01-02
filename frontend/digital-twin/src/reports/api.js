export const types = {
  summary: 'Summary', 'rul-trends': 'RUL trends', anomalies: 'Anomaly frequency',
  maintenance: 'Maintenance effectiveness', 'model-performance': 'Model performance'
};

export function defaults() {
  const now = Date.now();
  const utc = time => new Date(time).toISOString().slice(0,16);
  return {type:'summary', dataset_id:'', unit_id:'', run_id:'',
    start:utc(now - 86400000), end:utc(now), limit:'25'};
}

export function selection(form, offset = 0) {
  const {type,dataset_id,unit_id,run_id,start,end,limit} = form;
  const range = Date.parse(end+'Z') - Date.parse(start+'Z');
  if (!(range > 0 && range <= 30*86400000)) throw Error('Choose a positive UTC interval of up to 30 days.');
  if (unit_id && (!dataset_id || !/^[0-9]{1,6}$/.test(unit_id) || !Number(unit_id)))
    throw Error('Choose a dataset and a positive unit of up to six digits.');
  if (run_id && !/^[A-Za-z0-9._-]{1,128}$/.test(run_id))
    throw Error('Use letters, digits, dots, underscores or hyphens in the run ID.');
  const params = new URLSearchParams({start:start+':00Z', end:end+':00Z', limit, offset});
  if (dataset_id) params.set('dataset_id',dataset_id);
  if (unit_id) params.set('unit_id',String(Number(unit_id)));
  if (run_id) params.set('run_id',run_id);
  return {type, form, offset, query:params.toString()};
}

const sections = {'rul-trends':'rul', anomalies:'anomalies', maintenance:'maintenance',
  'model-performance':'model_performance'};

function normalize(type, raw) {
  const data = type === 'summary' ? raw : {[sections[type]]:raw};
  const count = n => Number.isSafeInteger(n) && n >= 0;
  const page = p => count(p?.total) && count(p.offset) && p.limit > 0 && Array.isArray(p.items);
  for (const key of type === 'summary' ? Object.values(sections) : [sections[type]]) {
    const v = data?.[key];
    if (typeof v?.available !== 'boolean' ||
        (key === 'rul' && !(Array.isArray(v.series) && Array.isArray(v.datasets) && page(v.observations))) ||
        (key === 'model_performance' && v.available && !page(v)) ||
        (['anomalies','maintenance'].includes(key) && !count(v.total))) throw Error();
  }
  return data;
}

// Render only reviewed messages. Server diagnostics can contain private details.
const validationAdvice = new Map([
  ['PDF exceeds 200 pages. Narrow the filters or choose CSV.', 'PDF exceeds 200 pages. Narrow the filters or choose CSV.'],
  ['Row too large for PDF. Choose CSV.', 'A row is too large for PDF. Choose CSV.'],
  ['Export too large. Narrow the report selection.', 'Export too large. Narrow the filters or shorten the date range.'],
  ['Duplicate report parameter', 'Check for duplicate report filters.'],
  ['Evaluation directory exceeds 256 entries', 'Ask an administrator to check the evaluation directory limit.']
]);

export async function request(snapshot, format, signal) {
  const {type, query} = snapshot;
  const suffix = format ? '/export.'+format : '';
  const response = await Auth.authedFetch('/api/reports/'+type+suffix+'?'+query,
    {signal,cache:'no-store'});
  if (!response.ok) {
    const sourceLimit = response.status === 422 && Number(response.headers.get('X-Report-Source-Limit'));
    let advice;
    if (response.status === 422 && !sourceLimit) {
      const body = await response.json().catch(() => null);
      advice = validationAdvice.get(body?.detail);
    }
    throw Object.assign(Error(), {status:response.status, sourceLimit, advice});
  }
  if (!format) return normalize(type, await response.json());
  const mime = format === 'pdf' ? 'application/pdf' : 'text/csv';
  if (response.headers.get('content-type')?.split(';')[0] !== mime) throw Error();
  const blob = await response.blob();
  const prefix = await blob.slice(0,64).text();
  if (!prefix.startsWith(format === 'pdf' ? '%PDF-' : 'Section,Record,Field,Value,Unit')) throw Error();
  return blob;
}

export function save(blob, {type,form,offset}, format) {
  const link = document.createElement('a');
  const stamp = date => date.replace(/[-:]/g,'')+'Z';
  link.download = 'pms-'+type+'-'+stamp(form.start)+'-'+stamp(form.end)+'-offset'+offset+'.'+format;
  link.href = URL.createObjectURL(blob);
  document.body.append(link);
  try { link.click(); }
  finally {
    link.remove();
    setTimeout(()=>URL.revokeObjectURL(link.href), 1000);
  }
}
