(() => {
    const ui = window.Module07Dashboard;
    const {byId: $, element: el, request, count} = ui;
    const calendar = window.MaintenanceCalendar;
    const api = '/api/work-orders';
    const states = ['planned','assigned','in_progress','completed','verified','cancelled'];
    const priorities = ['critical','high','medium','low'];
    const size = calendar ? 100 : 20;
    const detail = $('detail');
    const label = s => s.replaceAll('_',' ');
    let user, filters = {}, revision = 0, selection = 0, loadRevision = 0, offset = 0;
    const saving = new Set();

    function check(ok) {
        if (!ok) throw new Error('The backend returned an invalid response.');
    }
    function order(r) {
        check(r && typeof r.id === 'string' && /^[a-f0-9-]{36}$/i.test(r.id) &&
            ['dataset_id','unit_id','run_id','title','description'].every(k => typeof r[k] === 'string') &&
            /^\d{4}-\d{2}-\d{2}$/.test(r.planned_date) && Number.isFinite(Date.parse(r.planned_date)) && new Date(r.planned_date).toISOString().startsWith(r.planned_date) &&
            states.includes(r.status) && priorities.includes(r.priority) && count(r.version) && r.version > 0);
        return r;
    }
    function button(text, action) {
        const b = el('button',text);
        b.type = 'button';
        b.onclick = action;
        return b;
    }
    function table(head, rows) {
        const wrapper = el('div'), t = el('table'), tr = el('tr');
        wrapper.className = 'scroll';
        wrapper.tabIndex = 0;
        for (const name of head) tr.append(el('th',name));
        t.createTHead().append(tr);
        const body = t.createTBody();
        rows.forEach(row => body.append(ui.row(row)));
        wrapper.append(t);
        return wrapper;
    }
    function pages(box, total, pos, limit, go) {
        const prev = button('Previous page', () => go(pos-limit));
        const next = button('Next page', () => go(pos+limit));
        prev.disabled = pos === 0;
        next.disabled = pos+limit >= total || pos+limit > 100000;
        box.replaceChildren(prev,el('span', total ? (pos+1)+'–'+Math.min(pos+limit,total)+' of '+total : '0 results'),next);
    }
    function scope(form) {
        return Object.fromEntries([...new FormData(form)].map(([k,v])=>[k,v.trim()]).filter(([,v])=>v));
    }
    async function workload(pos=0) {
        const token = ++loadRevision;
        const params = new URLSearchParams({...filters,limit:size,offset:pos});
        for (const key of ['q','status','priority']) params.delete(key);
        $('load').textContent = 'Loading workload…';
        $('loadPages').replaceChildren();
        try {
            const data = await request(api+'/workload?'+params);
            if (token !== loadRevision) return;
            check(count(data.total) && Array.isArray(data.engineers) && data.engineers.length<=size);
            const rows = data.engineers.map(r => {
                check(r && typeof r.assigned_engineer_id === 'string' && [...states,'upcoming','total'].every(k=>count(r[k])));
                const pending = r.planned+r.assigned;
                const meter = el('progress');
                meter.max = r.total || 1;
                meter.value = pending + r.in_progress;
                meter.setAttribute('aria-label','Pending and in progress out of total');
                const total = el('div',r.total);
                total.append(meter);
                return [r.assigned_engineer_id,r.assigned,pending,r.in_progress,r.completed,r.verified,r.cancelled,r.upcoming,total];
            });
            $('load').replaceChildren(rows.length ? table(['Engineer','Assigned','Pending','In progress','Completed','Verified','Cancelled','Upcoming','Total'],rows) : 'No matching assignments.');
            pages($('loadPages'),data.total,pos,size,workload);
        } catch (e) {
            if (token === loadRevision) $('load').textContent = e.message;
        }
    }

    function close() {
        selection++;
        detail.hidden = true;
        detail.replaceChildren();
    }
    async function load(pos=0) {
        if (!user) return;
        const token = ++revision;
        close();
        offset = pos;
        $('results').replaceChildren();
        $('pages').replaceChildren();
        $('notice').textContent = 'Loading orders…';
        if (calendar) filters = {...calendar.range(),schedule_order:true};
        else {
            $('summary').replaceChildren();
            workload();
        }
        try {
            const params = new URLSearchParams({...filters,limit:size,offset:pos});
            const data = await request(api+'?'+params);
            if (token !== revision) return;
            check(count(data.total) && Array.isArray(data.work_orders) && data.work_orders.length <= size);
            const rows = data.work_orders.map(order);
            if (calendar) calendar.render(rows,open);
            else {
                const keys = ['total',...states,...priorities];
                check(data.summary && keys.every(k=>count(data.summary[k])) && data.summary.total === data.total);
                for (const key of keys) {
                    const tile = el('div',label(key));
                    tile.append(el('strong',data.summary[key]));
                    $('summary').append(tile);
                }
                if (rows.length) $('results').append(table(['Task & history','Dataset / unit','Run','Engineer','Priority','Status','Planned date'],
                    rows.map(r => [button(r.title+' · '+r.id,()=>open(r)),r.dataset_id+' / '+r.unit_id,
                        r.run_id,r.assigned_engineer_id||'Unassigned',r.priority,label(r.status),r.planned_date])));
            }
            $('notice').textContent = !rows.length ? 'No matching orders.' :
                calendar && data.total > size ? 'Only this page is shown. Check other pages before treating dates as empty.' : '';
            pages($('pages'),data.total,pos,size,load);
        } catch (e) {
            if (token === revision) $('notice').textContent = e.message;
        }
    }

    function open(r) {
        close();
        const token = selection;
        detail.hidden = false;
        detail.append(button('Close details',close),el('h3',r.title),el('p',r.id+' · '+label(r.status)+' · '+r.planned_date),el('p',r.description));
        for (const report of [r.completion,r.review]) {
            if (report) for (const [key,value] of Object.entries(report)) detail.append(el('p',label(key)+': '+value));
        }
        const feedback = el('p');
        feedback.setAttribute('role','status');
        function action(title, fields, payload) {
            const form = el('form');
            form.className = 'tools';
            for (const [key,name,type='textarea',optional=false] of fields) {
                const wrap = el('label',name);
                const input = el(type==='textarea'?'textarea':'input');
                if (type !== 'textarea') input.type = type;
                if (type === 'date') {
                    input.min = new Date().toISOString().slice(0,10);
                    input.value = r.planned_date;
                }
                if (type === 'number') { input.min = 1; input.max = 2147483647; }
                input.name = key;
                input.required = !optional;
                input.maxLength = 4000;
                wrap.append(input);
                form.append(wrap);
            }
            form.append(el('button',title));
            form.onsubmit = async event => {
                event.preventDefault();
                if (saving.has(r.id) || token !== selection || !form.reportValidity()) return;
                const values = scope(form);
                if (fields.some(([k,,,optional])=> !optional && !values[k])) {
                    feedback.textContent = 'Complete all required fields.';
                    return;
                }
                const patch = payload(values);
                if (patch.planned_date && (patch.planned_date === r.planned_date ||
                    !confirm('Reschedule '+r.title+' from '+r.planned_date+' to '+patch.planned_date+'?'))) return;
                saving.add(r.id);
                const buttons = detail.querySelectorAll('form button');
                buttons.forEach(b=>b.disabled=true);
                feedback.textContent = 'Saving…';
                try {
                    const saved = order(await request(api+'/'+r.id,{method:'PATCH',headers:{'Content-Type':'application/json'},
                        body:JSON.stringify({...patch,expected_version:r.version})}));
                    check(saved.id===r.id && saved.version>r.version);
                    if (token === selection) {
                        await load(offset);
                        if (!$('notice').textContent) $('notice').textContent = 'Order updated.';
                    }
                } catch (e) {
                    if (token===selection) feedback.textContent = e.message;
                } finally {
                    buttons.forEach(b=>b.disabled=false);
                    saving.delete(r.id);
                }
            };
            detail.append(form);
        }
        const admin = user.role === 'admin';
        const owner = user.role === 'maintenance_engineer' && r.assigned_engineer_id === user.id;
        if (['planned','assigned'].includes(r.status) && (owner||admin)) {
            action('Reschedule',[['planned_date','New planned date','date']],v=>v);
            if (owner) action('Start maintenance',[],()=>({status:'in_progress'}));
        }
        if (owner && r.status === 'in_progress') {
            action('Submit completion',[
                ['work_performed','Work performed'],['findings','Findings'],
                ['parts_replaced','Parts replaced (optional)','textarea',true],
                ['recommendations','Recommendations'],['duration_minutes','Minutes (optional)','number',true]
            ],values=>{
                if (values.duration_minutes) values.duration_minutes = Number(values.duration_minutes);
                return {status:'completed',completion:values};
            });
        }
        if (admin && r.status === 'completed' && r.completed_by !== user.id) {
            const notes = [['notes','Verification notes']];
            if (r.completed_by && r.completion) action('Approve completion',notes,v=>({review:{...v,outcome:'approved'}}));
            action('Return for rework',[['notes','Reason for return']],v=>({review:{...v,outcome:'rejected'}}));
        }
        const history = el('div'), controls = el('div');
        controls.className = 'tools';
        detail.append(feedback,el('h4','Order history · UTC'),history,controls);
        detail.focus();
        async function audit(pos) {
            history.textContent = 'Loading history…';
            controls.replaceChildren();
            try {
                const data = await request(api+'/'+r.id+'/history?limit=15&offset='+pos);
                if (token!==selection) return;
                check(count(data.total) && Array.isArray(data.history) && data.history.length<=15);
                const rows = data.history.map(e=>{
                    check(e && e.order_id===r.id && typeof e.actor_id==='string' && typeof e.action==='string' &&
                        typeof e.occurred_at==='string' && e.details && typeof e.details==='object');
                    return [e.occurred_at.replace('T',' '),e.actor_id,label(e.action),
                        Object.entries(e.details).map(([k,v])=>label(k)+': '+(v??'—')).join(' · ')];
                });
                history.replaceChildren(rows.length ? table(['Time','Actor ID','Action','Details'],rows) : 'No recorded events.');
                pages(controls,data.total,pos,15,audit);
            } catch (e) { history.textContent = e.message; }
        }
        audit(0);
    }

    async function init() {
        try {
            const account = await ui.account();
            check(typeof account.id==='string' && account.id.length>0);
            user = account;
            $('refresh').onclick = () => load();
            if (calendar) calendar.init(()=>load());
            else {
                const form = $('filters');
                for (const [name,values] of [['status',states],['priority',priorities]]) {
                    for (const value of values) form.elements[name].add(new Option(label(value),value));
                }
                form.onsubmit = event => {
                    event.preventDefault();
                    const values = scope(form);
                    if (values.date_from > values.date_to) {
                        $('notice').textContent = 'End date must follow the start date.';
                        return;
                    }
                    filters = values;
                    load();
                };
                form.onreset = () => { filters = {}; load(); };
            }
            await load();
        } catch (e) { $('notice').textContent = e.message; }
    }
    init();
})();
