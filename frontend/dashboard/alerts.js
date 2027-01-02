(() => {
    const ui = window.Module07Dashboard;
    const { byId } = ui;
    const size = 25;
    let offset = 0;
    let revision = 0;
    let role = '';
    const pending = new Set();

    async function changeAlert(id, action) {
        if (pending.has(id) || (action === 'resolve' && !window.confirm('Mark this alert as resolved?'))) return;
        const version = revision;
        pending.add(id);
        try {
            const data = await ui.request('/api/alerts/' + encodeURIComponent(id) + '/' + action, {
                method: 'POST', headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify({ note: action === 'resolve' ? 'Resolved via Alert Center' : 'Acknowledged via Alert Center' }),
            });
            if (version !== revision) return;
            if (!valid(data) || data.id !== id || data.status !== (action === 'resolve' ? 'resolved' : 'acknowledged')) throw new Error('The backend returned an invalid alert.');
            ui.message('alertsMessage', action === 'resolve' ? 'Alert resolved.' : 'Alert acknowledged.');
            await load();
        } catch (error) {
            if (version === revision) ui.message('alertsMessage', error.message);
        } finally {
            pending.delete(id);
        }
    }

    const form = byId('alertFilters');
    const details = byId('alertDetails');
    let filters = new URLSearchParams();
    let selection;
    let listBusy = false;

    function valid(alert) {
        return alert && ['id', 'dataset_id', 'unit_id', 'run_id', 'message'].every(
            name => typeof alert[name] === 'string' && alert[name].length > 0
        ) && !['.', '..'].includes(alert.id) &&
            ['open', 'acknowledged', 'resolved'].includes(alert.status) &&
            ['anomaly', 'rul_low'].includes(alert.alert_type) &&
            ['critical', 'warning', 'high', 'medium', 'low'].includes(alert.severity) &&
            (alert.cycle == null || ui.count(alert.cycle)) && ui.time(alert.created_at) !== '--' &&
            (alert.source_event_id == null || typeof alert.source_event_id === 'string');
    }

    function source(alert) {
        if (alert.alert_type !== 'anomaly' || !alert.source_event_id) return null;
        const link = ui.element('a', 'Source anomaly · ' + alert.source_event_id);
        link.href = 'anomalies.html?' + new URLSearchParams({ event_id: alert.source_event_id });
        return link;
    }

    function closeDetails() {
        selection = null;
        details.hidden = true;
    }

    function mailLabel(entry) {
        const states = new Map([
            ['email_pending', 'Pending'], ['email_claimed', 'Claimed · outcome not recorded'],
            ['email_duplicate', 'Suppressed duplicate'], ['email_no_recipients', 'No eligible recipients'],
            ['email_unconfigured', 'Email not configured'], ['email_reconciled', 'Operator review recorded'],
        ]);
        if (entry.action !== 'email_result') return states.get(entry.action) || 'Unrecognized email record';
        const counts = typeof entry.detail === 'string' &&
            /^accepted=([0-9]{1,10}) failed=([0-9]{1,10}) unknown=([0-9]{1,10})$/.exec(entry.detail);
        if (!counts) return 'Incomplete email record';
        const labels = ['SMTP accepted', 'Failed', 'Unknown outcome'];
        return labels.flatMap((name, i) => Number(counts[i + 1]) ? [name + ' · ' + counts[i + 1]] : [])
            .join(' / ') || 'Incomplete email record';
    }

    function mailSummary(entries) {
        const mail = entries.filter(item => item.action.startsWith('email_'));
        const final = mail.filter(item => ['email_result', 'email_unconfigured', 'email_no_recipients'].includes(item.action));
        const state = final.at(-1) || mail.find(item => item.action === 'email_reconciled')
            || mail.find(item => item.action === 'email_claimed')
            || mail.filter(item => item.action !== 'email_duplicate').at(-1);
        const parts = state ? [mailLabel(state)] : [];
        if (mail.some(item => item.action === 'email_duplicate')) parts.push('Suppressed duplicate');
        if (parts.some(label => label.includes('SMTP accepted'))) parts.push('SMTP acceptance does not confirm inbox delivery.');
        return parts.join(' · ') || 'No email outcome recorded.';
    }

    async function audit(view) {
        const history = byId('auditHistory');
        const more = byId('moreAudit');
        if (view.busy) return;
        view.busy = true;
        more.hidden = true;
        const loading = ui.element('p', 'Loading history…');
        history.append(loading);
        try {
            const data = await ui.request(view.path + '/audit?limit=25&offset=' + view.entries.length);
            if (selection !== view) return;
            if (data.alert_id !== view.id || !Array.isArray(data.audit) || data.audit.length > 25 ||
                !data.audit.every(item => item && typeof item.action === 'string')) {
                throw new Error('The backend returned invalid audit history.');
            }
            view.entries.push(...data.audit);
            for (const item of data.audit) {
                let label = 'Other alert event';
                if (item.action.startsWith('email_')) label = mailLabel(item);
                if (['created', 'acknowledged', 'resolved'].includes(item.action)) {
                    label = item.action[0].toUpperCase() + item.action.slice(1);
                    if (item.user_id) label += ' · User ' + item.user_id;
                    if (item.action !== 'created' && typeof item.detail === 'string' && item.detail) {
                        label += ' · ' + item.detail;
                    }
                }
                history.append(ui.element('p', ui.time(item.timestamp) + ' — ' + label));
            }
            if (!view.entries.length) history.append(ui.element('p', 'No audit records.'));
            more.hidden = data.audit.length < 25 || view.entries.length > 100000;
            byId('mailStatus').textContent = data.audit.length === 25 ?
                'History incomplete. Load remaining records to check email status.' : mailSummary(view.entries);
        } catch (error) {
            if (selection !== view) return;
            history.append(ui.element('p', error.message));
            byId('mailStatus').textContent = 'Email status unavailable.';
        } finally {
            loading.remove();
            view.busy = false;
        }
    }

    async function show(id) {
        if (selection?.id === id) return;
        const view = { id, path: '/api/alerts/' + encodeURIComponent(id), entries: [] };
        selection = view;
        details.hidden = false;
        details.focus();
        const facts = byId('detailFacts');
        facts.textContent = 'Loading alert…';
        byId('mailStatus').textContent = 'Checking records…';
        byId('auditHistory').replaceChildren();
        byId('moreAudit').hidden = true;
        try {
            const alert = await ui.request(view.path);
            if (selection !== view) return;
            if (!valid(alert) || alert.id !== id) throw new Error('The backend returned an invalid alert.');
            const list = ui.element('dl');
            for (const [name, value] of [
                ['Alert ID', id], ['Type', alert.alert_type === 'anomaly' ? 'Anomaly' : 'Low RUL'],
                ['Severity', alert.severity], ['Status', alert.status], ['Dataset', alert.dataset_id],
                ['Engine', alert.unit_id], ['Run', alert.run_id], ['Cycle', alert.cycle],
                ['Created', ui.time(alert.created_at)], ['Acknowledged', ui.time(alert.acknowledged_at)],
                ['Acknowledged by', alert.acknowledged_by], ['Resolved', ui.time(alert.resolved_at)],
            ]) {
                const group = ui.element('div');
                group.append(ui.element('dt', name), ui.element('dd', value));
                list.append(group);
            }
            facts.replaceChildren(list, ui.element('p', alert.message));
            const link = source(alert);
            if (link) facts.append(link);
            await audit(view);
        } catch (error) {
            if (selection !== view) return;
            facts.textContent = error.message;
            byId('mailStatus').textContent = 'Email status unavailable.';
            selection = null;
        }
    }

    function alertRow(alert) {
        const actions = ui.element('div');
        actions.className = 'alert-actions';
        actions.append(ui.button('Details', () => show(alert.id)));
        if (alert.status === 'open' && ['admin', 'maintenance_engineer'].includes(role)) {
            actions.append(ui.button('Acknowledge', () => changeAlert(alert.id, 'acknowledge')));
        }
        if (alert.status !== 'resolved' && role === 'admin') {
            actions.append(ui.button('Resolve', () => changeAlert(alert.id, 'resolve')));
        }
        const description = ui.element('div');
        description.append(ui.element('strong', alert.alert_type === 'anomaly' ? 'Anomaly' : 'Low RUL'),
            ui.element('small', alert.id), ui.element('div', alert.message));
        const link = source(alert);
        if (link) description.append(link);
        const engine = ui.element('div', alert.dataset_id + ' / ' + alert.unit_id);
        engine.append(ui.element('small', 'Run ' + alert.run_id), ui.element('small', 'Cycle ' + (alert.cycle ?? '–')));
        return ui.row([description, ui.badge(alert.severity), engine, ui.badge(alert.status),
            ui.time(alert.created_at), actions]);
    }

    async function loadSummary(version) {
        const fields = [
            ['openCount', 'status=open'], ['ackCount', 'status=acknowledged'],
            ['resolvedCount', 'status=resolved'], ['criticalCount', 'status=open&severity=critical'],
        ];
        await Promise.all(fields.map(async ([id, filter]) => {
            byId(id).textContent = '–';
            try {
                const data = await ui.request('/api/alerts?limit=1&' + filter);
                if (!ui.count(data.total)) throw new Error('Invalid alert total.');
                if (version === revision) byId(id).textContent = data.total;
            } catch {
                if (version === revision) ui.message('alertsSummaryError', 'Some alert totals are unavailable.');
            }
        }));
    }

    async function load() {
        const version = ++revision;
        closeDetails();
        listBusy = true;
        const body = byId('alertsBody');
        ui.message('alertsError', '');
        ui.message('alertsSummaryError', '');
        ui.state(body, 6, 'Loading alerts…');
        byId('alertsPageInfo').textContent = 'Loading…';
        byId('prevPageBtn').disabled = byId('nextPageBtn').disabled = true;
        const params = new URLSearchParams(filters);
        params.set('limit', size);
        params.set('offset', offset);
        const summary = loadSummary(version);
        try {
            const data = await ui.request('/api/alerts?' + params);
            if (version !== revision) return;
            const rows = ui.page(data, 'alerts', 'id');
            if (rows.length > size || rows.length > data.total || !rows.every(valid) ||
                (data.offset !== undefined && data.offset !== offset) ||
                (data.limit !== undefined && data.limit !== size)) {
                throw new Error('The backend returned invalid alerts.');
            }
            if (version !== revision) return;
            if (offset > 0 && offset >= data.total) {
                offset = Math.max(0, Math.ceil(data.total / size) - 1) * size;
                return load();
            }
            if (rows.length) body.replaceChildren(...rows.map(alertRow));
            else ui.state(body, 6, 'No alerts match these filters.');
            byId('alertsPageInfo').textContent = data.total + ' total · Page ' +
                (offset / size + 1) + ' of ' + Math.max(1, Math.ceil(data.total / size));
            byId('prevPageBtn').disabled = offset === 0;
            byId('nextPageBtn').disabled = offset + size >= data.total || offset + size > 100000;
        } catch (error) {
            if (version !== revision) return;
            ui.message('alertsError', error.message);
            ui.state(body, 6, 'Alert history is unavailable.');
            byId('alertsPageInfo').textContent = '–';
        } finally {
            if (version === revision) listBusy = false;
            await summary;
        }
    }

    document.addEventListener('DOMContentLoaded', async () => {
        function apply(reset = false) {
            const next = new URLSearchParams();
            if (!reset) {
                if (!form.reportValidity()) return;
                for (const [key, value] of new FormData(form)) if (value) next.set(key, value);
            }
            if (listBusy && offset === 0 && String(next) === String(filters)) return;
            offset = 0;
            filters = next;
            ui.message('alertsMessage', '');
            load();
        }
        form.addEventListener('submit', event => { event.preventDefault(); apply(); });
        form.addEventListener('reset', () => apply(true));
        for (const select of form.querySelectorAll('select')) select.addEventListener('change', () => apply());
        byId('closeDetails').addEventListener('click', closeDetails);
        byId('moreAudit').addEventListener('click', () => { if (selection) audit(selection); });
        byId('refreshAlertsBtn').addEventListener('click', () => {
            if (!listBusy) {
                ui.message('alertsMessage', '');
                load();
            }
        });
        byId('prevPageBtn').addEventListener('click', () => { offset -= size; load(); });
        byId('nextPageBtn').addEventListener('click', () => { offset += size; load(); });
        try {
            role = (await ui.account()).role;
            await load();
        } catch (error) {
            ui.message('alertsError', error.message);
            ui.state(byId('alertsBody'), 6, 'Alert history is unavailable.');
        }
    });
})();