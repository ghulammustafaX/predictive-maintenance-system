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
        pending.add(id);
        try {
            const data = await ui.request('/api/alerts/' + encodeURIComponent(id) + '/' + action, {
                method: 'POST', headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify({ note: action === 'resolve' ? 'Resolved via Alert Center' : 'Acknowledged via Alert Center' }),
            });
            if (data.id !== id) throw new Error('The backend returned an invalid alert.');
            ui.message('alertsMessage', action === 'resolve' ? 'Alert resolved.' : 'Alert acknowledged.');
            await load();
        } catch (error) {
            ui.message('alertsMessage', error.message);
        } finally {
            pending.delete(id);
        }
    }

    function alertRow(alert) {
        const actions = ui.element('div');
        if (alert.status === 'open' && ['admin', 'maintenance_engineer'].includes(role)) {
            actions.append(ui.button('Acknowledge', () => changeAlert(alert.id, 'acknowledge')));
        }
        if (alert.status !== 'resolved' && role === 'admin') {
            actions.append(ui.button('Resolve', () => changeAlert(alert.id, 'resolve')));
        }
        let source = '–';
        if (typeof alert.source_event_id === 'string' && alert.source_event_id) {
            source = ui.element('a', alert.source_event_id);
            source.href = 'anomalies.html?' + new URLSearchParams({ event_id: alert.source_event_id });
        }
        return ui.row([
            ui.badge(alert.severity), alert.alert_type === 'rul_low' ? 'Low RUL' :
                alert.alert_type === 'anomaly' ? 'Anomaly' : alert.alert_type,
            source, alert.dataset_id + ' / ' + alert.unit_id, alert.run_id, alert.cycle,
            alert.message, ui.badge(alert.status), ui.time(alert.created_at),
            ui.time(alert.acknowledged_at), ui.time(alert.resolved_at), actions,
        ]);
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
        const body = byId('alertsBody');
        ui.message('alertsError', '');
        ui.message('alertsSummaryError', '');
        ui.state(body, 12, 'Loading alerts…');
        byId('alertsPageInfo').textContent = 'Loading…';
        byId('prevPageBtn').disabled = byId('nextPageBtn').disabled = true;
        const params = new URLSearchParams({ limit: size, offset });
        for (const filter of ['status', 'severity']) {
            const value = byId(filter + 'Filter').value;
            if (value) params.set(filter, value);
        }
        const summary = loadSummary(version);
        try {
            const data = await ui.request('/api/alerts?' + params);
            const rows = ui.page(data, 'alerts', 'id');
            const fields = ['alert_type', 'severity', 'status', 'dataset_id', 'unit_id', 'run_id', 'message'];
            if (!rows.every(alert => fields.every(field => typeof alert[field] === 'string'))) {
                throw new Error('The backend returned invalid alerts.');
            }
            if (version !== revision) return;
            if (offset > 0 && offset >= data.total) {
                offset = Math.max(0, Math.ceil(data.total / size) - 1) * size;
                return load();
            }
            if (rows.length) body.replaceChildren(...rows.map(alertRow));
            else ui.state(body, 12, 'No alerts match these filters.');
            byId('alertsPageInfo').textContent = data.total + ' total · Page ' +
                (offset / size + 1) + ' of ' + Math.max(1, Math.ceil(data.total / size));
            byId('prevPageBtn').disabled = offset === 0;
            byId('nextPageBtn').disabled = offset + size >= data.total;
        } catch (error) {
            if (version !== revision) return;
            ui.message('alertsError', error.message);
            ui.state(body, 12, 'Alert history is unavailable.');
            byId('alertsPageInfo').textContent = '–';
        } finally {
            await summary;
        }
    }

    document.addEventListener('DOMContentLoaded', async () => {
        byId('refreshAlertsBtn').addEventListener('click', load);
        for (const id of ['statusFilter', 'severityFilter']) {
            byId(id).addEventListener('change', () => { offset = 0; load(); });
        }
        byId('prevPageBtn').addEventListener('click', () => { offset -= size; load(); });
        byId('nextPageBtn').addEventListener('click', () => { offset += size; load(); });
        try {
            role = (await ui.account()).role;
            await load();
        } catch (error) {
            ui.message('alertsError', error.message);
            ui.state(byId('alertsBody'), 12, 'Alert history is unavailable.');
        }
    });
})();