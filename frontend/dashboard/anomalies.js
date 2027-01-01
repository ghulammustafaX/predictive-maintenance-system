(() => {
    const ui = window.Module07Dashboard;
    const { byId } = ui;
    const size = 25;
    const status = 'anomStatusMessage';
    const filters = {
        dataset_id: 'anomDataset', unit_id: 'anomUnit', run_id: 'anomRun',
        severity: 'anomSeverity', detection_method: 'anomMethod', status: 'anomStatus',
    };
    const cards = { critical: 'anomCritical', high: 'anomHigh', medium: 'anomMedium', low: 'anomLow' };
    let offset = 0;
    let revision = 0;
    let detailRevision = 0;
    let canWrite = false;
    const pendingPromotions = new Set();

    function query(keys = Object.keys(filters)) {
        const params = new URLSearchParams();
        for (const key of keys) {
            const value = byId(filters[key]).value.trim();
            if (value) params.set(key, value);
        }
        return params;
    }

    function metrics(total, counts = {}) {
        byId('anomTotal').textContent = total;
        for (const [level, id] of Object.entries(cards)) byId(id).textContent = counts[level] ?? '–';
    }

    const number = value => Number.isFinite(value) ? value.toFixed(4) : '–';

    function validEvent(event) {
        return ['event_id', 'dataset_id', 'unit_id', 'run_id', 'sensor', 'severity',
            'detection_method', 'timestamp', 'status'].every(key => typeof event[key] === 'string') &&
            Number.isInteger(event.cycle) && Number.isFinite(event.observed_value) && Number.isFinite(event.score);
    }

    async function showEvent(id) {
        const version = ++detailRevision;
        const detail = byId('anomDetail');
        detail.textContent = 'Loading anomaly details…';
        try {
            const event = await ui.request('/api/anomalies/' + encodeURIComponent(id));
            if (event.event_id !== id || !validEvent(event)) throw new Error('The backend returned an invalid anomaly.');
            if (version !== detailRevision) return;
            detail.replaceChildren(ui.element('strong', 'Anomaly ' + id));
            const fields = [
                ['Dataset', event.dataset_id], ['Engine', event.unit_id], ['Run', event.run_id],
                ['Cycle', event.cycle], ['Sensor', event.sensor], ['Method', event.detection_method],
                ['Observed', number(event.observed_value)], ['Score', number(event.score)],
                ['Severity', event.severity], ['Detected', ui.time(event.timestamp)], ['Status', event.status],
            ];
            const list = ui.element('dl');
            for (const [label, value] of fields) list.append(ui.element('dt', label), ui.element('dd', value));
            detail.append(list, ui.button('Close details', () => {
                detailRevision++;
                detail.replaceChildren();
            }));
        } catch (error) {
            if (version === detailRevision) detail.textContent = error.message;
        }
    }

    async function promote(id) {
        if (!canWrite || pendingPromotions.has(id)) return;
        pendingPromotions.add(id);
        try {
            const data = await ui.request('/api/alerts/from-anomaly/' + encodeURIComponent(id), { method: 'POST' });
            if (typeof data.triggered !== 'boolean') throw new Error('The backend returned an invalid promotion result.');
            ui.message(status, data.triggered ? 'Alert created. Open Alert Center to manage it.' : data.message || 'No new alert.');
        } catch (error) {
            ui.message(status, error.message);
        } finally {
            pendingPromotions.delete(id);
        }
    }

    function eventRow(event) {
        const actions = ui.element('div');
        actions.append(ui.button('Details', () => showEvent(event.event_id)));
        if (canWrite && ['low', 'medium'].includes(event.severity)) {
            actions.append(ui.button('Create alert', () => promote(event.event_id)));
        }
        return ui.row([
            ui.badge(event.severity), event.sensor, event.detection_method,
            event.dataset_id, event.unit_id, event.run_id, event.cycle, number(event.observed_value),
            number(event.score), ui.time(event.timestamp), ui.badge(event.status), actions,
        ]);
    }

    async function load() {
        const version = ++revision;
        const body = byId('anomalyBody');
        ui.message('anomError', '');
        ui.state(body, 12, 'Loading anomalies…');
        metrics('–');
        byId('anomPageInfo').textContent = 'Loading…';
        byId('anomPrev').disabled = byId('anomNext').disabled = true;
        const params = query();
        params.set('limit', size);
        params.set('offset', offset);
        try {
            if (!params.has('unit_id')) throw new Error('Enter an engine unit to view its anomaly history.');
            const data = await ui.request('/api/anomalies?' + params);
            const rows = ui.page(data, 'anomalies', 'event_id');
            if (!rows.every(validEvent)) throw new Error('The backend returned invalid anomalies.');
            if (!Object.keys(cards).every(level => ui.count(data.severity_counts?.[level]))) {
                throw new Error('The backend returned invalid anomaly statistics.');
            }
            if (version !== revision) return;
            if (offset > 0 && offset >= data.total) {
                offset = Math.max(0, Math.ceil(data.total / size) - 1) * size;
                return load();
            }
            if (rows.length) body.replaceChildren(...rows.map(eventRow));
            else ui.state(body, 12, 'No anomalies match these filters.');
            metrics(data.total, data.severity_counts);
            byId('anomPageInfo').textContent = data.total + ' total · Page ' +
                (offset / size + 1) + ' of ' + Math.max(1, Math.ceil(data.total / size));
            byId('anomPrev').disabled = offset === 0;
            byId('anomNext').disabled = offset + size >= data.total;
        } catch (error) {
            if (version !== revision) return;
            ui.message('anomError', error.message);
            ui.state(body, 12, 'Anomaly history is unavailable.');
            byId('anomPageInfo').textContent = '–';
        }
    }

    async function runDetection() {
        if (!canWrite) return;
        const params = query(['dataset_id', 'unit_id', 'run_id']);
        if (!params.has('run_id') || !params.has('unit_id')) {
            ui.message(status, 'Enter an engine unit and run ID to start detection.');
            return;
        }
        const btn = byId('runDetectionBtn');
        if (btn.disabled) return;
        btn.disabled = true;
        ui.message(status, 'Running detection…');
        try {
            const data = await ui.request('/api/anomalies/detect?' + params, { method: 'POST' }, 30000);
            if (!ui.count(data.new_events)) throw new Error('The backend returned an invalid detection result.');
            ui.message(status, (data.message || 'Detection complete.') + ' ' +
                (data.suppressed_events ?? 0) + ' suppressed · ' + (data.conflicting_events ?? 0) +
                ' conflicts · ' + (data.alerts_created ?? 0) + ' alerts created.');
            const details = byId('anomSuppression');
            details.replaceChildren();
            if (Array.isArray(data.suppressed) && data.suppressed.length) {
                const list = ui.element('ul');
                for (const event of data.suppressed.filter(Boolean).slice(0, 50)) {
                    list.append(ui.element('li', [event.severity, event.sensor, event.detection_method,
                        'cycle ' + event.cycle, event.reason].join(' · ')));
                }
                details.append(ui.element('strong', 'Suppression details (up to 50)'), list);
            }
            offset = 0;
            await load();
        } catch (error) {
            ui.message(status, error.message);
        } finally {
            btn.disabled = false;
        }
    }

    document.addEventListener('DOMContentLoaded', async () => {
        const resetPage = () => {
            offset = 0;
            return load();
        };
        for (const id of Object.values(filters)) byId(id).addEventListener('change', resetPage);
        byId('anomRefresh').addEventListener('click', load);
        byId('anomReset').addEventListener('click', () => {
            byId('anomDataset').value = 'FD001';
            byId('anomUnit').value = '1';
            for (const key of ['run_id', 'severity', 'detection_method', 'status']) byId(filters[key]).value = '';
            resetPage();
        });
        byId('anomPrev').addEventListener('click', () => { offset -= size; load(); });
        byId('anomNext').addEventListener('click', () => { offset += size; load(); });
        byId('runDetectionBtn').addEventListener('click', runDetection);
        try {
            const user = await ui.account();
            canWrite = ['admin', 'maintenance_engineer'].includes(user.role);
            byId('runDetectionBtn').disabled = !canWrite;
            if (!canWrite) byId('anomHint').textContent = 'Your role can browse anomaly history.';
            const id = new URLSearchParams(window.location.search).get('event_id');
            if (id) showEvent(id);
            await load();
        } catch (error) {
            ui.message('anomError', error.message);
            ui.state(byId('anomalyBody'), 12, 'Anomaly history is unavailable.');
        }
    });
})();