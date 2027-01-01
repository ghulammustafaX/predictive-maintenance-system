(() => {
    const byId = id => document.getElementById(id);

    function element(tag, text) {
        const node = document.createElement(tag);
        if (text !== undefined) node.textContent = String(text ?? '--');
        return node;
    }

    async function request(path, options = {}, timeout = 15000) {
        const controller = new AbortController();
        let timer;
        try {
            const deadline = new Promise((_, reject) => {
                timer = setTimeout(() => {
                    reject(new Error('The request timed out. Try again.'));
                    controller.abort();
                }, timeout);
            });
            const load = async () => {
                let response;
                try {
                    response = await Auth.authedFetch(path, { ...options, signal: controller.signal });
                } catch (error) {
                    if (error.message === 'Session expired') throw new Error('Your session expired. Sign in again.');
                    throw new Error('The backend is unavailable. Try again.');
                }
                if (response.status === 401) throw new Error('Your session expired. Sign in again.');
                if (response.status === 403) throw new Error('You do not have permission for this action.');
                if (response.status === 404) throw new Error('The requested record was not found.');
                if (response.status === 409) throw new Error('The record changed. Refresh and try again.');
                if (!response.ok) throw new Error('The backend could not complete the request. Try again.');
                let data;
                try {
                    data = await response.json();
                } catch {
                    throw new Error('The backend returned an invalid response.');
                }
                if (!data || typeof data !== 'object' || Array.isArray(data)) {
                    throw new Error('The backend returned an invalid response.');
                }
                return data;
            };
            return await Promise.race([load(), deadline]);
        } finally {
            clearTimeout(timer);
        }
    }

    function count(value) {
        return Number.isSafeInteger(value) && value >= 0;
    }

    function page(data, key, idKey) {
        if (!count(data.total) || !Array.isArray(data[key]) ||
            !data[key].every(item => item && typeof item[idKey] === 'string' && item[idKey])) {
            throw new Error('The backend returned an invalid response.');
        }
        return [...new Map(data[key].map(row => [row[idKey], row])).values()];
    }

    function state(body, columns, message) {
        const row = element('tr');
        const cell = element('td', message);
        cell.colSpan = columns;
        cell.className = 'soft';
        cell.style.cssText = 'text-align:center;padding:28px;';
        row.append(cell);
        body.replaceChildren(row);
    }

    function time(value) {
        if (typeof value !== 'string' || !value) return '--';
        const date = new Date(/(?:Z|[+-]\d{2}:\d{2})$/i.test(value) ? value : value + 'Z');
        return Number.isFinite(date.getTime()) ? date.toLocaleString() : '--';
    }

    const colors = new Map([
        ['critical', '#c00'], ['high', '#c60'], ['medium', '#880'], ['low', '#369'],
        ['warning', '#880'], ['open', '#c00'], ['acknowledged', '#880'], ['resolved', '#060'],
    ]);

    function badge(value) {
        const node = element('span', String(value ?? '--').toUpperCase());
        node.style.cssText = 'padding:3px 10px;border-radius:12px;font-size:0.78rem;font-weight:600;border:1px solid currentColor;';
        node.style.color = colors.get(value) || 'inherit';
        return node;
    }

    function button(label, handler) {
        const node = element('button', label);
        node.type = 'button';
        node.className = 'btn-refresh';
        node.addEventListener('click', async () => {
            if (node.disabled) return;
            node.disabled = true;
            try {
                await handler();
            } finally {
                node.disabled = false;
            }
        });
        return node;
    }

    function row(values) {
        const tr = element('tr');
        for (const value of values) {
            const cell = element('td');
            if (value instanceof Node) cell.append(value);
            else cell.textContent = String(value ?? '--');
            tr.append(cell);
        }
        return tr;
    }

    async function account() {
        const user = await request('/api/auth/me');
        if (typeof user.role !== 'string' || typeof user.full_name !== 'string') {
            throw new Error('The backend returned an invalid account response.');
        }
        const name = element('strong', user.full_name);
        const role = element('small', user.role.replaceAll('_', ' '));
        role.style.display = 'block';
        const avatar = element('span', user.full_name.trim().split(/\s+/).slice(0, 2)
            .map(part => part.charAt(0).toUpperCase()).join('') || '?');
        avatar.className = 'account-avatar';
        avatar.setAttribute('aria-hidden', 'true');
        const profile = element('div');
        profile.className = 'profile-trigger';
        profile.style.cursor = 'default';
        const label = element('span');
        label.className = 'account-chip';
        label.append(name, role);
        profile.append(avatar, label);
        byId('pms-account-strip').replaceChildren(profile);
        if (user.role === 'admin') byId('navUsers').style.display = '';
        return user;
    }

    function message(id, text) {
        const box = byId(id);
        box.textContent = text;
        box.style.display = text ? 'block' : 'none';
    }

    window.Module07Dashboard = { byId, element, request, page, count, state, time, badge, button, row, account, message };
})();