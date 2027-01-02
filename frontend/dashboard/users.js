/**
 * Module 8 — User Management
 * Admin-only page: list users, change roles, view role-change audit log.
 *
 * Security model:
 *   - Backend enforces require_role(ADMIN) on both GET /api/auth/users
 *     and PATCH /api/auth/users/{id}/role.
 *   - This page shows an access-denied banner for any non-admin role;
 *     it does NOT expose user data before the API confirms admin access.
 *   - Role changes go server-side; a stale JWT cannot bypass DB checks.
 */

const ROLES = ['viewer', 'floor_operator', 'maintenance_engineer', 'admin'];
const ROLE_LABELS = {
    admin: 'Admin',
    maintenance_engineer: 'Maintenance Engineer',
    floor_operator: 'Floor Operator',
    viewer: 'Viewer',
};
const ROLE_COLORS = {
    admin:                { bg: 'rgba(200,0,0,0.10)',   fg: '#a00' },
    maintenance_engineer: { bg: 'rgba(0,120,180,0.10)', fg: '#066' },
    floor_operator:       { bg: 'rgba(140,80,180,0.10)',fg: '#636' },
    viewer:               { bg: 'rgba(100,100,100,0.10)',fg: '#555' },
};

let currentUser = null;

// ---------- helpers ----------------------------------------------------------

function roleBadge(role) {
    const c = Object.hasOwn(ROLE_COLORS, role) ? ROLE_COLORS[role] : ROLE_COLORS.viewer;
    return `<span style="padding:2px 10px;border-radius:12px;font-size:0.76rem;font-weight:600;` +
           `background:${c.bg};color:${c.fg};">${escapeAuthHtml(Object.hasOwn(ROLE_LABELS, role) ? ROLE_LABELS[role] : role)}</span>`;
}

function statusDot(active, verified) {
    const color = active ? (verified ? '#060' : '#880') : '#c00';
    const state = active ? 'Active' : 'Disabled';
    const verification = verified ? 'Verified' : 'Unverified';
    return '<span style="color:' + color + ';font-size:.8rem">● ' + state + ' · ' + verification + '</span>';
}


function formatTs(iso) {
    if (typeof iso !== 'string' || !iso.trim()) return '--';
    const value = iso.trim();
    const date = new Date(/(?:Z|[+-]\d{2}:\d{2})$/i.test(value) ? value : value + 'Z');
    if (!Number.isFinite(date.getTime())) return '--';
    return date.toLocaleString('en-GB', { year:'numeric', month:'2-digit', day:'2-digit', hour:'2-digit', minute:'2-digit' });
}

function toast(msg, ok = true) {
    const el = document.getElementById('toastMsg');
    el.textContent = msg;
    el.style.display = 'block';
    el.style.background = ok ? 'rgba(0,140,0,0.10)' : 'rgba(200,0,0,0.10)';
    el.style.color = ok ? '#060' : '#c00';
    el.style.border = `1px solid ${ok ? '#080' : '#c44'}`;
    clearTimeout(el._t);
    el._t = setTimeout(() => { el.style.display = 'none'; }, 4000);
}

// ---------- sidebar nav (injected so Admin link only shows for admins) --------

function buildNav(role) {
    const isAdmin = role === 'admin';
    const adminLink = isAdmin
        ? `<a href="users.html" class="nav-item active" aria-current="page">
               <svg class="nav-icon" viewBox="0 0 24 24" aria-hidden="true">
                   <path d="M17 21v-2a4 4 0 0 0-4-4H5a4 4 0 0 0-4 4v2"/>
                   <circle cx="9" cy="7" r="4"/>
                   <path d="M23 21v-2a4 4 0 0 0-3-3.87M16 3.13a4 4 0 0 1 0 7.75"/>
               </svg>
               <span>Users</span>
           </a>`
        : '';

    document.getElementById('sidebarNav').innerHTML = `
        <a href="index.html" class="nav-item">
            <svg class="nav-icon" viewBox="0 0 24 24" aria-hidden="true">
                <rect x="3" y="3" width="7" height="9" rx="1"/>
                <rect x="14" y="3" width="7" height="5" rx="1"/>
                <rect x="14" y="12" width="7" height="9" rx="1"/>
                <rect x="3" y="16" width="7" height="5" rx="1"/>
            </svg>
            <span>Dashboard</span>
        </a>
        <a href="alerts.html" class="nav-item">
            <svg class="nav-icon" viewBox="0 0 24 24" aria-hidden="true">
                <path d="M18 8A6 6 0 0 0 6 8c0 7-3 9-3 9h18s-3-2-3-9"/>
                <path d="M13.73 21a2 2 0 0 1-3.46 0"/>
            </svg>
            <span>Alerts</span>
        </a>
        <a href="anomalies.html" class="nav-item">
            <svg class="nav-icon" viewBox="0 0 24 24" aria-hidden="true">
                <polyline points="22 12 18 12 15 21 9 3 6 12 2 12"/>
            </svg>
            <span>Anomalies</span>
        </a>
        <a href="#" class="nav-item disabled" aria-disabled="true">
            <svg class="nav-icon" viewBox="0 0 24 24" aria-hidden="true">
                <line x1="18" y1="20" x2="18" y2="10"/>
                <line x1="12" y1="20" x2="12" y2="4"/>
                <line x1="6"  y1="20" x2="6"  y2="14"/>
            </svg>
            <span>Analytics</span>
        </a>
        ${adminLink}
    `;
}

// ---------- sidebar account strip --------------------------------------------

function buildAccountStrip(user) {
    const initials = (user.full_name || '?').split(' ').filter(Boolean)
        .slice(0, 2).map(p => p[0].toUpperCase()).join('');
    const el = document.getElementById('pms-account-strip');
    if (!el) return;
    el.innerHTML = `
        <div style="display:flex;align-items:center;gap:8px;padding:4px 0;">
            <div style="width:32px;height:32px;border-radius:50%;background:var(--accent,#2563eb);
                        color:#fff;display:flex;align-items:center;justify-content:center;
                        font-size:0.8rem;font-weight:600;flex-shrink:0;">${escapeAuthHtml(initials)}</div>
            <div style="text-align:left;line-height:1.3;min-width:0;">
                <strong style="display:block;font-size:0.82rem;white-space:nowrap;overflow:hidden;text-overflow:ellipsis;">${escapeAuthHtml(user.full_name)}</strong>
                <small style="display:block;font-size:0.72rem;opacity:0.7;">${escapeAuthHtml((user.role || "").replaceAll("_", " "))}</small>
            </div>
        </div>`;
}

// ---------- bounded directory and audit pages ---------------------------------

const PAGE_SIZE = 25;
const saving = new Set();
const pages = {
    users: {offset: 0, sequence: 0},
    audit: {offset: 0, sequence: 0},
};
let canAdmin = false;

function showDenied() {
    canAdmin = false;
    pages.users.sequence++;
    pages.audit.sequence++;
    document.getElementById('accessDenied').style.display = '';
    document.getElementById('usersSection').style.display = 'none';
    document.getElementById('refreshUsersBtn').disabled = true;
    document.getElementById('usersBody').replaceChildren();
    document.getElementById('auditBody').replaceChildren();
}

function tableMessage(body, columns, message) {
    const row = document.createElement('tr');
    const cell = document.createElement('td');
    cell.colSpan = columns;
    cell.className = 'soft';
    cell.style.cssText = 'text-align:center;padding:28px';
    cell.textContent = message;
    row.append(cell);
    body.replaceChildren(row);
}

function pageControls(name, hasMore, count) {
    const {offset} = pages[name];
    document.getElementById(name + 'Prev').disabled = offset === 0;
    document.getElementById(name + 'Next').disabled = !hasMore;
    document.getElementById(name + 'Page').textContent = count ?
        'Page ' + (offset / PAGE_SIZE + 1) : 'No results';
}

function setFilters(params, mapping) {
    for (const [key, id] of Object.entries(mapping)) {
        const value = document.getElementById(id).value.trim();
        if (value) params.set(key, value);
    }
}

function renderUsers(tbody, users) {
    tbody.innerHTML = users.map(user => {
        const id = escapeAuthHtml(user.id);
        const canEdit = user.id !== currentUser.id;
        const disabled = saving.has(user.id) ? ' disabled' : '';
        const options = ROLES.map(role => '<option value="' + role + '"' +
            (role === user.role ? ' selected' : '') + '>' + ROLE_LABELS[role] + '</option>').join('');
        const select = canEdit ? '<select class="role-select" aria-label="New role"' + disabled + '>' + options + '</select>'
            : '<em class="soft">Cannot change own role</em>';
        const button = canEdit ? '<button type="button" class="btn-refresh save-role-btn" data-uid="' + id +
            '" data-role="' + escapeAuthHtml(user.role) + '"' + disabled + '>Save</button>' : '';
        return '<tr><td>' + escapeAuthHtml(user.full_name) + '</td><td>' + escapeAuthHtml(user.email) +
            '</td><td>' + roleBadge(user.role) + '</td><td>' + statusDot(user.is_active, user.is_verified) +
            '</td><td>' + escapeAuthHtml((user.auth_provider || '').replaceAll('_', ' ')) + '</td><td>' +
            escapeAuthHtml(formatTs(user.created_at)) + '</td><td>' + select + '</td><td>' + button + '</td></tr>';
    }).join('');
}

function renderAudits(tbody, entries) {
    tbody.innerHTML = entries.map(item => '<tr><td>' + escapeAuthHtml(formatTs(item.timestamp)) + '</td><td>' +
        escapeAuthHtml(item.actor_email || item.actor_user_id || '—') + '</td><td>' +
        escapeAuthHtml(item.target_user_id || '—') + '</td><td>' + escapeAuthHtml(item.event) + '</td><td>' +
        escapeAuthHtml(item.detail || '—') + '</td></tr>').join('');
}

async function loadPage(name) {
    if (!canAdmin) return;
    const page = pages[name];
    const sequence = ++page.sequence;
    const users = name === 'users';
    const body = document.getElementById(users ? 'usersBody' : 'auditBody');
    const cols = users ? 8 : 5;
    tableMessage(body, cols, users ? 'Loading users…' : 'Loading audit events…');
    document.getElementById(name + 'Prev').disabled = true;
    document.getElementById(name + 'Next').disabled = true;
    if (users) document.getElementById('userCount').textContent = 'Loading…';
    const params = new URLSearchParams({limit: PAGE_SIZE, offset: page.offset});
    setFilters(params, users ? {
        q: 'userSearch', role: 'userRoleFilter', is_active: 'userActiveFilter',
        is_verified: 'userVerifiedFilter', auth_provider: 'userProviderFilter',
    } : {event: 'auditEventFilter', actor_user_id: 'auditActorFilter'});

    try {
        const response = await Auth.authedFetch('/api/auth/' + name + '?' + params);
        if (sequence !== page.sequence || !canAdmin) return;
        if (response.status === 403) {
            showDenied();
            return;
        }
        if (!response.ok) throw authFailure(response);
        const rows = await response.json();
        if (sequence !== page.sequence || !canAdmin) return;
        if (!Array.isArray(rows)) throw new Error('Invalid list response.');
        if (!rows.length && page.offset > 0) {
            page.offset = Math.max(0, page.offset - PAGE_SIZE);
            return loadPage(name);
        }
        pageControls(name, response.headers.get('X-Has-More') === 'true', rows.length);
        if (users) document.getElementById('userCount').textContent = rows.length + ' on this page';
        if (!rows.length) tableMessage(body, cols, users ? 'No matching users.' : 'No matching audit events.');
        else if (users) renderUsers(body, rows);
        else renderAudits(body, rows);
    } catch (error) {
        if (sequence !== page.sequence || !canAdmin) return;
        if (error.status === 429) toast(error.message, false);
        tableMessage(body, cols, users ? 'User directory unavailable. Try Refresh.' : 'Audit log unavailable. Try Refresh.');
        pageControls(name, false, 0);
        if (users) document.getElementById('userCount').textContent = 'Unavailable';
    }
}

async function saveRole(button) {
    const userId = button.dataset.uid;
    const oldRole = button.dataset.role;
    const select = button.closest('tr').querySelector('.role-select');
    if (!canAdmin || saving.has(userId) || !select) return;
    const newRole = select.value;
    if (newRole === oldRole) {
        toast('Role unchanged.');
        return;
    }
    if (!confirm('Change role from ' + ROLE_LABELS[oldRole] + ' to ' + ROLE_LABELS[newRole] + '?')) return;

    saving.add(userId);
    button.disabled = select.disabled = true;
    try {
        const response = await Auth.authedFetch('/api/auth/users/' + encodeURIComponent(userId) + '/role', {
            method: 'PATCH',
            headers: {'Content-Type': 'application/json'},
            body: JSON.stringify({role: newRole}),
        });
        if (response.status === 403) {
            showDenied();
            return;
        }
        if (!response.ok) {
            toast(response.status === 400 ? 'Role change rejected. Check the account and administrator requirements.' : authFailure(response).message, false);
            return;
        }
        toast('Role updated. Audit entry recorded.');
        await Promise.all([loadPage('users'), loadPage('audit')]);
    } catch {
        toast('Could not update role. Refresh to verify the current state.', false);
    } finally {
        saving.delete(userId);
        for (const control of document.querySelectorAll('.save-role-btn')) {
            if (control.dataset.uid !== userId) continue;
            control.disabled = false;
            control.closest('tr').querySelector('.role-select').disabled = false;
        }
    }
}

function wirePage(name) {
    const page = pages[name];
    document.getElementById(name + 'Filters').addEventListener('submit', event => {
        event.preventDefault();
        page.offset = 0;
        loadPage(name);
    });
    document.getElementById(name + 'Prev').addEventListener('click', () => {
        page.offset -= PAGE_SIZE;
        loadPage(name);
    });
    document.getElementById(name + 'Next').addEventListener('click', () => {
        page.offset += PAGE_SIZE;
        loadPage(name);
    });
}

document.addEventListener('DOMContentLoaded', async () => {
    try {
        currentUser = await Auth.fetchMe();
    } catch {
        toast('Could not verify your account. Reload to try again.', false);
        return;
    }
    if (!currentUser) {
        toast('Could not verify your account. Reload to try again.', false);
        return;
    }
    buildNav(currentUser.role);
    buildAccountStrip(currentUser);
    if (currentUser.role !== 'admin') {
        showDenied();
        return;
    }
    canAdmin = true;
    document.getElementById('usersSection').style.display = '';
    const refresh = document.getElementById('refreshUsersBtn');
    refresh.disabled = false;
    refresh.addEventListener('click', () => Promise.all([loadPage('users'), loadPage('audit')]));
    document.getElementById('refreshAuditBtn').addEventListener('click', () => loadPage('audit'));
    document.getElementById('usersBody').addEventListener('click', event => {
        const button = event.target.closest('.save-role-btn');
        if (button) saveRole(button);
    });
    wirePage('users');
    wirePage('audit');
    await Promise.all([loadPage('users'), loadPage('audit')]);
});