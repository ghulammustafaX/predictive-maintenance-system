/**
 * Module 8 — Authentication & RBAC
 * Shared frontend helper: token storage, API calls, route guards.
 * Included by every auth page AND by index.html (the main dashboard)
 * so the dashboard itself becomes "Role-Aware" / protected.
 */
(function() {
  // Legacy split tokens have no generation to protect against stale refreshes.
  // Retire them without disturbing current sessions shared between tabs.
  localStorage.removeItem('pms_access_token');
  localStorage.removeItem('pms_refresh_token');
  const savedTheme = localStorage.getItem('pms_theme') || (window.matchMedia('(prefers-color-scheme: dark)').matches ? 'dark' : 'light');
  document.documentElement.setAttribute('data-theme', savedTheme);
  
  // Favicon automatically switches based on browser's prefers-color-scheme
  // No manual switching needed - handled by media attribute in HTML
})();

const developmentHost = ['localhost', '127.0.0.1', '[::1]'].includes(window.location.hostname) ||
  window.location.protocol === 'file:';
const loopbackApi = 'http://127.0.0.1:8000';
const configuredApi = window.PMS_API_BASE;
const API_BASE = (configuredApi && (configuredApi !== loopbackApi || developmentHost)
  ? configuredApi : developmentHost ? loopbackApi : window.location.origin || '').replace(/\/$/, '');

// These two pages live in DIFFERENT folders (frontend/authentication/
// vs frontend/dashboard/), so the relative path between them depends on
// which folder is including this script. Defaults below assume this
// script is loaded from frontend/authentication/ (the normal case for
// login, register, etc). When frontend/dashboard/index.html includes
// this same script, it sets window.PMS_LOGIN_PATH BEFORE the
// <script src="..."> tag to override the default — see
// INDEX_HTML_INTEGRATION.md.
const LOGIN_PATH = window.PMS_LOGIN_PATH || 'login.html';
const DASHBOARD_PATH = window.PMS_DASHBOARD_PATH || '../dashboard/index.html';
const CHANGE_PASSWORD_PATH = window.PMS_CHANGE_PASSWORD_PATH || 'change-password.html';
const PROFILE_PATH = window.PMS_PROFILE_PATH || 'profile.html';

function escapeAuthHtml(value) {
  const characters = {'&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;'};
  return String(value ?? '').replace(/[&<>"']/g, character => characters[character]);
}

class AuthError extends Error {
  constructor(message, status = 0, reason = '') {
    super(message);
    this.status = status;
    this.reason = reason;
  }
}

function authFailure(response, body) {
  const status = response.status;
  if (status === 429) {
    const seconds = Number(response.headers?.get('Retry-After'));
    const wait = Number.isSafeInteger(seconds) && seconds > 0 ? ' Try again in ' + seconds + ' seconds.' : ' Try again later.';
    return new AuthError('Too many requests.' + wait, status);
  }
  const verified = status === 403 &&
    body?.detail === 'Please verify your email address before logging in. Check your inbox for the verification link.';
  const messages = {
    400: 'Check the information and try again.',
    401: 'Your credentials or session could not be verified.',
    403: 'You do not have permission for this action.',
    409: 'This request conflicts with an existing account.',
    422: 'Check the highlighted fields and try again.',
  };
  return new AuthError(messages[status] || 'The authentication service is temporarily unavailable.',
    status, verified ? 'verification_required' : '');
}

async function authTimed(work, parentSignal, timeout = 15000) {
  const controller = globalThis.AbortController ? new AbortController() : null;
  const abort = () => controller?.abort();
  if (parentSignal?.aborted) abort();
  parentSignal?.addEventListener('abort', abort, {once: true});
  let timer;
  try {
    const deadline = new Promise((_, reject) => {
      timer = globalThis.setTimeout?.(() => {
        reject(new AuthError('The request timed out. Try again.'));
        abort();
      }, timeout);
    });
    return await Promise.race([work(controller?.signal || parentSignal), deadline]);
  } catch (error) {
    if (error instanceof AuthError) throw error;
    if (error?.name === 'AbortError') throw error;
    throw new AuthError('Could not reach the authentication service. Try again.');
  } finally {
    if (timer !== undefined) globalThis.clearTimeout(timer);
    parentSignal?.removeEventListener('abort', abort);
  }
}

function authFetch(path, options = {}, read = response => response) {
  if (!/^\/api\/(?!\/)/.test(path) || path.includes('\\')) {
    throw new AuthError('Invalid API request.');
  }
  return authTimed(async signal => {
    const response = await fetch(API_BASE + path, {...options, signal, redirect: 'error', cache: 'no-store'});
    return read(response);
  }, options.signal);
}

async function authData(response) {
  let body;
  try { body = await response.json(); }
  catch {
    if (!response.ok) throw authFailure(response);
    throw new AuthError('The server returned an invalid response.');
  }
  if (!response.ok) throw authFailure(response, body);
  if (!body || Array.isArray(body) || typeof body !== 'object') {
    throw new AuthError('The server returned an invalid response.');
  }
  return body;
}

function isTokenPair(data) {
  return typeof data.access_token === 'string' && Boolean(data.access_token) &&
    typeof data.refresh_token === 'string' && Boolean(data.refresh_token);
}

// Browser cleanup only. The API still verifies signatures, expiry and revocation.
// Access expiry alone must never discard a refreshable session.
function sessionDeadline(session) {
  const token = session.refreshToken || session.accessToken;
  const parts = token.split('.');
  if (parts.length !== 3) return null; // Opaque tokens have no local expiry hint.
  const payload = JSON.parse(atob(parts[1].replace(/-/g, '+').replace(/_/g, '/')));
  if (!Number.isSafeInteger(payload.exp) || !Number.isSafeInteger(payload.session_exp)) return 0;
  return Math.min(payload.exp, payload.session_exp) * 1000;
}

let cleanupTimer;
function scheduleSessionCleanup() {
  globalThis.clearTimeout?.(cleanupTimer);
  const session = Auth.readTokens();
  if (!session.accessToken) return;
  const deadline = sessionDeadline(session);
  if (deadline === null) return;
  // Reread the active generation when the timer fires. Another tab may have
  // rotated or replaced this session. Long lifetimes can exceed setTimeout's limit.
  cleanupTimer = setTimeout(scheduleSessionCleanup, Math.min(deadline - Date.now(), 2147483647));
}

const Auth = {
  refreshPromise: null,

  readTokens() {
    let raw;
    try {
      raw = localStorage.getItem('pms_session');
      if (raw === null) return {};
      const session = JSON.parse(raw);
      if (typeof session?.generation === 'string' && session.generation &&
          typeof session.accessToken === 'string' && session.accessToken &&
          (session.refreshToken === undefined || typeof session.refreshToken === 'string')) {
        const deadline = sessionDeadline(session);
        if (deadline === null || deadline > Date.now()) return session;
      }
    } catch {
      // Corrupt records cannot be used for a new request.
      if (raw === undefined) return {};
    }
    if (localStorage.getItem('pms_session') === raw) localStorage.removeItem('pms_session');
    return {};
  },

  saveTokens(accessToken, refreshToken, generation = undefined) {
    // A login is a new browser session; rotation preserves the local generation.
    generation ??= globalThis.crypto?.randomUUID?.() || String(Date.now()) + ':' + Math.random();
    localStorage.setItem('pms_session', JSON.stringify({accessToken, refreshToken, generation}));
    scheduleSessionCleanup();
    localStorage.removeItem('pms_access_token');
    localStorage.removeItem('pms_refresh_token');
  },

  getAccessToken() {
    return this.readTokens().accessToken || null;
  },

  getRefreshToken() {
    return this.readTokens().refreshToken || null;
  },

  clearTokens() {
    globalThis.clearTimeout?.(cleanupTimer);
    localStorage.removeItem('pms_session');
    localStorage.removeItem('pms_access_token');
    localStorage.removeItem('pms_refresh_token');
  },

  withSessionLock(work) {
    return navigator.locks ? navigator.locks.request('pms-auth-session', work) : work();
  },

  isLoggedIn() {
    return Boolean(this.getAccessToken());
  },

  navigate(path) {
    const destination = new URL(path, window.location.href);
    if (destination.origin !== window.location.origin) throw new AuthError('Invalid navigation target.');
    window.location.replace(destination.href);
  },

  requireAuth() {
    if (!this.isLoggedIn()) {
      this.navigate(LOGIN_PATH);
      return false;
    }
    return true;
  },

  async api(path, {json, authenticated = false} = {}) {
    const options = json === undefined ? {} : {
      method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify(json),
    };
    if (authenticated) {
      const generation = this.readTokens().generation;
      const response = await this.authedFetch(path, options);
      const data = await authTimed(() => authData(response));
      if (this.readTokens().generation !== generation) throw new AuthError('Your session changed. Reload and try again.');
      return data;
    }
    return authFetch(path, options, authData);
  },

  async authedFetch(path, options = {}) {
    const {generation, accessToken} = this.readTokens();
    if (!accessToken) {
      this.navigate(LOGIN_PATH);
      throw new AuthError('Session expired', 401);
    }
    const current = () => this.readTokens().generation === generation;
    const doFetch = token => authFetch(path, {
      ...options,
      headers: {...(options.headers || {}), Authorization: 'Bearer ' + token},
    });

    let attempted = accessToken;
    let response = await doFetch(attempted);
    if (!current()) throw new AuthError('Your session changed. Reload and try again.');
    if (response.status === 401 && this.getRefreshToken() && await this.tryRefresh(attempted)) {
      const rotated = this.readTokens();
      if (rotated.generation !== generation) throw new AuthError('Your session changed. Reload and try again.');
      attempted = rotated.accessToken;
      response = await doFetch(attempted);
    }
    if (!current()) throw new AuthError('Your session changed. Reload and try again.');
    if (response.status === 401) {
      if (this.getAccessToken() === attempted) {
        this.clearTokens();
        this.navigate(LOGIN_PATH);
      }
      throw new AuthError('Session expired', 401);
    }
    return response;
  },

  async tryRefresh(failedAccess = this.getAccessToken()) {
    const generation = this.readTokens().generation;
    if (this.refreshPromise) return this.refreshPromise;

    this.refreshPromise = this.withSessionLock(async () => {
      const current = () => this.readTokens().generation === generation;
      const activeAccess = this.getAccessToken();
      const refreshToken = this.getRefreshToken();
      if (!refreshToken || !current()) return false;
      if (activeAccess !== failedAccess) return Boolean(activeAccess);

      let data;
      try { data = await this.api('/api/auth/refresh', {json: {refresh_token: refreshToken}}); }
      catch (error) {
        if (error.status === 401) return false;
        if (error.status === 429) {
          throw new AuthError('Session refresh is temporarily unavailable. ' + error.message, 429);
        }
        throw error;
      }
      if (!isTokenPair(data)) throw new AuthError('Invalid session refresh response.');
      if (!current()) return false;
      if (this.getRefreshToken() !== refreshToken) return Boolean(this.getAccessToken());
      this.saveTokens(data.access_token, data.refresh_token, generation);
      return true;
    });
    try {
      return await this.refreshPromise;
    } finally {
      this.refreshPromise = null;
    }
  },

  async fetchMe() {
    const user = await this.api('/api/auth/me', {authenticated: true});
    if (typeof user.id !== 'string' || typeof user.full_name !== 'string' || typeof user.email !== 'string' ||
        !['admin', 'maintenance_engineer', 'floor_operator', 'viewer'].includes(user.role)) {
      throw new AuthError('The server returned an invalid account response.');
    }
    return user;
  },

  async logout() {
    const generation = this.readTokens().generation;
    const current = () => this.readTokens().generation === generation;
    const submit = () => {
      const session = this.readTokens();
      if (!session.accessToken || session.generation !== generation) return;
      return authFetch('/api/auth/logout', {
        method: 'POST', headers: {Authorization: 'Bearer ' + session.accessToken},
      });
    };
    try {
      if (this.refreshPromise) await this.refreshPromise;
      const response = await this.withSessionLock(submit);
      if (response?.status === 401 && current() && this.getRefreshToken() && await this.tryRefresh()) {
        await this.withSessionLock(submit);
      }
    } catch {
      // Browser sign-out remains available if the API is unreachable.
    } finally {
      if (current()) {
        this.clearTokens();
        this.navigate(LOGIN_PATH);
      }
    }
  },
};

scheduleSessionCleanup();
window.addEventListener?.('pageshow', scheduleSessionCleanup);
window.addEventListener?.('storage', event => {
  if (event.key === 'pms_session' || event.key === null) scheduleSessionCleanup();
});

/** Renders a small account menu — avatar initials, name/role, a link to
 * the profile settings page, and a real button-styled sign-out — into
 * any element with id="pms-account-strip". Call this from index.html
 * once the page has loaded, to make the dashboard Role-Aware without
 * having to hand-edit its whole topbar markup. */
async function renderAccountStrip(elementId = 'pms-account-strip') {
  const el = document.getElementById(elementId);
  if (!el) return;
  const user = await Auth.fetchMe();
  if (!user) return;

  const initials = user.full_name
    .split(' ')
    .filter(Boolean)
    .slice(0, 2)
    .map((part) => part[0].toUpperCase())
    .join('');

  el.innerHTML = `
    <div class="account-menu">
      <div class="account-avatar" aria-hidden="true">${escapeAuthHtml(initials)}</div>
      <span class="account-chip">
        <strong>${escapeAuthHtml(user.full_name)}</strong>
        <small>${escapeAuthHtml(user.role.replaceAll("_", " "))}</small>
      </span>
      <a class="account-link" href="${escapeAuthHtml(PROFILE_PATH)}">Profile</a>
      <a class="account-link" href="${escapeAuthHtml(CHANGE_PASSWORD_PATH)}">Change password</a>
      <button class="account-signout-btn" id="pms-logout-btn" type="button">Sign out</button>
    </div>
  `;
  document.getElementById('pms-logout-btn').addEventListener('click', () => {
    Auth.logout();
  });
}

// 3. Setup form decorators
function setupFormPolish() {
  const fields = document.querySelectorAll('.field input');
  if (!fields.length) return;

  fields.forEach(input => {
    // Avoid double processing
    if (input.parentNode.classList.contains('input-container')) return;

    const container = document.createElement('div');
    container.className = 'input-container';
    input.parentNode.insertBefore(container, input);
    container.appendChild(input);

    // Password toggle (eye toggle icon)
    if (input.type === 'password' || input.id === 'password' || input.id === 'currentPassword' || input.id === 'newPassword') {
      container.classList.add('has-toggle');
      const toggleBtn = document.createElement('button');
      toggleBtn.type = 'button';
      toggleBtn.className = 'password-toggle-btn';
      toggleBtn.setAttribute('aria-label', 'Toggle password visibility');
      toggleBtn.innerHTML = `
        <svg viewBox="0 0 24 24">
          <path class="eye-open" d="M1 12s4-8 11-8 11 8 11 8-4 8-11 8-11-8-11-8z" />
          <circle cx="12" cy="12" r="3" />
          <line class="eye-slash" x1="1" y1="1" x2="23" y2="23" style="display: none; stroke: currentColor; stroke-width: 2;" />
        </svg>
      `;
      container.appendChild(toggleBtn);

      toggleBtn.addEventListener('click', () => {
        const isPassword = input.type === 'password';
        input.type = isPassword ? 'text' : 'password';
        toggleBtn.setAttribute('aria-pressed', String(isPassword));
        const slash = toggleBtn.querySelector('.eye-slash');
        slash.style.display = isPassword ? 'block' : 'none';
      });

      // Register page strength meter
      if (window.location.pathname.includes('register.html') && input.id === 'password') {
        const meterContainer = document.createElement('div');
        meterContainer.className = 'strength-meter-container';
        meterContainer.innerHTML = `
          <div class="strength-meter-bar">
            <div class="strength-meter-fill" id="strengthFill"></div>
          </div>
          <span class="strength-meter-text" id="strengthText">Password Strength: Empty</span>
        `;
        container.parentNode.appendChild(meterContainer);

        input.addEventListener('input', () => {
          const val = input.value;
          let score = 0;
          if (val.length >= 8) score++;
          if (/[A-Z]/.test(val)) score++;
          if (/[a-z]/.test(val)) score++;
          if (/\d/.test(val)) score++;
          if (/[^A-Za-z0-9]/.test(val)) score++;

          const fill = document.getElementById('strengthFill');
          const txt = document.getElementById('strengthText');
          if (!val) {
            fill.style.width = '0%';
            fill.style.backgroundColor = 'var(--error)';
            txt.textContent = 'Password Strength: Empty';
          } else if (score <= 2) {
            fill.style.width = '33%';
            fill.style.backgroundColor = 'var(--error)';
            txt.textContent = 'Password Strength: Weak';
          } else if (score <= 4) {
            fill.style.width = '66%';
            fill.style.backgroundColor = 'var(--status-warn)';
            txt.textContent = 'Password Strength: Medium';
          } else {
            fill.style.width = '100%';
            fill.style.backgroundColor = 'var(--success)';
            txt.textContent = 'Password Strength: Strong';
          }
        });
      }
    }
  });
}

if (document.readyState === 'loading') {
  document.addEventListener('DOMContentLoaded', setupFormPolish);
} else {
  setupFormPolish();
}
