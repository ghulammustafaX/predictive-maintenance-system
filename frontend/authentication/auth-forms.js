(() => {
    const page = document.body.dataset.authPage;
    const byId = id => document.getElementById(id);
    const value = id => byId(id).value;
    const message = (id, text) => {
        const el = byId(id);
        if (!el) return;
        el.textContent = text;
        el.classList.toggle('visible', Boolean(text));
    };
    const failure = (error, messages = {}) => {
        const text = messages[error.status] || (error instanceof AuthError ? error.message : 'Could not complete the request. Try again.');
        message('successBanner', '');
        message('errorBanner', text);
    };
    const success = text => {
        message('errorBanner', '');
        message('successBanner', text);
    };

    let activeForm = null;
    function submit(id, label, action) {
        const form = byId(id);
        const button = form.querySelector('button[type="submit"]');
        let pending = false;
        form.addEventListener('submit', async event => {
            event.preventDefault();
            if (pending || activeForm || button.disabled || !form.reportValidity()) return;
            pending = true;
            activeForm = form;
            const original = button.textContent;
            button.disabled = true;
            button.textContent = label;
            message('errorBanner', '');
            message('successBanner', '');
            try { await action(form); }
            catch (error) { failure(error); }
            finally {
                pending = false;
                activeForm = null;
                button.textContent = original;
                button.disabled = form.dataset.complete === 'true';
            }
        });
    }

    function passwordValid(id, confirmationId) {
        const password = value(id);
        return password.length >= 8 && new Blob([password]).size <= 72 && !password.includes('\0') &&
            /[a-z]/.test(password) && /[A-Z]/.test(password) && /[0-9]/.test(password) &&
            /[^a-zA-Z0-9]/.test(password) && (!confirmationId || password === value(confirmationId));
    }

    function validateNewPassword(id, confirmationId) {
        if (!passwordValid(id, confirmationId)) {
            throw new AuthError('Use 8 or more characters, up to 72 UTF-8 bytes, with upper and lowercase letters, a number and a symbol. Confirm the same password.');
        }
    }

    function watchPassword(id, confirmationId) {
        const update = () => {
            const rules = byId('passwordRules');
            if (rules && value(id)) rules.textContent = passwordValid(id, confirmationId)
                ? 'Password meets the page requirements.' : 'Use 8+ characters, up to 72 UTF-8 bytes, and matching passwords.';
        };
        byId(id).addEventListener('input', update);
        if (confirmationId) byId(confirmationId).addEventListener('input', update);
    }

    let signingIn = false;
    async function signIn(path, payload) {
        if (signingIn) return;
        signingIn = true;
        try {
            const tokens = await Auth.api(path, {json: payload});
            if (!isTokenPair(tokens)) throw new AuthError('The server returned an invalid session.');
            Auth.saveTokens(tokens.access_token, tokens.refresh_token);
            Auth.navigate(DASHBOARD_PATH);
        } finally {
            signingIn = false;
        }
    }

    async function initGoogle(button, status, onCredential, onReady = () => {}) {
        let pending = false;
        const unavailable = () => {
            status.textContent = 'Google Sign-In is unavailable. You can still use your local sign-in method.';
        };
        try {
            const config = await Auth.api('/api/auth/config');
            if (typeof config.google_client_id !== 'string' || !config.google_client_id) {
                unavailable();
                return;
            }
            const setup = () => {
                if (!window.google?.accounts?.id) return unavailable();
                try {
                    window.google.accounts.id.initialize({
                        client_id: config.google_client_id,
                        callback: async response => {
                            if (pending) return;
                            if (typeof response?.credential !== 'string' || !response.credential) {
                                status.textContent = 'Google Sign-In was cancelled or did not complete.';
                                return;
                            }
                            pending = true;
                            status.textContent = 'Checking Google identity…';
                            try {
                                await onCredential(response.credential);
                                status.textContent = '';
                            } catch (error) {
                                status.textContent = error instanceof AuthError ? error.message : 'Could not verify Google identity.';
                            } finally {
                                pending = false;
                            }
                        },
                    });
                    window.google.accounts.id.renderButton(button, {theme: 'outline', size: 'large'});
                    button.style.display = '';
                    onReady();
                } catch { unavailable(); }
            };
            if (window.google?.accounts?.id) setup();
            else {
                const script = document.createElement('script');
                script.src = 'https://accounts.google.com/gsi/client';
                script.async = true;
                script.referrerPolicy = 'no-referrer';
                script.onload = setup;
                script.onerror = unavailable;
                document.head.append(script);
            }
        } catch { unavailable(); }
    }

    async function action(path, options) {
        const result = await Auth.api(path, options);
        if (typeof result.message !== 'string' || !result.message) {
            throw new AuthError('The server returned an invalid confirmation.');
        }
    }

    function resend(email) {
        return action('/api/auth/resend-verification', {json: {email}});
    }

    if (page === 'login') {
        let verificationEmail = '';
        submit('loginForm', 'Signing in…', async () => {
            byId('resendVerification').hidden = true;
            const email = value('email').trim();
            try { await signIn('/api/auth/login', {email, password: value('password')}); }
            catch (error) {
                if (error.reason === 'verification_required') {
                    verificationEmail = email;
                    byId('resendVerification').hidden = false;
                    failure(error, {403: 'Verify your email before signing in.'});
                } else {
                    failure(error, {401: 'Incorrect email or password.', 403: 'This account cannot sign in.'});
                }
            }
        });
        submit('resendVerification', 'Sending…', async () => {
            await resend(verificationEmail);
            success('If the account is unverified, a verification link has been requested.');
        });
    }
    if (page === 'register') {
        watchPassword('password', 'confirmPassword');
        submit('registerForm', 'Creating account…', async form => {
            if (signingIn) return;
            validateNewPassword('password', 'confirmPassword');
            signingIn = true;
            try {
                const user = await Auth.api('/api/auth/register', {json: {
                    email: value('email').trim(), full_name: value('fullName').trim(), password: value('password'),
                }});
                if (user.role !== 'viewer' || typeof user.id !== 'string') throw new AuthError('The server returned an invalid registration response.');
                form.reset();
                form.dataset.complete = 'true';
                success('Account created. Confirm your email before signing in.');
            } catch (error) {
                failure(error, {409: 'An account already uses this email. Sign in or recover your password.'});
            } finally { signingIn = false; }
        });
    }
    if (page === 'login' || page === 'register') {
        initGoogle(byId('googleBtnContainer'), byId('googleStatus'), async token => {
            try { await signIn('/api/auth/google', {id_token: token}); }
            catch (error) {
                if (error.status === 409) throw new AuthError('Sign in with your existing method, then link Google in your profile.');
                throw error;
            }
        }, () => { byId('googleDivider').style.display = ''; });
    }
    if (page === 'forgot-password') {
        submit('forgotForm', 'Sending…', async form => {
            await action('/api/auth/forgot-password', {json: {email: value('email').trim()}});
            form.reset();
            success('If that email is registered, a reset link has been requested.');
        });
    }

    function readLink() {
        const url = new URL(window.location.href);
        const tokens = url.searchParams.getAll('token');
        if (url.search || url.hash) history.replaceState(null, '', url.pathname);
        return tokens.length === 1 && /^[a-f0-9]{64}$/.test(tokens[0]) ? tokens[0] : null;
    }

    if (page === 'verify-email') {
        const token = readLink();
        async function verify() {
            try {
                if (!token) throw new AuthError('This verification link is missing or invalid.');
                await action('/api/auth/verify-email', {json: {token}});
                byId('title').textContent = 'Email confirmed';
                success('You can now sign in.');
            } catch (error) {
                byId('title').textContent = 'Verification incomplete';
                byId('resendVerification').hidden = false;
                failure(error, {400: 'This link is invalid, expired, or already used. Request a new link if needed.'});
            } finally { byId('subtitle').textContent = ''; }
        }
        submit('resendVerification', 'Sending…', async () => {
            await resend(value('resendEmail').trim());
            success('If the account is unverified, a verification link has been requested.');
        });
        verify();
    }

    if (page === 'reset-password') {
        const token = readLink();
        watchPassword('password', 'confirmPassword');
        if (!token) {
            failure(new AuthError('This reset link is missing or invalid. Request a new link.'));
            byId('resetForm').querySelectorAll('input, button').forEach(el => { el.disabled = true; });
        }
        submit('resetForm', 'Resetting…', async form => {
            if (!token) return;
            validateNewPassword('password', 'confirmPassword');
            try {
                await action('/api/auth/reset-password', {json: {token, new_password: value('password')}});
                Auth.clearTokens();
                form.reset();
                form.dataset.complete = 'true';
                success('Password reset. Sign in with your new password.');
            } catch (error) {
                failure(error, {400: 'This link is expired, already used, or invalid. Request a new link if needed.'});
            }
        });
    }

    if (page === 'change-password' && Auth.requireAuth()) {
        watchPassword('newPassword', 'confirmPassword');
        submit('changeForm', 'Updating…', async form => {
            validateNewPassword('newPassword', 'confirmPassword');
            try {
                await action('/api/auth/change-password', {authenticated: true, json: {
                    current_password: value('currentPassword'), new_password: value('newPassword'),
                }});
                Auth.clearTokens();
                form.reset();
                form.dataset.complete = 'true';
                success('Password updated. Sign in again with your new password.');
            } catch (error) {
                failure(error, {400: 'Check your current password and new password requirements.'});
            }
        });
    }

    if (page === 'profile' && Auth.requireAuth()) {
        const signOut = byId('signOutButton');
        signOut.addEventListener('click', () => {
            signOut.disabled = true;
            Auth.logout();
        });
        async function profile() {
            try {
                const user = await Auth.fetchMe();
                const details = byId('profileContent');
                details.replaceChildren();
                for (const [label, text] of [
                    ['Full name', user.full_name], ['Email', user.email], ['Role', user.role.replaceAll('_', ' ')],
                    ['Email status', user.is_verified ? 'Verified' : 'Unverified'],
                    ['Provider', user.auth_provider],
                    ['Member since', new Date(user.created_at).toLocaleDateString()],
                ]) {
                    const row = document.createElement('div');
                    row.className = 'profile-row';
                    const key = document.createElement('span');
                    key.className = 'label';
                    key.textContent = label;
                    const val = document.createElement('span');
                    val.className = 'value';
                    val.textContent = text || '—';
                    row.append(key, val);
                    details.append(row);
                }
                byId('changePasswordLink').hidden = user.auth_provider === 'google';
                byId('setPasswordForm').hidden = user.auth_provider !== 'google';
                byId('googleLinkForm').hidden = !user.is_verified || user.auth_provider !== 'local';
                if (!byId('googleLinkForm').hidden) {
                    initGoogle(byId('googleLinkButton'), byId('googleStatus'), async token => {
                        const password = value('linkPassword');
                        if (!password) throw new AuthError('Enter your current password before linking Google.');
                        try {
                            await action('/api/auth/google/link', {authenticated: true, json: {
                                id_token: token, current_password: password,
                            }});
                            byId('googleLinkForm').hidden = true;
                            success('Google account linked.');
                        } catch (error) {
                            if (error.status === 403 || error.status === 409) {
                                throw new AuthError('Could not link Google. Check your current password and Google identity.');
                            }
                            throw error;
                        } finally { byId('linkPassword').value = ''; }
                    });
                }
            } catch (error) { failure(error); }
        }
        watchPassword('newPassword', 'confirmPassword');
        submit('setPasswordForm', 'Setting password…', async form => {
            validateNewPassword('newPassword', 'confirmPassword');
            await action('/api/auth/set-password', {authenticated: true, json: {new_password: value('newPassword')}});
            Auth.clearTokens();
            form.reset();
            form.dataset.complete = 'true';
            byId('profileDashboardLink').hidden = true;
            byId('profileSignIn').hidden = false;
            success('Password set. Sign in again with Google or your new local password.');
        });
        profile();
    }
})();