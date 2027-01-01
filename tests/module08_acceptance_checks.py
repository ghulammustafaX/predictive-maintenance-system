"""Coupled jsdom and FastAPI acceptance over stdio using only temporary databases."""

import pytest

from module08_auth_security_checks import PASSWORD, google_identity, login, seed, service
from module08_frontend_checks import run_dom
from module08_session_checks import clock
from app.config import settings
from app.models import UserRole

ACCEPTANCE = r"""
async function local() {
    const register = await mount('register');
    register.form('registerForm',{fullName: marker,email:'person@example.com',password:'weak',confirmPassword:'weak'});
    await until(()=>register.text('errorBanner').includes('8 or more'));
    register.form('registerForm',{email:'bad-email',password:PASSWORD,confirmPassword:PASSWORD});
    assert.equal(register.id('registerForm').checkValidity(), false);
    register.form('registerForm',{email:'person@example.com',password:PASSWORD,confirmPassword:PASSWORD});
    await until(()=>register.text('successBanner').includes('Account created'));
    const initial = await rpc({control:'latest',kind:'verify'});
    const loginPage = await mount('login');
    loginPage.form('loginForm',{email:'person@example.com',password:PASSWORD});
    await until(()=>!loginPage.id('resendVerification').hidden);
    loginPage.form('resendVerification');
    await until(()=>loginPage.text('successBanner').includes('verification link'));
    const replacement = await rpc({control:'latest',kind:'verify'});
    assert.notEqual(initial,replacement);
    const outdated = await mount('verify-email',{query:'?token='+initial+'&next=https://invalid.example'});
    await until(()=>outdated.text('errorBanner').includes('invalid'));
    assert.equal(outdated.window.location.search,'');
    assert.equal(outdated.navigations.length,0);
    await rpc({control:'advance',seconds:24*3600+1});
    const expired = await mount('verify-email',{query:'?token='+replacement});
    await until(()=>expired.text('errorBanner').includes('expired'));
    expired.form('resendVerification',{resendEmail:'person@example.com'});
    await until(()=>expired.text('successBanner').includes('verification link'));
    const valid = await rpc({control:'latest',kind:'verify'});
    const verify = await mount('verify-email',{query:'?token='+valid});
    await until(()=>verify.text('title') === 'Email confirmed');
    const used = await mount('verify-email',{query:'?token='+valid});
    await until(()=>used.text('errorBanner').includes('invalid'));
    loginPage.form('loginForm',{email:'person@example.com',password:PASSWORD});
    await until(()=>loginPage.navigations.length === 1);
    const profile = await mount('profile',{store:loginPage.store});
    await until(()=>profile.text('profileContent').includes('viewer'));
    assert.equal(profile.doc.querySelector('[data-probe]'),null);
    assert.ok(profile.text('profileContent').includes(marker));
    const duplicate = await mount('register');
    duplicate.form('registerForm',{fullName:'Again',email:'PERSON@example.com',password:PASSWORD,confirmPassword:PASSWORD});
    await until(()=>duplicate.text('errorBanner').includes('already uses'));
    for (const page of [register,loginPage,outdated,expired,verify,used,profile,duplicate]) page.close();
}

async function googleWorkflow() {
    const signup = await mount('register');
    await until(()=>signup.google.calls === 1);
    await signup.google.credential({credential:'new-google'});
    assert.equal(signup.navigations.length,1);
    const localPassword = await mount('login');
    localPassword.form('loginForm',{email:'new@example.com',password:PASSWORD});
    await until(()=>localPassword.text('errorBanner').includes('Incorrect email or password.'));
    const googleProfile = await mount('profile',{store:signup.store});
    await until(()=>!googleProfile.id('setPasswordForm').hidden);
    assert.equal(googleProfile.id('changePasswordLink').hidden,true);
    googleProfile.form('setPasswordForm',{newPassword:NEXT,confirmPassword:NEXT});
    await until(()=>googleProfile.text('successBanner').includes('Password set'));
    assert.equal(googleProfile.auth.getAccessToken(),null);
    localPassword.form('loginForm',{email:'new@example.com',password:NEXT});
    await until(()=>localPassword.navigations.length === 1);
    const returning = await mount('login');
    await until(()=>returning.google.calls === 1);
    await returning.google.credential({credential:'new-google'});
    assert.equal(returning.navigations.length,1);

    const existing = await mount('login');
    await until(()=>existing.google.calls === 1);
    await existing.google.credential({credential:'link-google'});
    assert.match(existing.text('googleStatus'),/existing method/);
    existing.form('loginForm',{email:'person@example.com',password:PASSWORD});
    await until(()=>existing.navigations.length === 1);
    const linkPage = await mount('profile',{store:existing.store});
    await until(()=>linkPage.google.calls === 1);
    linkPage.id('linkPassword').value = 'incorrect';
    await linkPage.google.credential({credential:'link-google'});
    assert.match(linkPage.text('googleStatus'),/check your current password/i);
    assert.equal(linkPage.id('linkPassword').value,'');
    linkPage.id('linkPassword').value = PASSWORD;
    await linkPage.google.credential({credential:'link-google'});
    assert.match(linkPage.text('successBanner'),/linked/);
    assert.equal(linkPage.id('googleLinkForm').hidden,true);
    const conflict = await mount('login');
    await until(()=>conflict.google.calls === 1);
    await conflict.google.credential({credential:'conflict'});
    assert.match(conflict.text('googleStatus'),/existing method/);
    const linked = await mount('login');
    await until(()=>linked.google.calls === 1);
    await linked.google.credential({credential:'link-google'});
    assert.equal(linked.navigations.length,1);
    for (const page of [signup,localPassword,googleProfile,returning,existing,linkPage,conflict,linked]) page.close();
}

async function passwords() {
    const tokens = await rpc({control:'login',name:'person'});
    const old = await mount('profile',{tokens});
    await until(()=>old.text('profileContent').includes('person'));
    const forget = await mount('forgot-password');
    forget.form('forgotForm',{email:'missing@example.com'});
    await until(()=>forget.text('successBanner').includes('reset link'));
    const generic = forget.text('successBanner');
    forget.form('forgotForm',{email:'person@example.com'});
    await until(()=>forget.text('successBanner') === generic);
    const expired = await rpc({control:'latest',kind:'reset'});
    await rpc({control:'advance',seconds:1801});
    const bad = await mount('reset-password',{query:'?token='+expired});
    bad.form('resetForm',{password:NEXT,confirmPassword:NEXT});
    await until(()=>bad.text('errorBanner').includes('expired'));
    forget.form('forgotForm',{email:'person@example.com'});
    await until(()=>forget.text('successBanner') === generic);
    const valid = await rpc({control:'latest',kind:'reset'});
    const reset = await mount('reset-password',{query:'?token='+valid+'&next=https://invalid.example'});
    assert.equal(reset.window.location.search,'');
    reset.form('resetForm',{password:NEXT,confirmPassword:NEXT});
    await until(()=>reset.text('successBanner').includes('Password reset'));
    const reused = await mount('reset-password',{query:'?token='+valid});
    reused.form('resetForm',{password:PASSWORD,confirmPassword:PASSWORD});
    await until(()=>reused.text('errorBanner').includes('already used'));
    await assert.rejects(old.auth.fetchMe(), /Session expired/);
    assert.equal(old.auth.getAccessToken(), null);

    const current = await rpc({control:'login',name:'person',password:NEXT});
    const change = await mount('change-password',{tokens:current});
    change.form('changeForm',{currentPassword:'incorrect',newPassword:PASSWORD,confirmPassword:PASSWORD});
    await until(()=>change.text('errorBanner').includes('current password'));
    change.form('changeForm',{currentPassword:NEXT,newPassword:PASSWORD,confirmPassword:PASSWORD});
    await until(()=>change.text('successBanner').includes('Password updated'));
    assert.equal(change.auth.getAccessToken(),null);
    const previous = await mount('index',{dashboard:true,tokens:current});
    await assert.rejects(previous.auth.fetchMe(), /Session expired/);
    for (const page of [old,forget,bad,reset,reused,change,previous]) page.close();
}

async function lifecycle() {
    const original = await rpc({control:'login',name:'person'});
    const p = await mount('profile',{tokens:original});
    await until(()=>p.text('profileContent').includes('person'));
    await rpc({control:'advance',seconds:1800});
    const first = await p.auth.fetchMe();
    assert.equal(first.role,'viewer');
    const successor = p.auth.getRefreshToken();
    assert.notEqual(successor,original.refresh_token);
    const reload = await mount('profile',{store:p.store});
    await until(()=>reload.text('profileContent').includes('person'));
    assert.equal(reload.auth.getRefreshToken(),successor);
    const replay = await serverFetch('/api/auth/refresh',{
        method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({refresh_token:original.refresh_token}),
    });
    assert.equal(replay.status,401);
    await assert.rejects(reload.auth.fetchMe(), /Session expired/);
    const open = await rpc({control:'login',name:'person'});
    const logout = await mount('profile',{tokens:open});
    await until(()=>logout.text('profileContent').includes('person'));
    await logout.auth.logout();
    assert.equal(logout.auth.getAccessToken(),null);
    const check = await serverFetch('/api/auth/me',{headers:{Authorization:'Bearer '+open.access_token}});
    assert.equal(check.status,401);
    const deadline = await rpc({control:'login',name:'person'});
    await rpc({control:'advance',seconds:7*86400});
    const expired = await mount('index',{dashboard:true,tokens:deadline});
    await assert.rejects(expired.auth.fetchMe(), /Session expired/);
    for (const page of [p,reload,logout,expired]) page.close();
}

async function adminWorkflow() {
    const tokens = await rpc({control:'login',name:'admin'});
    const admin = await mount('users',{dashboard:true,script:'users',tokens});
    await until(()=>admin.text('usersBody').includes('person'));
    admin.form('usersFilters',{userSearch:'person',userRoleFilter:'viewer',userActiveFilter:'true',userProviderFilter:'local'});
    await until(()=>admin.text('userCount').includes('1 on this page'));
    const keep = await rpc({control:'login',name:'person'});
    const viewer = await mount('users',{dashboard:true,script:'users',tokens:keep});
    await until(()=>viewer.id('accessDenied').style.display === '');
    assert.equal(viewer.id('usersSection').style.display,'none');
    admin.doc.querySelector('.role-select').value = 'maintenance_engineer';
    admin.doc.querySelector('.save-role-btn').click();
    await until(()=>admin.text('toastMsg').includes('Role updated'));
    await until(()=>admin.text('auditBody').includes('viewer -> maintenance_engineer'));
    assert.match(admin.text('auditBody'),/admin/);
    assert.match(admin.text('auditBody'),/person/);
    const old = await mount('index',{dashboard:true,tokens:keep});
    assert.equal((await old.auth.fetchMe()).role,'maintenance_engineer');
    const status = await old.auth.authedFetch('/api/auth/users');
    assert.equal(status.status,403);
    assert.ok(old.auth.getAccessToken());
    for (const role of ['floor_operator','viewer','maintenance_engineer','admin']) {
        const roleTokens = await rpc({control:'login',name:'role-'+role});
        const roleView = await mount('users',{dashboard:true,script:'users',tokens:roleTokens});
        if (role === 'admin') {
            await until(()=>roleView.text('userCount').includes('on this page'));
            await until(()=>roleView.text('auditBody').includes('role_changed'));
        }
        else await until(()=>roleView.id('accessDenied').style.display === '');
        roleView.close();
    }
    const denied = await mount('login');
    denied.form('loginForm',{email:'disabled@example.com',password:PASSWORD});
    await until(()=>denied.text('errorBanner').includes('cannot sign in'));
    assert.equal(denied.auth.getAccessToken(),null);
    await until(()=>admin.text('userCount').includes('on this page'));
    for (const page of [admin,viewer,old,denied]) page.close();
}

async function throttled() {
    const login = await mount('login');
    login.form('loginForm',{email:'person@example.com',password:'incorrect'});
    await until(()=>login.text('errorBanner').includes('Incorrect'));
    login.form('loginForm',{email:'person@example.com',password:PASSWORD});
    await until(()=>login.text('errorBanner').includes('60 seconds'));
    assert.equal(login.navigations.length,0);
    await rpc({control:'advance',seconds:60});
    login.form('loginForm',{email:'person@example.com',password:PASSWORD});
    await until(()=>login.navigations.length === 1);
    assert.ok(login.auth.getAccessToken());
    login.close();
}
globalThis.acceptance = {local,googleWorkflow,passwords,lifecycle,adminWorkflow,throttled};
"""


@pytest.mark.parametrize("workflow", ["local", "googleWorkflow", "passwords", "lifecycle", "adminWorkflow", "throttled"])
def test_browser_dom_workflow_against_fastapi(workflow, service, clock, monkeypatch):
    client, engine, sent, identities = service
    if workflow != "local":
        seed(engine)
    if workflow == "googleWorkflow":
        identities.update({
            "new-google": google_identity(subject="new", email="new@example.com"),
            "link-google": google_identity(subject="link", email="person@example.com"),
            "conflict": google_identity(subject="other", email="person@example.com"),
        })
    if workflow == "adminWorkflow":
        seed(engine, "admin", UserRole.ADMIN)
        seed(engine, "disabled", active=False)
        for role in UserRole:
            seed(engine, "role-" + role.value, role)
    if workflow == "throttled":
        monkeypatch.setattr(settings, "AUTH_RATE_LIMITS",
                            settings.AUTH_RATE_LIMITS | {"login": (60, 10, 1, 100)})

    def handler(message):
        control = message.get("control")
        if control == "latest":
            return sent[message["kind"]][-1]
        if control == "advance":
            return clock(message["seconds"])
        if control == "login":
            result = login(client, message["name"], message.get("password", PASSWORD))
            assert result.status_code == 200
            return result.json()
        path = message["path"]
        assert path.startswith("/api/")
        result = client.request(message["method"], path, headers=message["headers"],
                                content=message["body"])
        return {"status": result.status_code, "body": result.json(),
                "headers": {name: result.headers[name] for name in ("Retry-After", "X-Has-More")
                            if name in result.headers}}

    run_dom(workflow, extra=ACCEPTANCE, handler=handler)