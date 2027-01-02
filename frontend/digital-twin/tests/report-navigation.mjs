import {readFileSync} from 'node:fs';
import assert from 'node:assert/strict';
import {JSDOM} from 'jsdom';

const read = path => readFileSync(path,'utf8');
async function until(test) {
  for (let i=0;i<150;i++) {
    if (test()) return;
    await new Promise(resolve=>setTimeout(resolve,20));
  }
  assert.fail('Navigation did not finish rendering');
}

async function check(page, script, selector, role) {
  const dom = new JSDOM(read(page),{runScripts:'outside-only',
    url:'https://example.test/frontend/'+(page.startsWith('..')?'dashboard/':'digital-twin/')});
  const w = dom.window;
  let current = role;
  try {
    w.matchMedia = ()=>({matches:false});
    w.fetch = async ()=>Response.json({status:'ok'});
    w.API_BASE = w.location.origin;
    w.escapeAuthHtml = s=>s;
    w.Auth = {
      requireAuth:()=>true, isLoggedIn:()=>true,
      fetchMe:async()=>({full_name:'Demo User',email:'example@example.test',role:current}),
      authedFetch:async()=>Response.json({generated_at:'2025-01-01T00:00:00Z',fleet:[]})
    };
    const link=()=>w.document.querySelector('a[href$="reports.html"]');
    const visible=()=>!!link() && link().style.display!=='none';
    assert.ok(!visible());
    w.eval(read(script));
    await until(()=>w.document.querySelector(selector));
    assert.equal(visible(),['admin','maintenance_engineer'].includes(role));
    if (visible()) assert.equal(link().pathname,'/frontend/digital-twin/reports.html');
    if (page.startsWith('..')) {
      const original = w.document.querySelector('#profileTrigger');
      current='viewer';
      w.dispatchEvent(new w.Event('focus'));
      await until(()=>w.document.querySelector('#profileTrigger') !== original);
      assert.match(w.document.querySelector('#profileTrigger').textContent,/viewer/);
      assert.ok(!visible());
    }
  } finally {
    w.close();
  }
}
for (const role of ['admin','maintenance_engineer','floor_operator','viewer']) {
  await check('../dashboard/index.html','../dashboard/dashboard.js','#profileTrigger',role);
  await check('index.html','dist/app.js','nav span',role);
}
