import React from 'react';
import {createRoot} from 'react-dom/client';
import {createClient} from './api.js';
import Dashboard from './Dashboard.jsx';
import './fleet.css';

if (Auth.requireAuth()) {
  const root=createRoot(document.getElementById('twin'));
  Auth.fetchMe().then(user=>{
    if (!['admin','maintenance_engineer','floor_operator','viewer'].includes(user.role)) throw Error();
    root.render(<Dashboard api={createClient(Auth)} role={user.role}/>);
  }).catch(()=>root.render(<p role="alert">Unable to verify access. Reload or sign in again.</p>));
}
