import {useEffect, useState} from 'react';

export function useStream(id,run,enabled) {
  const [state,set] = useState({});
  useEffect(()=>{
    if (!enabled || !run) return;
    let active=true, socket, timer;
    const end = message=>{
      active=false;
      clearTimeout(timer);
      socket?.close();
      set({id,run,message,points:[]});
    };
    const watchdog = ()=>{
      clearTimeout(timer);
      timer=setTimeout(()=>end('Stream timed out. Toggle live mode to retry.'),15000);
    };
    set({id,run,message:'Connecting…',points:[]});
    try {
      const url=new URL(API_BASE+'/api/engines/'+id+'/stream',location.origin);
      url.protocol=url.protocol==='https:'?'wss:':'ws:';
      url.searchParams.set('run_id',run);
      const token=Auth.getAccessToken();
      if (!token || (url.protocol!=='wss:' && !['localhost','127.0.0.1','[::1]'].includes(url.hostname))) {
        end('Secure stream unavailable.');
        return;
      }
      socket=new WebSocket(url.href);
      watchdog();
      socket.onopen=()=>{if(active) socket.send(token);};
      socket.onclose=e=>{
        if(active) end(e.code===4401?'Stream session expired. Refresh to sign in again.':'Stream closed. Toggle live mode to retry.');
      };
      socket.onmessage=e=>{
        if (!active) return;
        if (token!==Auth.getAccessToken()) return end('Session changed. Refresh to reconnect.');
        try {
          const data=JSON.parse(e.data);
          if (data.engine_id!==id || data.run_id!==run || !Array.isArray(data.points) || data.points.length>60 ||
            data.points.some(p=>p.run_id!==run || typeof p.timestamp!=='string' ||
              !(Date.parse(p.timestamp)<=Date.now()) || (p.cycle!=null && !Number.isSafeInteger(p.cycle)))) {
            throw Error();
          }
          watchdog();
          set(previous=>{
            const combined=new Map(previous.points.map(p=>[p.timestamp,p]));
            for (const p of data.points) combined.set(p.timestamp,p);
            return {id,run,points:[...combined.values()].sort((a,b)=>Date.parse(a.timestamp)-Date.parse(b.timestamp)).slice(-200),
              message:data.points.length?'Connected · recent telemetry':'Connected · no samples in last 30 seconds'};
          });
        } catch { end('Invalid stream data.'); }
      };
    } catch { end('Stream unavailable.'); }
    return ()=>{active=false;clearTimeout(timer);socket?.close();};
  },[id,run,enabled]);
  return enabled && state.id===id && state.run===run ? state : {};
}
