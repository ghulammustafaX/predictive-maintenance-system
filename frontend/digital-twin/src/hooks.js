import {useState, useEffect} from 'react';

export function useFleet(api, revision, seconds) {
  const [result,set] = useState({});
  const [tick,advance] = useState(0);
  useEffect(() => {
    const controller = new AbortController();
    const {signal} = controller;
    api.fleet(signal).then(
      data => { if (!signal.aborted) set({revision,tick,data}); },
      error => { if (!signal.aborted) set({revision,tick,error:error.message}); }
    );
    return () => controller.abort();
  }, [api, revision, tick]);

  const pending = result.revision !== revision || result.tick !== tick;
  useEffect(() => {
    if (!seconds || pending || result.error) return;
    const timer = setInterval(() => {
      if (document.visibilityState !== 'hidden') advance(n=>n+1);
    }, seconds*1000);
    return () => clearInterval(timer);
  }, [seconds,pending,result]);
  return {...result,pending};
}
