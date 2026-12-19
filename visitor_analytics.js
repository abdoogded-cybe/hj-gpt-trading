/* Independent opt-in analytics. Never touches trading or scan requests. */
(() => {
  'use strict';
  if (!window.crypto || !crypto.randomUUID || navigator.globalPrivacyControl || navigator.doNotTrack === '1') return;
  const preference = 'hj_visitor_consent_v1', visitorKey = 'hj_visitor_random_v1';
  let visitor, timer;
  const view = crypto.randomUUID();
  function stored(key) { try { return localStorage.getItem(key); } catch { return null; } }
  function save(key, val) { try { localStorage.setItem(key, val); return true; } catch { return false; } }
  async function heartbeat() {
    if (!visitor || document.hidden || !navigator.onLine) return;
    try {
      await fetch('/api/visitor/heartbeat', {method:'POST', headers:{'Content-Type':'application/json'}, body:JSON.stringify({visitor,view}),credentials:'same-origin',cache:'no-store'});
    } catch { /* Analytics must never affect trading. */ }
  }
  function start() {
    if (timer) return;
    visitor = stored(visitorKey) || crypto.randomUUID();
    if (!save(visitorKey, visitor)) return;
    heartbeat();
    timer = setInterval(heartbeat, 30000);
    document.addEventListener('visibilitychange', heartbeat);
  }
  function stop() {
    clearInterval(timer); timer = null; visitor = null;
    document.removeEventListener('visibilitychange', heartbeat);
    try { localStorage.removeItem(visitorKey); } catch {}
  }
  function settings() {
    if (document.getElementById('hj-visitor-consent')) return;
    const panel = document.createElement('aside');
    panel.id='hj-visitor-consent';
    panel.style.cssText='position:fixed;bottom:14px;left:14px;z-index:9999;max-width:min(330px,calc(100vw - 28px));background:#182435;border:1px solid #40536a;color:#fff;padding:14px;border-radius:12px;box-shadow:0 6px 25px #0005;font:14px system-ui';
    panel.setAttribute('aria-label','Anonymous visitor analytics');
    const message=document.createElement('p');
    message.style.cssText='margin:0 0 12px;line-height:1.45';
    message.textContent='Allow anonymous visitor statistics? A random browser ID helps count visits. No trading data is collected. You can change this anytime.';
    const buttons=document.createElement('div');buttons.style.cssText='display:flex;gap:8px';
    for (const [label,choice] of [['Allow','yes'],['No thanks','no']]) {
      const button=document.createElement('button');button.type='button';button.textContent=label;
      button.style.cssText='border:1px solid #66809a;border-radius:8px;padding:8px 12px;background:#24374a;color:#fff;cursor:pointer;font:inherit';
      button.onclick=()=>{if(save(preference,choice)){if(choice==='yes')start();else stop();}panel.remove();};
      buttons.append(button);
    }
    panel.append(message,buttons);document.body.append(panel);
  }
  const link=document.createElement('button');link.type='button';link.textContent='Privacy settings';
  link.style.cssText='display:block;margin:12px auto;color:#aab8ca;background:transparent;border:0;text-decoration:underline;font:12px system-ui;cursor:pointer';
  link.onclick=settings;document.body.append(link);
  const choice=stored(preference);
  if(choice==='yes')start();else if(choice!=='no')settings();
})();
