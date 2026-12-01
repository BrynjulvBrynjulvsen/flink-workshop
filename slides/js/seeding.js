import { setText } from './dom.js';
const panel = document.querySelector('#seed-panel');
const summary = panel.querySelector('summary');
const status = panel.querySelector('[data-seed-status]');
const rate = panel.querySelector('select');
const start = panel.querySelector('[data-seed-start]');
const pause = panel.querySelector('[data-seed-pause]');
let busy = false, timer, refresh = null;

async function call(action, body, signal) {
  const response = await fetch('/api/demo/seed/' + action, {
    method: body ? 'POST' : 'GET', cache: 'no-store', signal: AbortSignal.any([AbortSignal.timeout(40000), signal]),
    ...(body ? { headers: { 'Content-Type': 'application/json', 'X-Workshop-Action': '1' }, body: JSON.stringify(body) } : {}),
  });
  const data = await response.json();
  if (!response.ok) throw new Error(data.error || `HTTP ${response.status}`);
  if (typeof data.running !== 'boolean' || !Number.isInteger(data.sent) || ![1, 5, 20].includes(data.rate)) throw new Error('Malformed producer status');
  return data;
}
async function update(action = 'status', body) {
  if (busy) return;
  refresh?.abort();
  const pending = new AbortController(); refresh = pending;
  busy = Boolean(body); clearTimeout(timer);
  if (body) start.disabled = pause.disabled = true;
  try {
    const data = await call(action, body, pending.signal);
    if (refresh !== pending) return;
    setText(summary, `Source stream: ${data.error ? 'error' : data.running ? `${data.rate}/s` : 'paused'}`);
    summary.dataset.state = data.error ? 'error' : data.running ? 'running' : 'paused';
    setText(status, data.error || `${data.sent} acknowledged in this run. ${data.running ? 'Keeps producing when you navigate or close the page.' : 'No new sends. Flink may still be processing earlier events.'}`);
    setText(start, data.running ? 'Apply rate' : 'Start stream');
    if (action === 'start') window.dispatchEvent(new Event('workshop-stream-started'));
  } catch (error) {
    if (refresh !== pending) return;
    setText(summary, 'Source stream: status unavailable');
    summary.dataset.state = 'error';
    setText(status, `${error.message} The producer may still be running. Retry Pause stream or use ./scripts/seed.sh pause.`);
  } finally {
    if (refresh !== pending) return;
    refresh = null;
    busy = false; start.disabled = pause.disabled = false;
    timer = setTimeout(() => update(), 3000);
  }
}
start.addEventListener('click', () => update('start', { rate: Number(rate.value) }));
pause.addEventListener('click', () => update('pause', {}));
panel.addEventListener('keydown', event => event.stopPropagation());
window.addEventListener('pagehide', () => clearTimeout(timer));
window.addEventListener('pageshow', event => { if (event.persisted) update(); });
update(); // Read-only status. The producer starts only on an explicit action.
