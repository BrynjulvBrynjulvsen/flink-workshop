import { setText, renderChanged } from './dom.js';
const configs = {
  filter: { solution: 'filter', title: 'Paid orders', fixtures: ['initial'], hint: 'Run, send initial once, then observe four paid orders. Stop before moving on.' },
  windows: { solution: 'windows', title: 'Revenue windows', fixtures: ['initial', 'advance'], hint: 'Reuse retained initial input. Observe no output before sending advance. Stop the previous filter job first.' },
  late: { solution: 'windows', title: 'Late arrivals', fixtures: ['late'], hint: 'Keep the window job running. Send late only after both window rows appear. Input history shows the late event.' },
  totals: { solution: 'totals', title: 'Running totals', fixtures: [], hint: 'Stop the window job, then run against retained input. The latest row per key includes the late order.' },
  recovery: { solution: 'totals', title: 'Checkpoint recovery', fixtures: ['recovery'], hint: 'Keep the totals job running. Wait for a completed checkpoint, then run docker compose restart taskmanager. Observe the same Job ID and a restored checkpoint before sending recovery.' },
};
const dialog = document.querySelector('#demo-dialog');
const modalStatus = dialog.querySelector('[data-demo-status]');
let inspecting = null;
let mutating = false;
const views = [];

async function request(path, method = 'GET', signal) {
  const response = await fetch('/api/demo/' + path, {
    method, cache: 'no-store', signal: AbortSignal.any([AbortSignal.timeout(method === 'POST' ? 180000 : 30000), ...(signal ? [signal] : [])]),
    ...(method === 'POST' ? { headers: { 'Content-Type': 'application/json', 'X-Workshop-Action': '1' }, body: '{}' } : {}),
  });
  const data = await response.json();
  if (!response.ok) throw new Error(data.error || `HTTP ${response.status}`);
  return data;
}
function shortId(value) {
  return value?.replace(/^live-([a-f0-9]{12})-(\d+)$/, (_, run, number) => `live-${run.slice(-4)}-${number}`);
}
function table(rows) {
  const el = document.createElement('table');
  if (!rows.length) { const p = document.createElement('p'); p.textContent = 'No records observed.'; return p; }
  const columns = [...new Set(rows.flatMap(row => Object.keys(row)))];
  const head = el.createTHead().insertRow();
  for (const column of columns) { const th = document.createElement('th'); th.textContent = column; head.append(th); }
  const body = el.createTBody();
  for (const row of rows) {
    const tr = body.insertRow();
    for (const column of columns) {
      const value = row[column];
      const cell = tr.insertCell();
      cell.textContent = value !== null && typeof value === 'object' ? JSON.stringify(value) : String(value ?? '—');
      cell.title = cell.textContent;
    }
  }
  return el;
}
function raw(title, value) {
  const detail = document.createElement('details');
  const summary = document.createElement('summary'); summary.textContent = title;
  const pre = document.createElement('pre'); pre.textContent = JSON.stringify(value, null, 2);
  detail.append(summary, pre); return detail;
}
function validate(data) {
  if (typeof data.sql !== 'string' || typeof data.setup !== 'string' || typeof data.sampledAt !== 'string'
    || !Array.isArray(data.records) || !Array.isArray(data.input) || !Array.isArray(data.latest)
    || !Number.isInteger(data.recordCount) || !Number.isInteger(data.inputCount)
    || !data.checkpoints || data.records.length > 100 || data.input.length > 100
    || ![...data.records, ...data.input].every(r => r && Number.isInteger(r.offset) && (r.value === null || typeof r.value === 'object'))
    || !data.latest.every(r => r && typeof r === 'object')
    || (data.job && (typeof data.job.jid !== 'string' || typeof data.job.state !== 'string'))) throw new Error('Malformed demo snapshot');
}
function modal(view) {
  const data = view.data;
  dialog.querySelector('h2').textContent = view.config.title;
  dialog.querySelector('[data-demo-hint]').textContent = view.config.hint;
  modalStatus.textContent = view.status.textContent;
  modalStatus.dataset.state = view.status.dataset.state;
  dialog.querySelector('.demo-content').dataset.stale = String(view.stale);
  if (!data) return;
  dialog.querySelector('[data-demo-sql]').textContent = data.sql;
  dialog.querySelector('[data-demo-setup]').textContent = data.setup;
  const job = dialog.querySelector('[data-demo-job]');
  const p = document.createElement('p'); p.textContent = view.jobText();
  job.replaceChildren(p, raw('Inspect job and checkpoint metadata', { job: data.job, checkpoints: data.checkpoints }));
  const output = dialog.querySelector('[data-demo-output]');
  const h = document.createElement('h3'); h.textContent = view.config.solution === 'totals' ? 'Latest value per Kafka key' : 'Actual Kafka output';
  output.replaceChildren(h, table(view.config.solution === 'totals' ? data.latest : data.records.map(r => ({ offset: r.offset, ...r.value }))));
  const note = document.createElement('p'); note.className = 'demo-small';
  note.textContent = `${data.topic}: ${data.recordCount} retained records. History shows the last 100. Output persists across reruns. Deck jobs use a workshop-demo name for separate cancellation.`;
  output.append(note, raw('Kafka output history (keys, values and offsets)', data.records), raw('Input history', data.input));
}
function mount(root) {
  const config = configs[root.dataset.checkpoint];
  const find = key => root.querySelector(`[data-${key}]`);
  const status = root.querySelector('.live-status');
  const expected = root.querySelector('.live-expected');
  const fixtureExpected = expected.textContent;
  let busy = false, watching = false, timer = null, refresh = null;
  const view = { config, status, data: null, stale: false,
    jobText() {
      const d = view.data;
      return d ? `Job: ${d.job?.jid ?? 'none from this deck'} · Completed checkpoint: ${d.checkpoints.completed?.id ?? 'none'} · Restored: ${d.checkpoints.restored?.id ?? 'none'}` : 'No snapshot.';
    },
  };
  function stopWatching(cancelRead = true) {
    watching = false; clearTimeout(timer);
    if (cancelRead && !busy) { const pending = refresh; refresh = null; pending?.abort(); }
    observe.textContent = 'Observe live';
  }
  function render(data) {
    validate(data);
    view.data = data; view.stale = false;
    root.dataset.stale = 'false';
    const continuous = data.hasStream || data.seeder?.running;
    expected.textContent = continuous
      ? 'Continuous input: fixture totals no longer apply. Windows close as event time advances; totals keep updating.'
      : fixtureExpected;
    root.dataset.continuous = String(Boolean(continuous));
    setText(find('flow-input'), `${data.inputCount} retained events`);
    setText(find('flow-job'), data.job?.state ?? 'No demo job');
    setText(find('flow-output'), `${data.recordCount} output records`);
    const inputRows = data.input.slice(-5).map(r => ({ ID: shortId(r.value?.order_id), region: r.value?.region, amount: r.value?.amount, status: r.value?.status, time: r.value?.event_time?.slice(11, 19) }));
    renderChanged(find('live-input'), inputRows, () => table(inputRows));
    const totals = config.solution === 'totals';
    find('output-title').textContent = totals ? 'Latest value per key' : 'Output · latest 5 records';
    const rows = totals ? data.latest.slice(0, 5) : data.records.slice(-5).map(r => r.value || {});
    const outputRows = rows.map(r => totals || config.solution === 'windows'
      ? { ...(config.solution === 'windows' ? { end: r.window_end?.slice(11, 19) } : {}), region: r.region, count: r.order_count, revenue: r.revenue }
      : { ID: shortId(r.order_id), region: r.region, amount: r.amount });
    renderChanged(find('live-output'), outputRows, () => table(outputRows));
    root.querySelector('.live-job').textContent = view.jobText();
  }
  async function update(path, method = 'GET', background = false) {
    if (busy) return;
    if (method === 'POST' && mutating) {
      status.textContent = 'Another slide action is in progress. Wait for it to finish, then refresh.';
      return;
    }
    refresh?.abort();
    const pending = new AbortController(); refresh = pending;
    busy = !background;
    if (method === 'POST') mutating = true;
    if (!background) {
      controls.querySelectorAll('button').forEach(b => b.disabled = true);
      status.dataset.state = 'loading';
      status.textContent = method === 'POST' ? 'Action in progress… SQL submission can take a minute.' : 'Reading cluster and Kafka…';
    }
    try {
      let message = '';
      if (method === 'POST') message = (await request(path, method, pending.signal)).message + ' ';
      const data = await request('solutions/' + config.solution, 'GET', pending.signal);
      if (refresh !== pending) return;
      render(data);
      status.textContent = `${message}${watching ? 'Observing' : 'Snapshot'}: ${view.data.sampledAt}.`;
      status.dataset.state = 'ready';
    } catch (error) {
      if (refresh !== pending) return;
      stopWatching(false); view.stale = true; root.dataset.stale = 'true';
      status.textContent = `${error.message}${view.data ? ' Previous snapshot is stale.' : ' No successful snapshot.'} Inspect before retrying.`;
      status.dataset.state = 'error';
    } finally {
      if (refresh !== pending) return;
      refresh = null;
      busy = false;
      if (method === 'POST') mutating = false;
      controls.querySelectorAll('button').forEach(b => {
        b.disabled = Boolean(b.dataset.fixture && (view.data?.hasStream || view.data?.seeder?.running));
        if (b.dataset.fixture) b.title = b.disabled ? 'Pause and reset the workshop before staged fixtures.' : '';
      });
      if (inspecting === view && dialog.open) modal(view);
      clearTimeout(timer);
      if (watching && root.classList.contains('present')) timer = setTimeout(() => update('', 'GET', true), 2000);
      else if (watching) stopWatching();
    }
  }
  function button(label, fn) {
    const b = document.createElement('button'); b.type = 'button'; b.textContent = label;
    b.addEventListener('click', fn); return b;
  }
  const controls = root.querySelector('.live-actions');
  const observe = button('Observe live', () => {
    if (watching) { stopWatching(); status.textContent = `Observation paused. Last snapshot: ${view.data?.sampledAt ?? 'none'}.`; }
    else { watching = true; observe.textContent = 'Pause observation'; update(''); }
  });
  controls.append(
    button('Run solution', () => update(`solutions/${config.solution}/run`, 'POST')),
    ...config.fixtures.map(f => {
      const b = button(`Send ${f}`, () => update(`fixtures/${f}`, 'POST'));
      b.dataset.fixture = 'true'; return b;
    }),
    observe, button('Refresh', () => update('')),
    button('Inspect SQL', async () => {
      if (watching) stopWatching();
      inspecting = view;
      dialog.querySelector('[data-demo-sql]').textContent = '';
      dialog.querySelector('[data-demo-setup]').textContent = '';
      dialog.querySelector('[data-demo-job]').replaceChildren();
      dialog.querySelector('[data-demo-output]').replaceChildren();
      modal(view); dialog.showModal(); await update('');
    }),
    button('Stop solution', () => update(`solutions/${config.solution}/stop`, 'POST')),
  );
  // Leaving the slide stops observation. Returning never silently reconnects or mutates.
  new MutationObserver(() => {
    if (!root.classList.contains('present') && watching) {
      stopWatching(); status.textContent = `Observation paused. Last snapshot: ${view.data?.sampledAt ?? 'none'}.`;
    }
  }).observe(root, { attributes: true, attributeFilter: ['class'] });
  window.addEventListener('workshop-stream-started', () => {
    if (root.classList.contains('present')) {
      watching = true; observe.textContent = 'Pause observation'; update('');
    }
  });
  window.addEventListener('pagehide', stopWatching);
  return view;
}
for (const root of document.querySelectorAll('[data-checkpoint]')) views.push(mount(root));
dialog.querySelector('[data-demo-close]').addEventListener('click', () => dialog.close());
dialog.addEventListener('keydown', event => event.stopPropagation());
