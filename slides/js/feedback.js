const root = document.querySelector('#ai-demo');
const dialog = document.querySelector('#ai-dialog');
const find = key => root.querySelector(`[data-ai-${key}]`);
const status = root.querySelector('.ai-status');
let snapshot = null, watching = false, busy = false, pausing = false, timer = null, previous = null;
const paths = { check: 'feedback/model', warm: 'feedback/warm', run: 'feedback/run',
  sql: 'solutions/feedback/run', stop: 'feedback/stop', 'stop-sql': 'solutions/feedback/stop' };
async function api(path, method = 'GET', body = {}) {
  const response = await fetch('/api/demo/' + path, { method, cache: 'no-store',
    signal: AbortSignal.timeout(method === 'POST' ? 180000 : 40000),
    ...(method === 'POST' ? { headers: {'Content-Type':'application/json','X-Workshop-Action':'1'}, body: JSON.stringify(body) } : {}),
  });
  const value = await response.json();
  if (!response.ok) throw new Error(value.error || `HTTP ${response.status}`);
  return value;
}
function node(tag, text, cls) {
  const el = document.createElement(tag); el.textContent = text;
  if (cls) el.className = cls;
  return el;
}
function flags(v) { return `Inappropriate: ${v.inappropriate ?? '—'} · Useful: ${v.relevant ?? '—'} · ${v.category ?? '—'}`; }
function rows(container, items, detailed = false) {
  container.replaceChildren();
  for (const row of items) {
    const v = row.record, tr = document.createElement('tr');
    tr.dataset.disagreement = String(row.differences.length > 0);
    const original = tr.insertCell(); original.append(node('p', v.original_comment));
    original.append(node('small', `${v.fixture_id} · ${v.event_id.split('-').slice(-2).join('-')}`));
    const model = tr.insertCell(); model.append(node('p', v.status === 'ok' ? flags(v) : 'Inference error', 'ai-flags'));
    if (find('expected').checked) model.append(node('small', 'Expected: ' + flags(row.expected)));
    const output = tr.insertCell();
    output.append(node('p', row.decision ? `${row.decision.route}: ${row.decision.feedback_text ?? 'No feedback delivered'}` : 'SQL result pending or outside sampled history'));
    if (v.status !== 'ok') output.append(node('p', v.error, 'ai-issue'));
    if (find('expected').checked) for (const difference of row.differences) output.append(node('small', difference, 'ai-issue'));
    if (detailed) {
      model.append(node('p', `Model rewrite: ${v.sanitized_text ?? 'null'}`), node('p', `Reason: ${v.reason ?? 'none'}`));
      output.append(detail('Raw response, IDs and output', row));
    }
    container.append(tr);
  }
  if (!items.length) { const tr = container.insertRow(); const td = tr.insertCell(); td.colSpan = 3; td.textContent = 'No inference outcomes observed yet.'; }
}
function detail(title, value) {
  const el = document.createElement('details');
  el.append(node('summary', title), node('pre', typeof value === 'string' ? value : JSON.stringify(value, null, 2)));
  return el;
}
function render(data) {
  if (!Array.isArray(data.rows) || data.rows.length > 100 || !Array.isArray(data.input)
      || data.input.length > 100 || !data.source || !data.jobs || !Number.isInteger(data.outcomeCount)) throw new Error('Malformed feedback snapshot');
  snapshot = data; root.dataset.stale = 'false';
  find('input').textContent = `${data.inputCount} records · ${data.source.running ? 'seeding' : 'paused'}`;
  find('job').textContent = `${data.jobs.ai?.detail.state ?? 'No job'} · ${data.outcomeCount} attempts`;
  find('sql').textContent = `${data.jobs.feedback?.detail.state ?? 'No job'} · ${data.decisionCount} records`;
  let throughput = '';
  const at = performance.now();
  if (watching && previous && data.outcomeCount >= previous.count) throughput = ` · observed ${((data.outcomeCount - previous.count) / ((at - previous.at) / 1000)).toFixed(1)} attempts/s`;
  previous = watching ? { count: data.outcomeCount, at } : null;
  root.querySelector('.ai-metrics').textContent = `Last ${data.rows.length} attempts: ${data.sampleDisagreements} disagreements · ${data.sampleErrors} errors · median ${data.medianLatencyMs == null ? '—' : (data.medianLatencyMs/1000).toFixed(2)+'s'}${throughput}. Source run: ${data.source.sent} sent${data.source.error ? ' · '+data.source.error : ''}.`;
  rows(root.querySelector('.ai-results tbody'), data.rows.slice(0, 4));
}
function pauseObservation() {
  watching = false; clearTimeout(timer); previous = null;
  find('observe').textContent = 'Observe live';
}
async function update(path, method = 'GET', body = {}) {
  if (busy) return;
  busy = true;
  root.querySelectorAll('button').forEach(b => b.disabled = true);
  find('pause').disabled = pausing; // Pausing input remains available during slow job submission.
  status.textContent = method === 'POST' ? 'Action in progress…' : 'Reading actual pipeline state…';
  try {
    let message = '';
    if (path) { const response = await api(path, method, body); message = response.message || 'Action complete.'; }
    render(await api('feedback/snapshot'));
    status.textContent = `${message} ${watching ? 'Observing' : 'Snapshot'}: ${snapshot.sampledAt}.`;
  } catch (error) {
    pauseObservation(); root.dataset.stale = 'true';
    status.textContent = `${error.message} Previous data is stale. An action may still be running; inspect before retrying.`;
  } finally {
    busy = false; root.querySelectorAll('button').forEach(b => b.disabled = false);
    find('pause').disabled = pausing;
    clearTimeout(timer);
    if (watching && root.classList.contains('present') && !dialog.open) timer = setTimeout(() => update(), 2000);
    else if (watching) pauseObservation();
  }
}
root.querySelectorAll('[data-ai-action]').forEach(button => button.addEventListener('click', () =>
  update(paths[button.dataset.aiAction], button.dataset.aiAction === 'check' ? 'GET' : 'POST')));
find('start').addEventListener('click', () => {
  watching = true; find('observe').textContent = 'Pause observation';
  update('feedback/source/start', 'POST', { rate: Number(find('rate').value), mode: find('mode').value,
    seed: Number(find('seed').value), size: Number(find('size').value) });
});
find('pause').addEventListener('click', async () => {
  if (pausing) return;
  pausing = true; find('pause').disabled = true;
  try {
    await api('feedback/source/pause', 'POST');
    if (!busy) render(await api('feedback/snapshot'));
    status.textContent = 'Comments paused; any in-flight inference can finish.';
  } catch (error) {
    root.dataset.stale = 'true';
    status.textContent = `Pause failed: ${error.message}. The source may still be running.`;
  } finally { pausing = false; find('pause').disabled = false; }
});
find('refresh').addEventListener('click', () => update());
find('observe').addEventListener('click', () => {
  if (watching) { pauseObservation(); status.textContent = 'Observation paused; source and jobs are unchanged.'; }
  else { watching = true; find('observe').textContent = 'Pause observation'; update(); }
});
find('expected').addEventListener('change', () => { if (snapshot) render(snapshot); });
find('inspect').addEventListener('click', async () => {
  pauseObservation(); dialog.showModal();
  const content = dialog.querySelector('[data-ai-details]'); content.replaceChildren(node('p', 'Reading pipeline files and outcomes…'));
  try {
    const [files, data] = await Promise.all([api('feedback/inspect'), api('feedback/snapshot')]);
    render(data);
    const table = document.createElement('table'); const body = table.createTBody(); rows(body, data.rows, true);
    content.replaceChildren(detail('Solution SQL', files.sql), detail('Table setup', files.setup),
      detail('Modelfile', files.modelfile), detail('Response schema', files.schema),
      detail('Java async operator', files.java), detail('Jobs and checkpoints', data.jobs),
      detail('Source status and recent input', { source: data.source, input: data.input }),
      node('h3', 'Recent inference attempts and observed SQL decisions'), table);
  } catch (error) { content.replaceChildren(node('p', `Inspection failed: ${error.message}`)); }
});
dialog.querySelector('[data-ai-close]').addEventListener('click', () => dialog.close());
dialog.addEventListener('keydown', event => event.stopPropagation());
new MutationObserver(() => {
  if (!root.classList.contains('present')) pauseObservation();
}).observe(root, {attributes: true, attributeFilter: ['class']});
window.addEventListener('pagehide', pauseObservation);
