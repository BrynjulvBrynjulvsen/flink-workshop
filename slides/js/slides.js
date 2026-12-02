
import { initializeDeck } from '/kafka-demo/js/deck.js';
const button = document.querySelector('#refresh-cluster');
const status = document.querySelector('#cluster-status');
const summary = document.querySelector('#cluster-summary');
const jobs = document.querySelector('#jobs');
let sampledAt = null;
async function request(path) {
  const response = await fetch(path, { signal: AbortSignal.timeout(8000), cache: 'no-store' });
  if (!response.ok) throw new Error(`HTTP ${response.status}`);
  return response.json();
}
button.addEventListener('click', async () => {
  button.disabled = true;
  status.textContent = 'Requesting cluster snapshot…';
  status.dataset.state = 'loading';
  try {
    const [overview, result] = await Promise.all([
      request('/api/flink/overview'), request('/api/flink/jobs'),
    ]);
    if (!Number.isInteger(overview.taskmanagers) || !Number.isInteger(overview['slots-total'])
      || !Number.isInteger(overview['slots-available']) || !Array.isArray(result.jobs)
      || !result.jobs.every(j => j && typeof j.name === 'string' && typeof j.state === 'string'
        && typeof j.jid === 'string')) throw new Error('Malformed cluster snapshot');
    sampledAt = new Date().toLocaleTimeString();
    summary.textContent = `${overview.taskmanagers} TaskManager(s), ${overview['slots-total']} total slots, ${overview['slots-available']} available slots. ${result.jobs.length} job(s) reported.`;
    const rows = result.jobs.slice(0, 20).map(job => {
      const tr = document.createElement('tr');
      for (const value of [job.name, job.state, job.jid]) {
        const td = document.createElement('td'); td.textContent = value; tr.append(td);
      }
      return tr;
    });
    if (!rows.length) {
      const row = document.createElement('tr');
      const cell = document.createElement('td'); cell.colSpan = 3;
      cell.textContent = 'No jobs. Run a solution demo or submit SQL from the terminal.'; row.append(cell); rows.push(row);
    }
    jobs.replaceChildren(...rows);
    status.textContent = `Snapshot at ${sampledAt}. Refresh to update.${result.jobs.length > 20 ? ' Showing the first 20 jobs.' : ''}`;
    status.dataset.state = 'ready';
  } catch (error) {
    status.textContent = `Unavailable: ${error.message}.${sampledAt ? ` Previous snapshot from ${sampledAt} is stale.` : ' No successful snapshot.'}`;
    status.dataset.state = 'error';
  } finally { button.disabled = false; }
});
try { await initializeDeck({ slideNumber: 'h.v', navigationMode: 'default' }); }
catch (error) {
  status.textContent = `Slide framework failed to load: ${error.message}`;
  document.querySelector('.reveal').style.overflow = 'auto';
}
