import { test, expect } from '@playwright/test';

test('source controls are explicit, change rate, pause, and surface uncertain status', async ({ page }, testInfo) => {
  const writes = []; let fail = false;
  let state = { running: false, rate: 5, sent: 0, error: null };
  await page.route('**/api/demo/seed/**', route => {
    if (fail) return route.fulfill({ status: 503, json: { error: 'Producer unavailable' } });
    if (route.request().method() === 'POST') {
      const action = route.request().url().split('/').pop();
      writes.push(action);
      state = { ...state, running: action === 'start', rate: action === 'start' ? route.request().postDataJSON().rate : state.rate };
    }
    return route.fulfill({ json: state });
  });
  await page.goto('/#/welcome');
  await expect(page.locator('#seed-panel summary')).toContainText('paused');
  expect(writes).toEqual([]);
  await page.locator('#seed-panel summary').click();
  await page.getByLabel('Events per second').selectOption('20');
  await page.getByRole('button', { name: 'Start stream', exact: true }).click();
  await expect(page.locator('#seed-panel summary')).toContainText('20/s');
  await page.getByLabel('Events per second').selectOption('1');
  await page.getByRole('button', { name: 'Apply rate', exact: true }).click();
  await expect(page.locator('#seed-panel summary')).toContainText('1/s');
  await page.getByRole('button', { name: 'Pause stream', exact: true }).click();
  await expect(page.locator('#seed-panel summary')).toContainText('paused');
  expect(writes).toEqual(['start', 'start', 'pause']);
  await page.setViewportSize({ width: 1280, height: 800 });
  await page.screenshot({ path: testInfo.outputPath('stream-controls.png') });
  fail = true;
  await expect(page.locator('#seed-panel summary')).toContainText('unavailable', { timeout: 6000 });
  await expect(page.locator('[data-seed-status]')).toContainText('may still be running');
});

test('continuous snapshots replace fixture predictions and show latest bounded data', async ({ page }, testInfo) => {
  await page.route('**/api/demo/seed/**', route => route.fulfill({ json: { running: false, rate: 5, sent: 1200, error: null } }));
  await page.route('**/api/demo/solutions/**', route => route.fulfill({ json: {
    sql: 'INSERT INTO paid_orders SELECT * FROM orders;', setup: '', sampledAt: '2026-11-29 12:00:00 UTC',
    job: { jid: 'b'.repeat(32), state: 'RUNNING' }, checkpoints: {}, inputCount: 1200, recordCount: 960,
    hasStream: true, seeder: { running: false }, latest: [], topic: 'paid-orders',
    input: Array.from({ length: 100 }, (_, i) => ({ offset: 1100 + i, key: null, value: { order_id: `live-123456789abc-${i}`, region: 'Trondheim', status: i % 5 === 0 ? 'CANCELLED' : 'PAID', amount: 105, event_time: '2026-11-29T12:00:00.000' } })),
    records: Array.from({ length: 100 }, (_, i) => ({ offset: 860 + i, key: null, value: { order_id: `live-123456789abc-${i}`, region: 'Trondheim', amount: 105 } })),
  } }));
  await page.setViewportSize({ width: 1280, height: 800 });
  await page.goto('/#/filter-demo');
  const slide = page.locator('#filter-demo');
  await slide.getByRole('button', { name: 'Refresh', exact: true }).click();
  await expect(slide.locator('.live-expected')).toContainText('fixture totals no longer apply');
  await expect(slide.locator('[data-live-input] tbody tr')).toHaveCount(5);
  await expect(slide.getByRole('button', { name: 'Send initial' })).toBeDisabled();
  await expect(slide.locator('[data-live-input]')).toContainText('live-9abc-99');
  expect(await slide.locator('.live-tables > div').first().evaluate(el => el.scrollHeight <= el.clientHeight)).toBe(true);
  await page.screenshot({ path: testInfo.outputPath('continuous-input.png') });
});

test('real source controls start and pause a continuously observed filter', async ({ page, request }, testInfo) => {
  test.skip(process.env.RUN_LIVE_STREAM !== '1', 'Opt-in on a dedicated stack after stream_smoke.py');
  test.setTimeout(180000);
  const before = await (await request.get('/api/demo/solutions/filter')).json();
  expect(before.hasStream).toBe(true);
  const seed = await (await request.get('/api/demo/seed/status')).json();
  expect(seed.running).toBe(false);
  try {
    await page.goto('/#/filter-demo');
    const slide = page.locator('#filter-demo');
    await slide.getByRole('button', { name: 'Run solution', exact: true }).click();
    await expect(slide.locator('[data-flow-job]')).toHaveText('RUNNING', { timeout: 120000 });
    await page.locator('#seed-panel summary').click();
    await page.getByRole('button', { name: 'Start stream', exact: true }).click();
    await expect(page.locator('#seed-panel summary')).toContainText('5/s');
    await page.locator('#seed-panel summary').click();
    await expect(slide.getByRole('button', { name: 'Pause observation' })).toBeVisible();
    await expect.poll(async () => Number((await slide.locator('[data-flow-input]').textContent()).split(' ')[0])).toBeGreaterThan(before.inputCount);
    await page.locator('#seed-panel summary').click();
    await page.getByRole('button', { name: 'Pause stream', exact: true }).click();
    await expect(page.locator('#seed-panel summary')).toContainText('paused');
    await page.locator('#seed-panel summary').click();
    await page.screenshot({ path: testInfo.outputPath('real-stream.png') });
    await slide.getByRole('button', { name: 'Stop solution', exact: true }).click();
    await expect(slide.locator('[data-flow-job]')).toHaveText('CANCELED', { timeout: 30000 });
  } finally {
    const headers = { 'Content-Type': 'application/json', 'X-Workshop-Action': '1' };
    await request.post('/api/demo/seed/pause', { headers, data: {} });
    await request.post('/api/demo/solutions/filter/stop', { headers, data: {} });
  }
});
