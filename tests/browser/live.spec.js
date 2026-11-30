import { test, expect } from '@playwright/test';

// Opt-in follow-up to demo_smoke.py on its staged, isolated test stack.
test('real deck submits, observes, inspects and stops the staged totals solution', async ({ page, request }, testInfo) => {
  test.skip(process.env.RUN_LIVE_DEMO !== '1', 'Requires a dedicated stack after tests/demo_smoke.py');
  test.setTimeout(180000);
  const baseline = await (await request.get('/api/demo/solutions/totals')).json();
  expect(baseline.inputCount).toBe(8);
  const jobs = await (await request.get('/api/flink/jobs')).json();
  expect(jobs.jobs.filter(j => !['FINISHED', 'FAILED', 'CANCELED'].includes(j.state))).toHaveLength(0);
  try {
    await page.goto('/#/totals-exercise');
    const slide = page.locator('#totals-exercise');
    await slide.getByRole('button', { name: 'Run solution', exact: true }).click();
    await expect(slide.locator('[data-flow-job]')).toHaveText('RUNNING', { timeout: 120000 });
    await slide.getByRole('button', { name: 'Observe live' }).click();
    await expect(slide.locator('[data-live-output]')).toContainText('1224', { timeout: 30000 });
    await expect(slide.locator('[data-live-output]')).toContainText('Bergen');
    await page.screenshot({ path: testInfo.outputPath('real-totals.png') });
    await slide.getByRole('button', { name: 'Inspect SQL' }).click();
    await expect(page.locator('[data-demo-sql]')).toContainText('INSERT INTO region_totals');
    await expect(page.locator('[data-demo-output]')).toContainText('1224');
    await page.screenshot({ path: testInfo.outputPath('real-sql-inspector.png') });
    await page.getByRole('button', { name: 'Close solution demo' }).click();
    await slide.getByRole('button', { name: 'Stop solution', exact: true }).click();
    await expect(slide.locator('[data-flow-job]')).toHaveText('CANCELED', { timeout: 30000 });
  } finally {
    await request.post('/api/demo/solutions/totals/stop', { headers: { 'Content-Type': 'application/json', 'X-Workshop-Action': '1' }, data: {} });
  }
});
