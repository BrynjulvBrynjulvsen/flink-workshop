import { test, expect } from '@playwright/test';

const sample = () => ({
  sql: "INSERT INTO paid_orders SELECT order_id, region, amount FROM orders WHERE status = 'PAID';",
  setup: "SET 'execution.target' = 'remote';",
  sampledAt: '2026-11-28 12:00:00 UTC', topic: 'paid-orders',
  job: { jid: 'a'.repeat(32), state: 'RUNNING' }, checkpoints: { completed: { id: 3 } },
  inputCount: 5, recordCount: 4, latest: [],
  input: Array.from({ length: 5 }, (_, i) => ({ offset: i, key: null, value: { order_id: `o-${i + 1}`, region: 'Oslo', amount: 50, status: i === 4 ? 'CANCELLED' : 'PAID', event_time: '2026-01-01T12:00:08' } })),
  records: Array.from({ length: 4 }, (_, i) => ({ offset: i, key: null, value: { order_id: `o-${i + 1}`, region: 'Oslo', amount: 50 } })),
});

test('checkpoint actions are explicit; duplicate clicks blocked; inspection safe; failures stale', async ({ page }, testInfo) => {
  const calls = []; let fail = false;
  const data = sample(); data.records[0].value.region = '<img src=x onerror=alert(1)>';
  await page.route('**/api/demo/**', async route => {
    if (route.request().url().includes('/seed/')) return route.fulfill({ json: { running: false, rate: 5, sent: 0, error: null } });
    calls.push([route.request().method(), new URL(route.request().url()).pathname]);
    if (fail) return route.fulfill({ status: 503, json: { error: 'Broker unavailable' } });
    if (route.request().method() === 'POST') {
      await new Promise(resolve => setTimeout(resolve, 250));
      return route.fulfill({ json: { message: 'Solution running.' } });
    }
    return route.fulfill({ json: data });
  });
  await page.goto('/#/filter-demo');
  const slide = page.locator('#filter-demo');
  await expect(slide).toHaveClass(/present/);
  expect(calls).toEqual([]);
  await slide.getByRole('button', { name: 'Run solution', exact: true }).click();
  await expect(slide.getByRole('button', { name: 'Run solution', exact: true })).toBeDisabled();
  await expect(slide.locator('.live-status')).toContainText('Solution running');
  expect(calls.filter(c => c[0] === 'POST')).toEqual([['POST', '/api/demo/solutions/filter/run']]);
  await expect(slide.locator('[data-live-output]')).toContainText('<img src=x onerror=alert(1)>');
  await expect(slide.locator('[data-live-output] img')).toHaveCount(0);
  await slide.getByRole('button', { name: 'Inspect SQL' }).click();
  await expect(page.getByRole('dialog')).toBeVisible();
  await expect(page.locator('[data-demo-sql]')).toContainText('INSERT INTO');
  await page.keyboard.press('ArrowRight');
  await expect(slide).toHaveClass(/present/);
  await page.screenshot({ path: testInfo.outputPath('inspect-sql.png') });
  await page.getByRole('button', { name: 'Close solution demo' }).click();
  fail = true;
  await slide.getByRole('button', { name: 'Refresh', exact: true }).click();
  await expect(slide.locator('.live-status')).toContainText('Previous snapshot is stale');
  await expect(slide.locator('[data-live-output]')).toContainText('o-1');
  await expect(slide).toHaveAttribute('data-stale', 'true');
});

test('observation polls only after opt-in and stops on navigation or errors', async ({ page }) => {
  let calls = 0; let fail = false;
  await page.route('**/api/demo/**', route => {
    if (route.request().url().includes('/seed/')) return route.fulfill({ json: { running: false, rate: 5, sent: 0, error: null } });
    calls++;
    expect(route.request().method()).toBe('GET');
    return route.fulfill(fail ? { status: 503, json: { error: 'Disconnected' } } : { json: sample() });
  });
  await page.goto('/#/filter-demo');
  const slide = page.locator('#filter-demo');
  await slide.getByRole('button', { name: 'Observe live' }).click();
  await expect.poll(() => calls).toBeGreaterThan(1);
  await page.keyboard.press('ArrowRight');
  const stopped = calls;
  await page.waitForTimeout(2400);
  expect(calls).toBe(stopped);
  await page.keyboard.press('ArrowLeft');
  await expect(slide.getByRole('button', { name: 'Observe live' })).toBeVisible();
  expect(calls).toBe(stopped);
  fail = true;
  await slide.getByRole('button', { name: 'Observe live' }).click();
  await expect(slide.locator('.live-status')).toContainText('Disconnected');
  const failed = calls;
  await page.waitForTimeout(2400);
  expect(calls).toBe(failed);
});

for (const width of [1280, 1440]) {
  test(`populated checkpoint views fit at ${width}`, async ({ page }, testInfo) => {
    await page.setViewportSize({ width, height: width === 1280 ? 800 : 960 });
    await page.route('**/api/demo/**', route => route.fulfill({ json: route.request().url().includes('/seed/') ? { running: false, rate: 5, sent: 0, error: null } : sample() }));
    for (const id of ['filter-demo', 'window-demo', 'late-predict', 'totals-exercise', 'recovery-demo']) {
      await page.goto('/#/' + id);
      const slide = page.locator('#' + id);
      await slide.getByRole('button', { name: 'Refresh', exact: true }).click();
      await expect(slide.locator('.live-status')).toContainText('Snapshot');
      await page.waitForTimeout(700);
      expect(await slide.evaluate(el => [...el.children].filter(e => e.tagName !== 'ASIDE').every(e => {
        const r = e.getBoundingClientRect(); return r.top >= 50 && r.bottom <= innerHeight - 45 && r.left >= 0 && r.right <= innerWidth;
      }))).toBe(true);
      expect(await slide.locator('.live-tables > div').first().evaluate(el => el.scrollHeight <= el.clientHeight)).toBe(true);
      await page.screenshot({ path: testInfo.outputPath(id + '.png'), animations: 'disabled' });
    }
  });
}
