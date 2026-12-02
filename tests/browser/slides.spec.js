import { test, expect } from '@playwright/test';

const overview = { taskmanagers: 1, 'slots-total': 4, 'slots-available': 3 };
const result = { jobs: [{ name: '<img src=x onerror=alert(1)>', state: 'RUNNING', jid: 'a'.repeat(32) }] };

test('navigation is inert; explicit snapshots render safe text and mark stale data', async ({ page }) => {
  const calls = [];
  let fail = false;
  await page.route('**/api/flink/**', route => {
    calls.push(route.request().url());
    return route.fulfill(fail ? { status: 503, body: 'Unavailable' } : {
      json: route.request().url().endsWith('/overview') ? overview : result,
    });
  });
  await page.goto('/');
  await expect(page.locator('.reveal')).toHaveClass(/ready/);
  await page.goto('/#/cluster-demo');
  expect(calls).toHaveLength(0);
  await page.getByRole('button', { name: 'Refresh cluster' }).click();
  await expect(page.locator('#cluster-status')).toContainText('Snapshot at');
  expect(calls).toHaveLength(2);
  await expect(page.locator('#jobs')).toContainText('<img src=x onerror=alert(1)>');
  await expect(page.locator('#jobs img')).toHaveCount(0);
  await page.keyboard.press('ArrowRight');
  await page.keyboard.press('ArrowLeft');
  expect(calls).toHaveLength(2);
  fail = true;
  await page.getByRole('button', { name: 'Refresh cluster' }).click();
  await expect(page.locator('#cluster-status')).toContainText('is stale');
  await expect(page.locator('#jobs')).toContainText('RUNNING');
  await expect(page.getByRole('button', { name: 'Refresh cluster' })).toBeEnabled();
});

test('malformed snapshots fail visibly and history stays bounded', async ({ page }) => {
  let malformed = true;
  await page.route('**/api/flink/**', route => route.fulfill({ json:
    route.request().url().endsWith('/overview') ? overview : malformed ? { jobs: [{}] }
      : { jobs: Array.from({ length: 30 }, (_, i) => ({ name: `job-${i}`, state: 'RUNNING', jid: String(i) })) },
  }));
  await page.goto('/#/cluster-demo');
  await page.getByRole('button', { name: 'Refresh cluster' }).click();
  await expect(page.locator('#cluster-status')).toContainText('Malformed');
  malformed = false;
  await page.getByRole('button', { name: 'Refresh cluster' }).click();
  await expect(page.locator('#jobs tr')).toHaveCount(20);
  await expect(page.locator('#cluster-status')).toContainText('first 20 jobs');
});

for (const viewport of [{ width: 1440, height: 960 }, { width: 1280, height: 800 }]) {
  test(`all slides fit and capture at ${viewport.width}`, async ({ page }, testInfo) => {
    test.setTimeout(120000);
    await page.setViewportSize(viewport);
    const errors = [];
    const mutations = [];
    page.on('pageerror', error => errors.push(error.message));
    page.on('request', request => {
      if (request.url().includes('/api/') && request.method() !== 'GET') mutations.push(request.url());
    });
    await page.goto('/');
    await expect(page.locator('.reveal')).toHaveClass(/ready/);
    const ids = await page.locator('.slides section[id]').evaluateAll(sections => sections.map(s => s.id));
    expect(ids).toHaveLength(56);
    expect(new Set(ids).size).toBe(ids.length);
    for (const id of ids) {
      await page.goto('/#/' + id);
      const section = page.locator('.slides section.present:not(.stack)');
      await expect(section).toHaveAttribute('id', id);
      await page.waitForTimeout(700);
      const overflow = await section.evaluate(el => {
        const nodes = [...el.children].filter(n => n.tagName !== 'ASIDE');
        return nodes.flatMap(n => {
          const r = n.getBoundingClientRect();
          return r.top < 50 || r.bottom > innerHeight - 45 || r.left < 0 || r.right > innerWidth
            ? [{ tag: n.tagName, top: r.top, bottom: r.bottom, left: r.left, right: r.right }] : [];
        });
      });
      expect(overflow, id).toEqual([]);
      const diagramIssues = await section.locator('.concept-figure svg').evaluateAll(diagrams => diagrams.flatMap(svg => {
        const issues = [];
        if (!svg.querySelector('title')?.textContent || !svg.querySelector('desc')?.textContent) issues.push('Missing diagram description');
        const view = svg.viewBox.baseVal;
        for (const text of svg.querySelectorAll('text')) {
          const bounds = text.getBBox();
          if (bounds.x < 0 || bounds.y < 0 || bounds.x + bounds.width > view.width || bounds.y + bounds.height > view.height)
            issues.push(`Clipped diagram label: ${text.textContent}`);
        }
        return issues;
      }));
      expect(diagramIssues, id).toEqual([]);
      await page.screenshot({ animations: 'disabled', path: testInfo.outputPath(`${id}.png`) });
    }
    expect(errors).toEqual([]);
    expect(mutations).toEqual([]);
  });
}

test('vertical details preserve links and horizontal workshop navigation', async ({ page }) => {
  const mutations = [];
  page.on('request', r => { if (r.url().includes('/api/') && r.method() !== 'GET') mutations.push(r.url()); });
  await page.goto('/#/checkpoint');
  await expect(page.locator('#checkpoint')).toHaveClass(/present/);
  await page.keyboard.press('ArrowDown');
  await expect(page.locator('#checkpoint-barriers')).toHaveClass(/present/);
  await page.keyboard.press('ArrowDown');
  await expect(page.locator('#streams-state')).toHaveClass(/present/);
  await page.getByRole('link', { name: '↑ Back to topic', exact: true }).filter({visible:true}).click();
  await expect(page.locator('#checkpoint')).toHaveClass(/present/);
  await page.keyboard.press('ArrowRight');
  await expect(page.locator('#recovery-scope')).toHaveClass(/present/);
  await page.goto('/#/ai-model-wiring');
  await expect(page.locator('#ai-model-wiring')).toHaveClass(/present/);
  expect(mutations).toEqual([]);
});
