import {test, expect} from '@playwright/test';

const source = {running:false, rate:5, sent:0, error:null};
const feedback = {sampledAt:'sample', jobs:{ai:null, feedback:null}, source,
  inputCount:1, outcomeCount:1, decisionCount:1, input:[], medianLatencyMs:null,
  sampleDisagreements:0, sampleErrors:0,
  rows:[{record:{event_id:'event-1',fixture_id:'feedback-06',attempt_id:'attempt-1',
    original_comment:'The moon looks beautiful tonight.',status:'ok',relevant:false,inappropriate:false,category:'other'},
    expected:{relevant:false,inappropriate:false,category:'other'},differences:[],decision:{route:'irrelevant',feedback_text:null}}]};
const orders = {sampledAt:'sample',sql:'INSERT INTO paid_orders SELECT * FROM orders',setup:'CREATE TABLE orders',
  topic:'paid-orders',job:{jid:'a'.repeat(32),state:'RUNNING'},checkpoints:{},inputCount:1,recordCount:1,latest:[],
  input:[{offset:0,value:{order_id:'o-1',region:'Oslo',amount:50,status:'PAID',event_time:'2026-01-01T12:00:00'}}],
  records:[{offset:0,value:{order_id:'o-1',region:'Oslo',amount:50}}]};

for (const config of [
  {id:'ai-demo',path:'feedback/snapshot',data:feedback,status:'.ai-status',row:'.ai-results tbody tr',action:'Run inference'},
  {id:'filter-demo',path:'solutions/filter',data:orders,status:'.live-status',row:'[data-live-output] tbody tr',action:'Run solution'},
]) test(`${config.id} polls quietly, preserves unchanged rows and accepts actions during a read`,async({page})=>{
  let reads=0, release, mutations=0;
  await page.route('**/api/demo/**',async route=>{
    if(route.request().url().includes('/seed/')) return route.fulfill({json:source});
    if(route.request().method()==='POST') { mutations++; return route.fulfill({json:{message:'Action complete'}}); }
    const number=++reads;
    if(number===2) await new Promise(resolve=>{release=resolve;});
    await route.fulfill({json:{...config.data,sampledAt:`sample-${number}`}}).catch(()=>{});
  });
  await page.goto('/#/'+config.id);
  const slide=page.locator('#'+config.id);
  await slide.getByRole('button',{name:'Observe live',exact:true}).click();
  await expect(slide.locator(config.status)).toContainText('sample-1');
  await slide.locator(config.row).first().evaluate(el=>{window.observedRow=el;});
  await expect.poll(()=>Boolean(release)).toBe(true);
  await expect(slide.getByRole('button',{name:config.action,exact:true})).toBeEnabled();
  await expect(slide.getByRole('button',{name:'Pause observation',exact:true})).toBeEnabled();
  await expect(slide.locator(config.status)).toContainText('sample-1');
  // A user action supersedes the slow background read instead of being ignored.
  await slide.getByRole('button',{name:config.action,exact:true}).click();
  await expect.poll(()=>mutations).toBe(1);
  await expect(slide.locator(config.status)).toContainText('sample-3');
  release();
  await page.waitForTimeout(150);
  await expect(slide.locator(config.status)).toContainText('sample-3');
  expect(await slide.locator(config.row).first().evaluate(el=>el===window.observedRow)).toBe(true);
  await slide.getByRole('button',{name:'Pause observation',exact:true}).click();
  const stopped=reads;
  await page.waitForTimeout(2200);
  expect(reads).toBe(stopped);
});

test('pausing observation cancels an in-flight read without changing the paused status',async({page})=>{
  let reads=0,release;
  await page.route('**/api/demo/feedback/snapshot',async route=>{
    reads++;
    if(reads===2) await new Promise(resolve=>{release=resolve;});
    await route.fulfill({json:feedback}).catch(()=>{});
  });
  await page.goto('/#/ai-demo');
  const slide=page.locator('#ai-demo');
  await slide.getByRole('button',{name:'Observe live',exact:true}).click();
  await expect.poll(()=>Boolean(release)).toBe(true);
  await slide.getByRole('button',{name:'Pause observation',exact:true}).click();
  release();
  await expect(slide.locator('.ai-status')).toContainText('Observation paused');
  await page.waitForTimeout(2200);
  expect(reads).toBe(2);
  await expect(slide.locator('.ai-status')).toContainText('Observation paused');
});

test('source status polling keeps controls enabled and cannot overwrite a newer action',async({page})=>{
  let reads=0,release,paused=false;
  await page.route('**/api/demo/seed/**',async route=>{
    if(route.request().method()==='POST') {paused=true;return route.fulfill({json:source});}
    reads++;
    if(reads===2) {
      await new Promise(resolve=>{release=resolve;});
      return route.fulfill({json:{...source,sent:999}}).catch(()=>{});
    }
    return route.fulfill({json:source});
  });
  await page.goto('/');
  await page.locator('#seed-panel summary').click();
  await expect.poll(()=>Boolean(release)).toBe(true);
  const pause=page.getByRole('button',{name:'Pause stream',exact:true});
  await expect(pause).toBeEnabled();
  await pause.click();
  await expect.poll(()=>paused).toBe(true);
  release();
  await page.waitForTimeout(150);
  await expect(page.locator('[data-seed-status]')).toContainText('0 acknowledged');
});

test('leaving a nested window demo vertically pauses observation',async({page})=>{
  let reads=0,mutations=0;
  await page.route('**/api/demo/**',route=>{
    if(route.request().method()!=='GET') mutations++;
    if(route.request().url().includes('/seed/')) return route.fulfill({json:source});
    reads++;
    return route.fulfill({json:orders});
  });
  await page.goto('/#/window-demo');
  const slide=page.locator('#window-demo');
  await slide.getByRole('button',{name:'Observe live',exact:true}).click();
  await expect(slide.locator('.live-status')).toContainText('sample');
  await slide.locator('h2').click();
  await page.keyboard.press('ArrowDown');
  await expect(page.locator('#window-progress')).toHaveClass(/present/);
  await expect(slide.getByRole('button',{name:'Observe live',exact:true,includeHidden:true})).toHaveCount(1);
  const stopped=reads;
  await page.waitForTimeout(2300);
  expect(reads).toBe(stopped);
  await page.keyboard.press('ArrowUp');
  await expect(slide).toHaveClass(/present/);
  await expect(slide.getByRole('button',{name:'Observe live',exact:true})).toBeVisible();
  expect(mutations).toBe(0);
});
