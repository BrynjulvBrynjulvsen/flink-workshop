import { test, expect } from '@playwright/test';

const record = { event_id:'comment-demo-1', fixture_id:'feedback-10', run_id:'demo', attempt_id:'attempt-1',
  original_comment:'Those idiots in support have not answered my refund request for three weeks.',
  status:'ok', inappropriate:true, relevant:false, category:'support', sanitized_text:null,
  reason:'No useful feedback.', raw_response:'{"raw":"kept"}', latency_ms:1200 };
const baseline = () => ({ sampledAt:'2026-11-30 12:00:00 UTC', jobs:{ ai:{ detail:{jid:'a'.repeat(32),state:'RUNNING'},checkpoints:{} }, feedback:null },
  source:{running:false,sent:1,rate:.2,mode:'once',seed:42,size:12,error:null}, inputCount:1,outcomeCount:1,decisionCount:1,input:[],
  medianLatencyMs:1200,sampleDisagreements:1,sampleErrors:0,corpusSize:60,model:'flink-feedback:v1',
  rows:[{record,expected:{inappropriate:true,relevant:true,category:'support'},differences:['relevant: model False, expected True'],
    decision:{route:'irrelevant',feedback_text:null}}] });
const files = {modelfile:'FROM gemma3:4b',schema:{type:'object'},java:'AsyncDataStream.unorderedWait',sql:'INSERT INTO feedback_decisions',setup:'CREATE TABLE enriched_comments'};

test('SQL is the default; changing implementation is inert and provider failure is inspectable', async ({page}) => {
  const mutations=[];
  const failed=baseline();
  failed.jobs.ai.detail.state='FAILED';
  failed.jobs.ai.exceptions={'root-exception':'Ollama HTTP 503'};
  await page.route('**/api/demo/feedback/**',route=>{
    const path=new URL(route.request().url()).pathname;
    if(route.request().method()==='POST') mutations.push(path);
    return route.fulfill({json:path.endsWith('/inspect')?{...files,modelSql:'CREATE MODEL feedback_model',predictionSql:'FROM ML_PREDICT(TABLE model_input, MODEL feedback_model, DESCRIPTOR(comment_json))'}:
      path.endsWith('/snapshot')?failed:{message:'Done'}});
  });
  await page.goto('/#/ai-demo');
  const slide=page.locator('#ai-demo');
  await expect(slide.getByLabel('Inference implementation')).toHaveValue('sql');
  await slide.getByRole('button',{name:'Run inference',exact:true}).click();
  await expect(slide.locator('[data-ai-job]')).toContainText('FAILED');
  expect(mutations).toEqual(['/api/demo/feedback/run']);
  await slide.getByLabel('Inference implementation').selectOption('java');
  expect(mutations).toHaveLength(1);
  await slide.getByRole('button',{name:'Run inference',exact:true}).click();
  await expect.poll(()=>mutations.length).toBe(2);
  expect(mutations[1]).toBe('/api/demo/feedback/run-java');
  await expect(slide.getByRole('button',{name:'Inspect pipeline'})).toBeEnabled();
  await slide.getByRole('button',{name:'Inspect pipeline'}).click();
  const dialog=page.locator('#ai-dialog');
  await dialog.getByText('ML_PREDICT SQL',{exact:true}).click();
  await expect(dialog).toContainText('MODEL feedback_model');
  await dialog.getByText('Jobs and checkpoints',{exact:true}).click();
  await expect(dialog).toContainText('Ollama HTTP 503');
});

test('feedback actions are explicit; model mistakes and raw outputs remain inspectable', async ({ page }) => {
  const calls=[];
  let fail=false;
  await page.route('**/api/demo/feedback/**', route => {
    const path = new URL(route.request().url()).pathname;
    calls.push({path,method:route.request().method(),body:route.request().postDataJSON()});
    if(fail) return route.fulfill({status:503,json:{error:'Ollama unavailable'}});
    return route.fulfill({json:path.endsWith('/inspect')?files:path.endsWith('/snapshot')?baseline():{message:'Done'}});
  });
  await page.goto('/#/ai-demo');
  const slide=page.locator('#ai-demo');
  expect(calls).toHaveLength(0);
  await slide.getByRole('button',{name:'Refresh',exact:true}).click();
  await expect(slide.locator('.ai-results')).toContainText('model False, expected True');
  await expect(slide.locator('.ai-results')).toContainText('No feedback delivered');
  await slide.getByRole('button',{name:'Inspect pipeline'}).click();
  const dialog=page.locator('#ai-dialog');
  await expect(dialog).toBeVisible();
  await dialog.getByText('Modelfile',{exact:true}).click();
  await expect(dialog).toContainText('FROM gemma3:4b');
  await dialog.getByText('Raw response, IDs and output').click();
  await expect(dialog).toContainText('attempt-1');
  await page.keyboard.press('ArrowRight');
  await expect(slide).toHaveClass(/present/);
  await dialog.getByRole('button',{name:'Close feedback inspector'}).click();
  await slide.getByRole('button',{name:'Start / apply rate'}).click();
  await expect(slide.locator('.ai-status')).toContainText('Observing');
  expect(calls.find(c=>c.path.endsWith('/source/start')).body).toEqual({rate:.2,mode:'once',seed:42,size:12});
  await page.goto('/#/ai-exercise');
  const count=calls.length; await page.waitForTimeout(2500); expect(calls).toHaveLength(count);
  await page.goto('/#/ai-demo');
  await expect(slide.getByRole('button',{name:'Observe live',exact:true})).toBeVisible();
  fail=true;
  await slide.getByRole('button',{name:'Refresh',exact:true}).click();
  await expect(slide.locator('.ai-status')).toContainText('Previous data is stale');
  await expect(slide.locator('.ai-results')).toContainText('three weeks');
});

test('comment pause remains available during slow job submission', async ({page}) => {
  let release, pauseSeen=false;
  await page.route('**/api/demo/feedback/**',async route=>{
    const path=new URL(route.request().url()).pathname;
    if(path.endsWith('/run')) await new Promise(resolve=>{release=resolve;});
    if(path.endsWith('/source/pause')) pauseSeen=true;
    return route.fulfill({json:path.endsWith('/snapshot')?baseline():{message:'Done'}});
  });
  await page.goto('/#/ai-demo');
  const slide=page.locator('#ai-demo');
  await slide.getByRole('button',{name:'Run inference',exact:true}).click();
  await expect.poll(()=>Boolean(release)).toBe(true);
  await expect(slide.getByRole('button',{name:'Pause comments',exact:true})).toBeEnabled();
  await slide.getByRole('button',{name:'Pause comments',exact:true}).click();
  await expect.poll(()=>pauseSeen).toBe(true);
  release();
  await expect(slide.getByRole('button',{name:'Run inference',exact:true})).toBeEnabled();
});

for(const width of [1440,1280]) test(`populated feedback slide fits at ${width}`,async({page},testInfo)=>{
  await page.setViewportSize({width,height:width===1280?800:960});
  const data=baseline();
  data.rows=Array.from({length:4},(_,i)=>({...data.rows[0],record:{...record,event_id:`comment-demo-${i}`,original_comment:i?'A useful complaint with inappropriate language.':'<img src=x onerror=alert(1)>'}}));
  await page.route('**/api/demo/feedback/snapshot',r=>r.fulfill({json:data}));
  await page.goto('/#/ai-demo');
  await page.locator('#ai-demo').getByRole('button',{name:'Refresh',exact:true}).click();
  await expect(page.locator('.ai-results img')).toHaveCount(0);
  await expect(page.locator('.ai-results')).toContainText('<img src=x onerror=alert(1)>');
  const overflow=await page.locator('#ai-demo').evaluate(el=>[...el.children].filter(n=>n.tagName!=='ASIDE').filter(n=>{
    const r=n.getBoundingClientRect();return r.top<50||r.bottom>innerHeight-45||r.left<0||r.right>innerWidth;
  }).map(n=>n.className));
  expect(overflow).toEqual([]);
  await page.screenshot({path:testInfo.outputPath('feedback-populated.png')});
});

test('real feedback checkpoint submits jobs and reveals actual model responses',async({page,request},testInfo)=>{
  test.skip(process.env.RUN_LIVE_FEEDBACK!=='1','Requires dedicated stack and local Ollama.');
  test.setTimeout(240000);
  const headers={'Content-Type':'application/json','X-Workshop-Action':'1'};
  try {
    await page.goto('/#/ai-demo');
    const slide=page.locator('#ai-demo');
    await slide.getByRole('button',{name:'Run inference',exact:true}).click();
    await expect(slide.locator('[data-ai-job]')).toContainText('RUNNING',{timeout:120000});
    await slide.getByRole('button',{name:'Run SQL',exact:true}).click();
    await expect(slide.locator('[data-ai-sql]')).toContainText('RUNNING',{timeout:120000});
    await slide.locator('[data-ai-rate]').selectOption('5');
    await slide.locator('[data-ai-mode]').selectOption('loop');
    await slide.getByRole('button',{name:'Start / apply rate'}).click();
    await expect.poll(async()=> (await (await request.get('/api/demo/feedback/snapshot')).json()).source.sent,
      {timeout:30000}).toBeGreaterThanOrEqual(14);
    await slide.getByRole('button',{name:'Pause comments',exact:true}).click();
    await expect(slide.locator('[data-ai-input]')).toContainText('paused',{timeout:30000});
    const current=await (await request.get('/api/demo/feedback/snapshot')).json();
    const run=current.source.runId;
    const inputs=current.input.filter(r=>r.value.run_id===run);
    expect(new Set(inputs.slice(0,12).map(r=>r.value.fixture_id)).size).toBe(12);
    expect(inputs.length).toBeGreaterThanOrEqual(14);
    expect(new Set(inputs.map(r=>r.value.event_id)).size).toBe(inputs.length);
    await expect.poll(async()=> (await (await request.get('/api/demo/feedback/snapshot')).json()).rows.some(r=>r.record.run_id===run&&r.decision),
      {timeout:120000}).toBe(true);
    await expect(slide.locator('.ai-results')).toContainText('Expected:',{timeout:15000});
    await page.screenshot({path:testInfo.outputPath('feedback-real.png')});
    await slide.getByRole('button',{name:'Inspect pipeline'}).click();
    await page.locator('#ai-dialog').getByText('Modelfile',{exact:true}).click();
    await expect(page.locator('#ai-dialog')).toContainText('FROM gemma3:4b');
    await page.screenshot({path:testInfo.outputPath('feedback-inspector-real.png')});
  } finally {
    for(const path of ['feedback/source/pause','feedback/stop','solutions/feedback/stop'])
      await request.post('/api/demo/'+path,{headers,data:{}});
  }
});
