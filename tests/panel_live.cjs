// Read-only smoke check of the deployed panel while X is deliberately stopped.
const {chromium}=require('playwright');
const fs=require('node:fs'),path=require('node:path'),assert=require('node:assert/strict');
(async()=>{
 const base=process.env.XENGINE_PANEL_URL||'http://192.168.100.162:8080';
 const output=process.env.XENGINE_TEST_OUTPUT||'build/panel-live';fs.mkdirSync(output,{recursive:true});
 const browser=await chromium.launch({headless:true});const errors=[],writes=[];
 try{
  const page=await browser.newPage({viewport:{width:1440,height:1000},timezoneId:'Asia/Shanghai'});
  page.on('pageerror',e=>errors.push(String(e)));
  page.on('request',r=>{if(!['GET','HEAD'].includes(r.method()))writes.push(r.url())});
  const status=await page.request.get(base+'/api/status');assert.equal(status.status(),200);
  const value=await status.json();assert.equal(value.backend.available,false);assert.equal(value.valid_data,false);assert.equal(value.running,false);
  assert.equal((await page.request.get(base+'/health/live')).status(),200);
  assert.equal((await page.request.get(base+'/health/ready')).status(),503);
  await page.goto(base);await page.waitForFunction(()=>document.querySelector('#connection').textContent==='X-engine已停止');
  assert.equal(await page.locator('#verdict').textContent(),'没有实时合格结论');assert.equal(await page.locator('#errors').textContent(),'—');
  for(const id of ['start','stop','read','apply','zero','recordStart','recordStop'])assert.ok(await page.locator('#'+id).isDisabled(),id);
  assert.equal(await page.locator('#phasePlot svg').count(),0);assert.ok(!(await page.locator('#notice').textContent()).includes('error sending request'));
  assert.equal(await page.locator('#backendInfo a').getAttribute('href'),'http://192.168.99.119/');
  await page.screenshot({path:path.join(output,'deployed-desktop.png'),fullPage:true});
  await page.setViewportSize({width:390,height:844});await page.waitForTimeout(300);
  assert.ok(await page.evaluate(()=>document.documentElement.scrollWidth<=window.innerWidth));
  await page.screenshot({path:path.join(output,'deployed-mobile.png'),fullPage:true});
  assert.deepEqual(errors,[]);assert.deepEqual(writes,[]);
  fs.writeFileSync(path.join(output,'live-smoke.json'),JSON.stringify({status:'PASS',url:base,panel_state:value.state,backend_available:false,valid_data:false,readiness_http:503,hardware_writes:0,browser_errors:errors},null,2)+'\n');
  console.log('PASS deployed panel: stopped state, no false validity, historical provenance, controls locked; writes 0');
 }finally{await browser.close()}
})().catch(e=>{console.error(e);process.exit(1)});
