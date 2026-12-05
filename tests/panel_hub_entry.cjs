// Read-only deployed navigation check; the only permitted POST is Hub login.
const {chromium}=require('playwright');const fs=require('node:fs'),path=require('node:path'),assert=require('node:assert/strict');
(async()=>{
 const password=fs.readFileSync(0,'utf8').trim(),out=process.env.XENGINE_TEST_OUTPUT;if(!password||!out)throw Error('password via stdin and evidence directory required');fs.mkdirSync(out,{recursive:true});
 const browser=await chromium.launch({headless:true}),context=await browser.newContext({viewport:{width:1600,height:1050}}),errors=[],writes=[];
 try{
  await context.route('**/api/**',async route=>{const req=route.request();if(!['GET','HEAD','OPTIONS'].includes(req.method())&&new URL(req.url()).pathname!='/api/v1/auth/login'){writes.push(req.url());return route.abort();}return route.continue();});
  const panel=await context.newPage();panel.on('pageerror',e=>errors.push(String(e)));await panel.goto('http://192.168.100.162:8080/');await panel.waitForFunction(()=>new URL(document.querySelector('#hubLink').href).searchParams.has('observation'),{timeout:30000});
  const link=await panel.locator('#hubLink').getAttribute('href'),url=new URL(link);assert.ok(url.searchParams.get('observation'));assert.equal(url.searchParams.get('workspace'),'monitor');
  await panel.screenshot({path:path.join(out,'spark-entry.png'),fullPage:false});
  const hub=await context.newPage();hub.on('pageerror',e=>errors.push(String(e)));await hub.goto(link);await hub.getByLabel('密码',{exact:true}).fill(password,{timeout:15000});await hub.getByRole('button',{name:'进入控制台'}).click();
  await hub.getByRole('heading',{name:'F-engine跟踪模型时间线'}).waitFor({timeout:45000});
  await hub.getByText('F装载已校验 · SPEC已观察到',{exact:false}).first().waitFor({timeout:45000});
  const selected=await hub.getByLabel('已有观测').inputValue();assert.equal(selected,url.searchParams.get('observation'));
  assert.ok((await hub.locator('.tracking-metrics').innerText()).includes('当前SPEC执行段'));
  await hub.screenshot({path:path.join(out,'hub-tracking.png'),fullPage:true});
  assert.deepEqual(errors,[]);assert.deepEqual(writes,[]);
  fs.writeFileSync(path.join(out,'browser.json'),JSON.stringify({status:'PASS',observation_id:selected,link,scope:'deployed_SPARK_to_Hub_navigation_read_only',tracking_metrics:await hub.locator('.tracking-metrics').innerText(),hardware_writes:0,browser_errors:errors},null,2)+'\n');console.log('PASS deployed SPARK entry opens the actual Hub observation and SPEC-confirmed tracking models; hardware writes 0');
 }finally{await browser.close();}
})().catch(e=>{console.error(e);process.exit(1)});
