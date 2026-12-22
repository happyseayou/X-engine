// Read-only HTTP fixtures exercise the actual comparison UI, without hardware.
const {chromium}=require('playwright');
const {spawn}=require('node:child_process');
const http=require('node:http'),fs=require('node:fs'),assert=require('node:assert/strict');
const out=process.env.XENGINE_TEST_OUTPUT || 'build/background-browser';fs.mkdirSync(out,{recursive:true});
(async()=>{
 const id='11111111-1111-4111-8111-111111111111',requests=[],inputs=[0,1].map(i=>({id:i,board_id:1,board_input:i,antenna:`A${i}`,polarization:'X'}));
 let snapshot={schema:'xengine.calibrated-visibility.v1',observation_id:id,receiver_session_id:id,pair:[0,1],state:'ACTIVE',applied:true,template_id:'template-A',age_seconds:12,start_sample0:'9007199254740993',end_sample0:'9007199320276993',cells:[3072,3164,3800].map(bin=>({bin,count:'16000',raw:[100,20],background:[90,10],corrected:[10,10],quality:'APPLIED',raw_flags:0,corrected_coherence:.01}))};
 const peer=http.createServer((req,res)=>{requests.push([req.method,req.url]);res.setHeader('content-type','application/json');
   if(req.url==='/api/status')return res.end(JSON.stringify({state:'RECEIVING',valid_data:true,running:true,observation_id:id,owner_generation:'7',latest_sample0:snapshot.end_sample0,age_ms:0,inputs,owned_blocks:[12],sample_rate_hz:320000000,center_hz:342000000}));
   const catalog={observation_id:id,receiver_session_id:id,inputs,boards:[{board_id:1}],raw_bins:[3072,3164,3800],sample_rate_hz:320000000,center_hz:342000000};
   if(req.url==='/api/monitor/v1/catalog')return res.end(JSON.stringify(catalog));
   if(req.url.startsWith('/api/monitor/v1/snapshot'))return res.end(JSON.stringify({catalog,science:{reference:0,targets:[1],focus_bin:Number(new URL(req.url,'http://fixture').searchParams.get('bin') || 3072),sequence:'1',start_sample0:snapshot.start_sample0,end_sample0:snapshot.end_sample0,duration_ms:204.8,expected_spectra:'16000',bins:[3072,3164,3800],traces:[{target:1,real:[100,100,100],imag:[-20,-20,-20]}],matrix:[{i:0,j:1,mean:[100,20],coherence:.2,count:'16000',flags:0}],auto_db:[]},fast:null}));
   res.writeHead(503);res.end('{}');
 });
 const bg=http.createServer((req,res)=>{requests.push([req.method,req.url]);res.setHeader('content-type','application/json');res.end(JSON.stringify(req.url.startsWith('/api/bgcal/v1/display')?{schema:'bgcal.display.v1',observation_id:snapshot.observation_id,receiver_session_id:id,owner_generation:'7',state:snapshot.state,applied:snapshot.applied,template_id:snapshot.template_id,start_sample0:snapshot.start_sample0,end_sample0:snapshot.end_sample0,sequence:'1',spectrum_stride:1,available_pairs:[[0,1]],snapshots:[snapshot]}:snapshot));});
 await new Promise(r=>peer.listen(0,'127.0.0.1',r));await new Promise(r=>bg.listen(50083,'127.0.0.1',r));
 const panel=spawn(process.env.XENGINE_MONITOR_BINARY || 'target/debug/xengine-monitor',['--current-backend',`http://127.0.0.1:${peer.address().port}`,'--listen','127.0.0.1:18893'],{stdio:['ignore','ignore','pipe']});
 let log='';panel.stderr.on('data',v=>log+=v);
 const browser=await chromium.launch({headless:true}),page=await browser.newPage({viewport:{width:1600,height:1100}}),errors=[];page.on('pageerror',e=>errors.push(String(e)));
 try {
   for(let i=0;i<60;i++){try{if((await fetch('http://127.0.0.1:18893/health/live')).ok)break;}catch{}await new Promise(r=>setTimeout(r,100));}
   await page.goto('http://127.0.0.1:18893/');
   // The normal read-only display stream supplies this fixture catalog.
   await page.waitForFunction(()=>document.querySelector('#reference').options.length===2);
   await page.locator('#backgroundComparison').evaluate(el=>el.open=true);
   await page.waitForFunction(()=>document.querySelector('#backgroundStatus').textContent.includes('已应用'));
   assert.ok((await page.locator('#backgroundStatus').textContent()).includes('9007199254740993'));
   assert.ok((await page.locator('#backgroundStatus').textContent()).includes('template-A'));
   assert.ok(requests.some(([,url])=>url.startsWith('/api/bgcal/v1/snapshot?') && url.includes('full=true')));
   assert.match(await page.textContent('#backgroundStatus'),/3 点 · 1×/);
   await page.selectOption('#scienceSource','bgcal');
   await page.waitForFunction(()=>document.querySelector('#scienceSourceStatus').textContent.includes('bgcal · 扣除预览'));
   assert.ok((await page.locator('#phase').textContent()).includes('45'));
   await page.screenshot({path:out+'/bgcal-source.png',fullPage:false});
   snapshot={...snapshot,applied:false,state:'VALIDATING',cells:snapshot.cells.map(c=>({...c,quality:'CANDIDATE'}))};
   await page.waitForFunction(()=>document.querySelector('#backgroundStatus').textContent.includes('候选 / 未启用'));
   await page.waitForFunction(()=>document.querySelector('#scienceSourceStatus').textContent.includes('不可用'));
   assert.equal(await page.locator('#phase').textContent(),'—');
   await page.selectOption('#scienceSource','bgcal_candidate');
   await page.waitForFunction(()=>document.querySelector('#scienceSourceStatus').textContent.includes('候选信号'));
   assert.ok((await page.locator('#scienceSourceStatus').textContent()).includes('VALIDATING'));
   assert.ok((await page.locator('#phase').textContent()).includes('45'));
   await page.selectOption('#scienceSource','raw');
   snapshot={...snapshot,state:'VALIDATION_FAILED',cells:snapshot.cells.map(c=>({...c,quality:'CANDIDATE'}))};
   await page.selectOption('#scienceSource','bgcal_candidate');
   await page.waitForFunction(()=>document.querySelector('#scienceSourceStatus').textContent.includes('候选信号'));
   assert.ok((await page.locator('#scienceSourceStatus').textContent()).includes('VALIDATION_FAILED'));
   assert.ok((await page.locator('#phase').textContent()).includes('45'));
   await page.screenshot({path:out+'/bgcal-candidate.png',fullPage:false});
   // F receives raw data. While frozen, returning to X must restore the
   // matching calibrated view without exposing the F matrix as X data.
   await page.click('[data-tab="fengine"]');
   await page.waitForFunction(()=>document.querySelector('#phaseRows tr') !== null);
   await page.click('#pause');
   await page.click('[data-tab="science"]');
   await page.waitForTimeout(100);
   assert.match(await page.textContent('#scienceSourceStatus'),/候选信号/);
   assert.match(await page.textContent('#phase'),/45/);
   await page.click('#pause');
   await page.selectOption('#scienceSource','bgcal');
   await page.waitForFunction(()=>document.querySelector('#scienceSourceStatus').textContent.includes('不可用'));
   assert.equal(await page.locator('#phase').textContent(),'—');
   await page.selectOption('#scienceSource','raw');
   await page.waitForFunction(()=>document.querySelector('#scienceSourceStatus').textContent==='X 原始输出' && document.querySelector('#phase').textContent!=='—');
   snapshot={...snapshot,applied:true,state:'ACTIVE',cells:snapshot.cells.map(c=>({...c,quality:'APPLIED'}))};
   await page.selectOption('#scienceSource','bgcal');
   await page.waitForFunction(()=>document.querySelector('#scienceSourceStatus').textContent.includes('bgcal · 扣除预览'));
   snapshot={...snapshot,observation_id:'old-receiver'};
   await page.waitForFunction(()=>document.querySelector('#backgroundStatus').textContent.includes('identity differs'));
   assert.deepEqual(errors,[]);assert.ok(requests.every(([method])=>method==='GET'));
   await page.waitForFunction(()=>document.querySelector('#scienceSourceStatus').textContent.includes('不可用'));
   assert.equal(await page.locator('#phase').textContent(),'—');
   fs.writeFileSync(out+'/result.json',JSON.stringify({status:'PASS',scenarios:['matched_window_and_large_decimal_time','raw_and_bgcal_source_switch','corrected_phase_orientation','frozen_candidate_visible_during_validation','explicit_candidate_view_preserves_failed_validation','candidate_never_falls_back_to_raw','stale_receiver_rejected'],browser_errors:errors,control_writes:0},null,2)+'\n');
   console.log('PASS background comparison browser; no control writes');
 } catch(e) {fs.writeFileSync(out+'/failure.json',JSON.stringify({error:String(e),errors,status:await page.locator('#backgroundStatus').textContent(),requests},null,2));throw e;}
 finally {await browser.close();panel.kill('SIGTERM');await new Promise(r=>peer.close(r));await new Promise(r=>bg.close(r));fs.writeFileSync(out+'/monitor.log',log);}
})().catch(e=>{console.error(e);process.exitCode=1;});
