// Offline end-to-end checks against the actual monitor binary. No hardware or Hub.
const {chromium}=require('playwright');
const http=require('node:http'),fs=require('node:fs'),path=require('node:path'),assert=require('node:assert/strict'),{spawn}=require('node:child_process');
const evidence=process.env.XENGINE_TEST_OUTPUT||'build/monitor-browser';fs.mkdirSync(evidence,{recursive:true});
let mode='live',epoch='fixture-A',obsComp='tracking';const calls=[],errors=[],writes=[];
let obsSnapshot=false,obsOffset=0n;
const inputs=Array.from({length:16},(_,id)=>({id,board_id:id<8?7:42,board_input:id%8,antenna:'ANT'+Math.floor(id/2),polarization:id%2?'Y':'X'}));
const array={origin:{longitude_deg:116.0,latitude_deg:40.0,height_m:50.0},reference_antenna:'ANT0',antennas:Array.from({length:8},(_,i)=>({id:'ANT'+i,enu_m:[Math.round(50*Math.cos(i*Math.PI/4)*1000)/1000,Math.round(50*Math.sin(i*Math.PI/4)*1000)/1000,0]}))};
const bins=[2304,2305,2306,2307,0,1,2,3,768,769,770,771];const base=9007199254740999000n;
function geom(){return {schema:'xengine.observation-geometry.v1',array,band_hz:[180000000,220000000],time:{kind:'simulated',utc:'2026-12-06T08:00:00Z'},receiver:{revision_id:'1',target:{frame:'icrs',ra_deg:180,dec_deg:30},compensation:obsComp,qualification:{model_mode:obsSnapshot?'snapshot':'continuous'},time_anchor:{kind:'simulated',anchor_sample0:String(base),anchor_tai_ns:'1796544000000000000',batch_start_sample0:String(base+obsOffset)}},source:{target:{frame:'icrs',ra_deg:180,dec_deg:30},tone_hz:220000000}};}
function status(){return {state:mode==='idle'?'IDLE':'RECEIVING',running:mode!=='idle',valid_data:mode!=='idle',inputs,owned_blocks:[9,0,3],observation_id:epoch,node_id:'spark-fixture',data_origin:'simulator',time_kind:mode==='relative'?'relative':'simulated',sample_rate_hz:320000000,center_hz:200000000,latest_sample0:String(base+640000000n+obsOffset),observation_geometry:mode==='idle'?null:geom(),recording:{state:'idle'},receive_integrity:{kernel_drops:'0',user_ring_drops:'0'}};}
function frame(q){const ref=Number(q.get('reference')||0),targets=(q.get('targets')||'1').split(',').map(Number),focus=Number(q.get('bin')??2304),seq=Math.floor(Date.now()/100),fastSeq=Math.floor(Date.now()*30/1000);const start=base+BigInt(seq)*32000000n;
const matrix=[];for(let i=0;i<16;i++)for(let j=i;j<16;j++)matrix.push({i,j,mean:mode==='missing'&&j===1?null:i===j?[100,0]:[0,-100],coherence:mode==='missing'?null:1,count:mode==='missing'&&j===1?'0':'7812',flags:mode==='missing'&&j===1?1:0});
return {schema:'xengine.monitor.frame.v1',science_age_ms:mode==='stale'?6000:8,fast_age_ms:mode==='stale'?6000:8,dropped:'12',catalog:{...status(),receiver_session_id:epoch+'-rx',boards:[{board_id:7},{board_id:42}],raw_bins:bins,power_unit:'SPEC_output_squared',array,band_hz:[180000000,220000000],observation_geometry:geom()},science:{sequence:String(seq),start_sample0:String(start),end_sample0:String(start+32000000n),reference:ref,focus_bin:focus,expected_spectra:7812,bins,auto_db:inputs.map((_,i)=>bins.map((b,j)=>40+i+10*Math.sin(j))),traces:targets.map(target=>({target,real:bins.map(()=>mode==='missing'?null:0),imag:bins.map(()=>mode==='missing'?null:100),count:bins.map(()=>'7812'),flags:bins.map(()=>0)})),matrix,contexts:{valid_runs:[0,3,9].map(block=>({block:String(block),spectra:'7812',valid_inputs:inputs.map(()=>1),contexts:[{source_epoch:'18446744073709551000',correction_id:'18446744073709551001'}],output_scales:[{scale_id:'1'}]}))}},fast:{sequence:String(fastSeq),start_sample0:String(base+BigInt(fastSeq)*10666667n),end_sample0:String(base+BigInt(fastSeq)*10666667n+32768n),reference:ref,focus_bin:focus,bins,power:[...new Set([ref,...targets])].map(input=>({input,db:bins.map((b,j)=>42+j)})),phases:targets.map(target=>({target,mean:mode==='missing'?null:[0,100],coherence:mode==='missing'?null:1,count:mode==='missing'?0:8})),window_spectra:8}};}
const backend=http.createServer((req,res)=>{calls.push(req.url);if(req.method!=='GET')writes.push(req.url);res.setHeader('Content-Type','application/json');const u=new URL(req.url,'http://localhost');if(u.pathname==='/api/status')return res.end(JSON.stringify(status()));if(u.pathname==='/api/v2/info')return res.end(JSON.stringify({result:{device_uid:'fixture-board'}}));if(u.pathname==='/api/v2/rfdc/calibration/monitor')return res.end(JSON.stringify({result:{watchdog_updated_at_unix_ms:String(Date.now()),watchdog_healthy:true,ams:{temperature_c:45}}}));if(u.pathname==='/api/monitor/v1/snapshot'&&mode!=='idle')return res.end(JSON.stringify(frame(u.searchParams)));res.statusCode=503;res.end('{}');});
(async()=>{await new Promise(r=>backend.listen(0,'127.0.0.1',r));const backendUrl='http://127.0.0.1:'+backend.address().port;
const portServer=http.createServer();await new Promise(r=>portServer.listen(0,'127.0.0.1',r));const port=portServer.address().port;await new Promise(r=>portServer.close(r));
const config=path.resolve(evidence,'boards.json');fs.writeFileSync(config,JSON.stringify([{board_id:7,url:backendUrl,device_uid:'fixture-board'}]));
const log=fs.openSync(path.join(evidence,'monitor.log'),'w');const proc=spawn(process.env.XENGINE_MONITOR_BINARY||'target/debug/xengine-monitor',['--current-backend',backendUrl,'--listen','127.0.0.1:'+port,'--boards-config',config],{stdio:['ignore',log,log]});
let browser;try{const url='http://127.0.0.1:'+port;for(let i=0;i<80;i++){try{if((await fetch(url+'/health/live')).ok)break;}catch{}await new Promise(r=>setTimeout(r,100));if(i===79)throw Error('monitor failed startup');}
browser=await chromium.launch({headless:true});const page=await browser.newPage({viewport:{width:1600,height:1100}});page.on('pageerror',e=>errors.push(String(e)));await page.route('**/api/**',async route=>{if(!['GET','HEAD','OPTIONS'].includes(route.request().method()))writes.push(route.request().url());return route.continue();});
await page.goto(url);await page.waitForFunction(()=>document.querySelector('#phase').textContent.includes('90.000'),{timeout:20000});assert.equal(await page.locator('#reference option').count(),16);assert.equal(await page.locator('#coherence').textContent(),'1.000000');assert.ok(BigInt((await page.locator('#window').textContent()).match(/\d+/)[0])>9007199254740991n);assert.equal(await page.locator('#count').textContent(),'7812 / 7812');await page.waitForTimeout(1400);
const fps=Number((await page.locator('#fps').textContent()).split(' ')[0]);assert.ok(fps>0&&fps<=35,'render cadence '+fps);await page.screenshot({path:path.join(evidence,'interference-desktop.png'),fullPage:true});
await page.click('[data-tab="fengine"]');await page.waitForFunction(()=>document.querySelector('#fastWindow').textContent.includes('sample0'));await page.waitForFunction(()=>document.querySelectorAll('#boards .board').length===1);assert.ok((await page.locator('#boards').textContent()).includes('45'));await page.waitForFunction(()=>document.querySelectorAll('#coverage span').length===6);await page.screenshot({path:path.join(evidence,'fengine-desktop.png'),fullPage:true});
await page.fill('#targets','1,8,15');await page.click('#apply');await page.waitForFunction(()=>document.querySelectorAll('#phaseRows tr').length===3&&document.querySelector('#fastPhasor').dataset.arrows==='3');assert.ok(calls.some(v=>v.includes('targets=1%2C8%2C15')));
// The actual waterfall keeps fixed storage across many wraps and uploads only
// one new texture row per product. Duplicate products do no work.
const waterfall=await page.evaluate(async()=>{const {Waterfall}=await import('/plots.js');const canvas=document.createElement('canvas'),w=new Waterfall(canvas,60);let allocations=0,uploads=0;if(w.gl){const a=w.gl.texImage2D.bind(w.gl),b=w.gl.texSubImage2D.bind(w.gl);w.gl.texImage2D=(...v)=>{allocations++;return a(...v);};w.gl.texSubImage2D=(...v)=>{uploads++;return b(...v);};}for(let i=0;i<4000;i++)w.push(String(i),[1,2,3,4]);const bytes=w.data.byteLength,duplicate=w.push('3999',[2,3,4,5]),last=w.sequence.toString();w.dispose();return{bytes,duplicate,last,allocations,uploads,webgl:Boolean(w.gl)};});assert.equal(waterfall.bytes,60*4*4);assert.equal(waterfall.duplicate,false);assert.equal(waterfall.last,'3999');if(waterfall.webgl){assert.equal(waterfall.allocations,1);assert.equal(waterfall.uploads,4000);}
await page.click('[data-tab="science"]');await page.selectOption('#spectrumTarget','1');
// Matrix double-click locks reference row; subsequent click picks target while keeping reference locked.
const mBox=await page.locator('#matrix').boundingBox();
await page.mouse.dblclick(mBox.x+mBox.width*(5.5/16),mBox.y+mBox.height*(3.5/16));
await page.waitForFunction(()=>!document.querySelector('#matrixLockBadge').hidden&&document.querySelector('#matrixLockBadge').textContent.includes('3')&&document.querySelector('#reference').value==='3');
await page.mouse.click(mBox.x+mBox.width*(9.5/16),mBox.y+mBox.height*(0.5/16));
await page.waitForFunction(()=>document.querySelector('#reference').value==='3'&&document.querySelector('#spectrumTarget').value==='9');
await page.click('#matrixLockBadge');
await page.waitForFunction(()=>document.querySelector('#matrixLockBadge').hidden);
// Spectrum drag-box zoom automatically narrows from/to subscription for 1x source resolution.
const aBox=await page.locator('#amplitude').boundingBox();
await page.mouse.move(aBox.x+aBox.width*0.60,aBox.y+aBox.height*0.5);
await page.mouse.down();
await page.mouse.move(aBox.x+aBox.width*0.80,aBox.y+aBox.height*0.5,{steps:6});
await page.mouse.up();
await page.waitForFunction(()=>!document.querySelector('#resetZoom').hidden&&document.querySelector('#downsampleBadge').textContent.includes('1× 源分辨率 · 4 bin'),{timeout:8000});
for(let k=0;k<60&&!calls.some(v=>v.includes('from=0')&&v.includes('to=3'));k++)await page.waitForTimeout(50);
assert.ok(calls.some(v=>v.includes('from=0')&&v.includes('to=3')));
await page.click('#resetZoom');
await page.waitForFunction(()=>document.querySelector('#resetZoom').hidden);
await page.selectOption('#reference','0');await page.fill('#targets','1');await page.click('#apply');
mode='missing';await page.waitForFunction(()=>document.querySelector('#count').textContent==='0 / 7812');assert.equal(await page.locator('#phase').textContent(),'—');assert.equal(await page.locator('#coherence').textContent(),'—');assert.equal(await page.locator('#count').textContent(),'0 / 7812');mode='live';await page.waitForFunction(()=>document.querySelector('#phase').textContent.includes('90.000'));
await page.click('#pause');const frozen=await page.locator('#window').textContent();await page.waitForTimeout(400);assert.equal(await page.locator('#window').textContent(),frozen);await page.click('#pause');await page.waitForFunction(old=>document.querySelector('#window').textContent!==old,frozen);
mode='idle';await page.waitForFunction(()=>document.querySelector('#state').textContent==='IDLE');assert.equal(await page.locator('#phase').textContent(),'—');mode='live';epoch='fixture-B';await page.waitForFunction(()=>document.querySelector('#observation').textContent==='fixture-B');
// Per-client choices stay independent and four-slot limit releases disconnected clients.
const second=await browser.newPage();await second.goto(url);await second.waitForFunction(()=>document.querySelector('#phase').textContent.includes('90.000'));await second.selectOption('#reference','8');await second.fill('#targets','15');await second.click('#apply');await second.waitForFunction(()=>document.querySelector('#legend').textContent==='目标 15 − 参考 8');assert.equal(await page.locator('#reference').inputValue(),'0');await second.close();
await page.evaluate(async()=>{window.extraDisplaySockets=[];for(let i=0;i<3;i++){const ws=new WebSocket(`ws://${location.host}/api/monitor/v1/stream`);await new Promise((resolve,reject)=>{ws.onopen=resolve;ws.onerror=reject;});window.extraDisplaySockets.push(ws);}});
const capacity=await page.evaluate(()=>new Promise(resolve=>{const ws=new WebSocket(`ws://${location.host}/api/monitor/v1/stream`);ws.onopen=()=>resolve(false);ws.onerror=()=>resolve(true);setTimeout(()=>resolve(false),2000);}));assert.equal(capacity,true);
await page.evaluate(()=>{for(const ws of window.extraDisplaySockets)ws.close();});
// A receiver's target alone cannot supply a predicted source. Bind the
// simulated source to the active receiver using the current monitor contract.
await page.route('**/api/monitor/v1/source-model', route => route.fulfill({json: {
  receiver_session_id: epoch + '-rx', source_run_id: 'fixture-source', source_epoch: '42',
  source_state: 'SOURCE_RUNNING', availability: 'available', array_revision_matches: true,
  model: { ...geom().source, revision_id: '1' }
}}));
await page.click('[data-tab="observation"]');
await page.waitForFunction(() => document.querySelector('#obsSeparation').textContent !== '—');
await page.waitForFunction(()=>document.querySelector('#obsSourceBadge').textContent.includes('实时遥测')&&document.querySelector('#obsModeBadge').textContent.includes('tracking'),{timeout:10000});assert.ok(await page.evaluate(()=>document.querySelector('#obs3dCanvas').width>0&&document.querySelector('#fringeCanvas').width>0&&document.querySelector('#fringeCanvas').height>0&&document.querySelector('#uvwCanvas').width>0));assert.equal(await page.locator('#obsSeparation').textContent(),'0.00°');assert.ok((await page.locator('#obsUvwVal').textContent()).includes('m'));await page.waitForFunction(()=>document.querySelector('#obsLivePhase').textContent.includes('90.000°'),{timeout:10000});await page.waitForFunction(()=>{const t=document.querySelector('#fringeCountBadge').textContent;const n=parseInt(t,10);return Number.isFinite(n)&&n>=1;},{timeout:10000});assert.ok((await page.locator('#fringeRateInfo').textContent()).includes('速率'));const fBox=await page.locator('#fringeCanvas').boundingBox();await page.mouse.move(fBox.x+fBox.width*0.3,fBox.y+fBox.height*0.4);await page.mouse.down();await page.mouse.move(fBox.x+fBox.width*0.7,fBox.y+fBox.height*0.4);await page.mouse.up();await page.waitForFunction(()=>!document.querySelector('#fringeResetZoom').hidden,{timeout:5000});await page.click('#fringeResetZoom');await page.waitForFunction(()=>document.querySelector('#fringeResetZoom').hidden,{timeout:5000});await page.selectOption('#obsRefSelect','2');await page.selectOption('#obsTargetSelect','5');await page.waitForFunction(()=>document.querySelector('#obsLivePhase').textContent.includes('90.000°'),{timeout:3000});assert.ok(!(await page.locator('#obsLivePhase').textContent()).includes('等待科学帧'));await page.waitForFunction(()=>{const t=document.querySelector('#fringeCountBadge').textContent;const n=parseInt(t,10);return Number.isFinite(n)&&n>=1;},{timeout:10000});await page.screenshot({path:path.join(evidence,'observation-desktop.png'),fullPage:true});
obsComp='off';await page.waitForFunction(()=>document.querySelector('#obsModeBadge').textContent.includes('off')&&document.querySelector('#obsDelayHz').textContent.includes('90.0°'),{timeout:10000});obsComp='tracking';await page.waitForFunction(()=>document.querySelector('#obsModeBadge').textContent.includes('tracking'),{timeout:10000});
const fringeResidualToggle=page.getByRole('checkbox',{name:'显示差值'});
assert.equal(await fringeResidualToggle.isChecked(),false);
assert.equal(await page.locator('#fringeResidualBadge').isHidden(),true);
const phaseRange=()=>page.evaluate(()=>{
  const {yMin,yMax}=document.querySelector('#fringeCanvas')._fringeLayout.panels.find(p=>p.id==='phase');
  return [yMin,yMax];
});
assert.deepEqual(await phaseRange(),[-180,180]);
const phaseCanvas=page.locator('#fringeCanvas');
async function zoomFringePhase() {
  await phaseCanvas.scrollIntoViewIfNeeded();
  const {x,y,height}=await phaseCanvas.evaluate(canvas=>{
    const rect=canvas.getBoundingClientRect();
    const phase=canvas._fringeLayout.panels.find(p=>p.id==='phase');
    return {x:rect.left+20,y:rect.top+phase.top+phase.height/2,height:phase.height};
  });
  await page.mouse.move(x,y);
  await page.mouse.wheel(0,-120);
  await page.waitForFunction(()=>{
    const p=document.querySelector('#fringeCanvas')._fringeLayout.panels.find(p=>p.id==='phase');
    return p.yMax-p.yMin<360;
  });
  const zoomed=await phaseRange();
  await page.mouse.down();
  await page.mouse.move(x,y-height/2,{steps:4});
  await page.mouse.up();
  await page.waitForFunction(()=>document.querySelector('#fringeCanvas')._fringeLayout.panels.find(p=>p.id==='phase').yMin===-180);
  const panned=await phaseRange();
  assert.ok(Math.abs((zoomed[1]-zoomed[0])-(panned[1]-panned[0]))<1e-6);
  await page.mouse.dblclick(x,y);
  await page.waitForFunction(()=>{
    const p=document.querySelector('#fringeCanvas')._fringeLayout.panels.find(p=>p.id==='phase');
    return p.yMin===-180 && p.yMax===180;
  });
}
await zoomFringePhase();
const pathAtWrap=await page.evaluate(async()=>{
  const {drawFringeComparison}=await import('/obs3d.js');
  const canvas=document.createElement('canvas'),ctx=canvas.getContext('2d');
  const paths=[];
  let activePath=[];
  for (const name of ['beginPath','moveTo','lineTo','stroke']) {
    const original=ctx[name].bind(ctx);
    ctx[name]=(...args)=>{
      if (name==='beginPath') activePath=[];
      else if (name==='stroke') paths.push({style:ctx.strokeStyle,points:activePath});
      else activePath.push([name,...args]);
      return original(...args);
    };
  }
  const points=[170,179,181,190].map((phaseDeg,tS)=>({phaseDeg,tS,amp:1,re:0,im:0}));
  const layout=drawFringeComparison(canvas,{alignedPrediction:points,alignedSamples:[]});
  const phase=layout.panels.find(p=>p.id==='phase');
  return paths.find(p=>p.style==='#54d8cf' && p.points.length===4
    && p.points.every(([,x,y])=>y>=phase.top&&y<=phase.top+phase.height))?.points.map(([op])=>op);
});
assert.deepEqual(pathAtWrap,['moveTo','lineTo','moveTo','lineTo']);
await fringeResidualToggle.check();
await page.waitForFunction(()=>{
  const layout=document.querySelector('#fringeCanvas')._fringeLayout;
  return layout?.showResidual && layout.panels.map(p=>p.title).join(' ').includes('ΔRe / ΔIm')
    && layout.alignedSamples.length && !document.querySelector('#fringeResidualBadge').hidden;
});
assert.deepEqual(await phaseRange(),[-180,180]);
await zoomFringePhase();
await fringeResidualToggle.uncheck();
await page.waitForFunction(()=>document.querySelector('#fringeCanvas')._fringeLayout?.showResidual===false
  && document.querySelector('#fringeResidualBadge').hidden);
obsSnapshot=true;
await page.waitForFunction(()=>document.querySelector('#obsModeBadge').textContent.includes('snapshot')&&document.querySelector('#obsDelayHz').textContent.includes('Az '));
const fixedDelayCenter=await page.locator('#obsDelayHz').textContent();
const sourceBeforeRefill=await page.locator('#obsSourceHz').textContent();
obsOffset=320000000n*600n;
await page.waitForFunction(before=>document.querySelector('#obsSourceHz').textContent!==before,sourceBeforeRefill);
assert.equal(await page.locator('#obsDelayHz').textContent(),fixedDelayCenter,'a refill must not move the snapshot Delay Center');
obsSnapshot=false;obsOffset=0n;
await page.waitForFunction(()=>document.querySelector('#obsModeBadge').textContent.includes('tracking'));
await page.click('[data-uvwtab="wdelay"]');await page.selectOption('#uvwUnit','m');await page.locator('#obsTimeSlider').fill('60');await page.locator('#obsTimeSlider').dispatchEvent('input');await page.waitForFunction(()=>document.querySelector('#obsTimeOffset').textContent.includes('+1.00 h'));await page.click('#obsTimeNow');await page.waitForFunction(()=>document.querySelector('#obsTimeOffset').textContent==='实时');
await page.setViewportSize({width:390,height:844});await page.waitForTimeout(250);assert.ok(await page.evaluate(()=>document.documentElement.scrollWidth<=innerWidth),'mobile overflow in observation');await page.screenshot({path:path.join(evidence,'observation-mobile.png'),fullPage:true});
mode='relative';epoch='fixture-no-utc';
await page.waitForFunction(()=>document.querySelector('#obsNoticeBanner').textContent.includes('缺少当前观测的 UTC'));
assert.equal(await page.locator('.obs-grid').isVisible(),false);
assert.equal(await page.locator('#obsPreviewToggle').getAttribute('aria-pressed'),'false');
await page.click('#obsPreviewToggle');
await page.waitForFunction(()=>document.querySelector('#obsSourceBadge').textContent.includes('本地演练'));
assert.equal(await page.locator('.obs-grid').isVisible(),true);
await page.click('#obsPreviewToggle');
await page.waitForFunction(()=>document.querySelector('.obs-grid').style.display==='none');
mode='live';epoch='fixture-new';
await page.setViewportSize({width:1600,height:1100});await page.click('[data-tab="science"]');
const writeCheck=await page.evaluate(()=>fetch('/api/managed/v3/stop',{method:'POST',body:'{}'}).then(r=>r.status));assert.equal(writeCheck,403);
await page.setViewportSize({width:390,height:844});await page.waitForTimeout(250);assert.ok(await page.evaluate(()=>document.documentElement.scrollWidth<=innerWidth));await page.screenshot({path:path.join(evidence,'mobile.png'),fullPage:true});
assert.deepEqual(errors,[]);assert.ok(writes.length===1&&writes[0].endsWith('/api/managed/v3/stop'));assert.ok(calls.every(v=>['/api/status','/api/monitor/v1/catalog','/api/monitor/v1/snapshot','/api/v2/info','/api/v2/rfdc/calibration/monitor'].includes(new URL(v,'http://localhost').pathname)));fs.writeFileSync(path.join(evidence,'result.json'),JSON.stringify({status:'PASS',scope:'offline_fixture_actual_monitor_binary',browser_errors:errors,hardware_writes:0,render_hz:fps,upstream_requests:calls.length,scenarios:['canonical_phase_sign','lossless_sample0','all_16_inputs','multi_target','F_preview','cached_board_health','missing_cells','pause_resume','idle_clears_live','epoch_change','independent_clients','four_client_limit','observation_3d_uvw','observation_fringe_prediction','observation_mode_switch','writes_forbidden','mobile','product_driven_render']},null,2));console.log('PASS monitor browser integration; '+fps+' Hz; zero hardware writes');
}finally{if(browser)await browser.close();proc.kill('SIGTERM');await new Promise(r=>proc.once('exit',r));backend.close();fs.closeSync(log);}})().catch(e=>{console.error(e);process.exitCode=1;backend.close();});
