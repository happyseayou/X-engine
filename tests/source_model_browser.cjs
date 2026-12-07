// Offline display-contract regression. The HTTP peers are fixtures; no hardware is contacted.
const { chromium } = require('playwright');
const { spawn } = require('node:child_process');
const http = require('node:http'), fs = require('node:fs'), assert = require('node:assert/strict');
const out = process.env.XENGINE_TEST_OUTPUT || 'build/source-model-browser'; fs.mkdirSync(out, {recursive:true});
const receiver = '11111111-1111-4111-8111-111111111111';
const array = {origin:{latitude_deg:40,longitude_deg:116,height_m:50},reference_antenna:'A',antennas:[{id:'A',enu_m:[0,0,0]},{id:'B',enu_m:[50,0,0]}]};
const inputs = array.antennas.map((a,id)=>({id,board_id:1,board_input:id,antenna:a.id,polarization:'X'}));
const geometry = {array,receiver:{compensation:'tracking',target:{frame:'icrs',ra_deg:20,dec_deg:30}},source:{target:{frame:'icrs',ra_deg:999,dec_deg:30}}};
let binding = {receiver_session_id:receiver,source_run_id:null,semantics:'prediction_only',availability:'unassociated',model:null};
const requests=[];
(async()=>{
 const upstream=http.createServer((req,res)=>{
   requests.push([req.method,req.url]);res.setHeader('content-type','application/json');
   if(req.method!=='GET'){res.writeHead(405);return res.end('{}');}
   if(req.url==='/api/status')return res.end(JSON.stringify({state:'RECEIVING',valid_data:true,running:true,observation_id:receiver,inputs,owned_blocks:[0],sample_rate_hz:320000000,center_hz:200000000,latest_sample0:'640000000',observation_geometry:geometry}));
   if(req.url==='/api/monitor/v1/catalog')return res.end(JSON.stringify({hub_base_url:`http://127.0.0.1:${upstream.address().port}`,receiver_session_id:receiver,observation_id:receiver,inputs,boards:[{board_id:1}],raw_bins:[0,1],sample_rate_hz:320000000,center_hz:200000000,array,observation_geometry:geometry}));
   if(req.url===`/api/v3/workbench/runs/${receiver}/source-model`)return res.end(JSON.stringify(binding));
   res.writeHead(503);res.end('{}');
 });
 await new Promise(r=>upstream.listen(0,'127.0.0.1',r));
 const port=18891;
 const panel=spawn(process.env.XENGINE_MONITOR_BINARY || 'target/debug/xengine-monitor',['--current-backend',`http://127.0.0.1:${upstream.address().port}`,'--listen',`127.0.0.1:${port}`],{stdio:['ignore','ignore','pipe']});
 let panelLog='';panel.stderr.on('data',d=>panelLog+=d);
 const browser=await chromium.launch({headless:true});const page=await browser.newPage({viewport:{width:1600,height:1100}});const errors=[];page.on('pageerror',e=>errors.push(String(e)));
 try {
   for(let i=0;i<60;i++){try{if((await fetch(`http://127.0.0.1:${port}/health/live`)).ok)break;}catch{}await new Promise(r=>setTimeout(r,100));}
   await page.goto(`http://127.0.0.1:${port}/`);await page.locator('[data-tab="observation"]').click();
   await page.waitForFunction(()=>document.querySelector('#fringeRateInfo').textContent.includes('未提供可用预期源模型'));
   assert.equal(await page.locator('#obsSourceEq').textContent(),'无绑定源');
   binding={...binding,source_run_id:'source-A',source_epoch:'9007199254740999',source_state:'SOURCE_RUNNING',availability:'available',array_revision_matches:true,model:{target:{frame:'icrs',ra_deg:181,dec_deg:60},revision_id:'2',confirmation:'DAC_model_readback'},pending_revision:null,revision_status:{revision_id:'3',state:'LOADED'}};
   await page.waitForFunction(()=>document.querySelector('#obsSourceEq').textContent.includes('181.00°'));
   assert.ok((await page.locator('#obsSourceBadge').textContent()).includes('修改待生效'));
   binding={...binding,pending_revision:null,revision_status:{revision_id:'3',state:'EFFECTIVE'},model:{...binding.model,target:{frame:'icrs',ra_deg:190,dec_deg:60},revision_id:'3'}};
   await page.waitForFunction(()=>document.querySelector('#obsSourceEq').textContent.includes('190.00°'));
   await page.locator('#obsTargetSelect').selectOption('1');
   binding={...binding,source_run_id:'source-wired',signal_paths:[{source_board_id:1,dac:0,board_id:1,adc:0}],outputs:[{board_id:1,board_input:0,antenna:'B'}]};
   await page.waitForFunction(()=>document.querySelector('#fringeRateInfo').textContent.includes('所选 ADC 没有对应的 DAC 模型接线'));
   binding={...binding,source_run_id:'source-wired-complete',signal_paths:[...binding.signal_paths,{source_board_id:1,dac:1,board_id:1,adc:1}],outputs:[...binding.outputs,{board_id:1,board_input:1,antenna:'A'}]};
   await page.waitForFunction(()=>document.querySelector('#fringeRateInfo').textContent.includes('速率'));
   binding={...binding,source_state:'STOPPED',availability:'retired'};
   await page.waitForFunction(()=>document.querySelector('#fringeRateInfo').textContent.includes('源未运行'));
   binding={...binding,source_run_id:null,availability:'unassociated',model:null};
   await page.waitForFunction(()=>document.querySelector('#obsSourceEq').textContent==='无绑定源');
   assert.deepEqual(errors,[]);assert.ok(requests.every(r=>r[0]==='GET'));
   await page.screenshot({path:out+'/unassociated-model.png',fullPage:true});
   fs.writeFileSync(out+'/result.json',JSON.stringify({status:'PASS',scope:'offline_actual_monitor_binary',hardware_writes:0,browser_errors:errors,scenarios:['no_receiver_target_fallback','live_association','effective_vs_pending_revision','live_model_update','declared_wiring_and_unmapped_inputs','retired_source','clear_association']},null,2)+'\n');
   console.log('PASS source model display: optional live reference, effective revisions, retirement, zero writes');
 }finally{await browser.close();panel.kill('SIGTERM');await new Promise(r=>upstream.close(r));fs.writeFileSync(out+'/panel.log',panelLog);}
})().catch(e=>{console.error(e);process.exitCode=1;});
