// Exercise the real monitor UI with read-only HTTP fixtures. No receiver or writer starts.
const {chromium} = require('playwright');
const {spawn} = require('node:child_process');
const http = require('node:http'), fs = require('node:fs'), assert = require('node:assert/strict');
const out = process.env.XENGINE_TEST_OUTPUT || 'build/recording-status-browser';
fs.mkdirSync(out, {recursive:true});
(async () => {
  const id = '11111111-1111-4111-8111-111111111111', requests = [];
  let recording = {recording_id:'record-A',state:'SCHEDULED',format:'ms',duration_seconds:60,
    writers:{spark:{instance_id:'writer-1',control:{stream_id:'stream-A'}}}};
  let unavailable = false;
  const upstream = http.createServer((req,res) => {
    requests.push([req.method,req.url]); res.setHeader('content-type','application/json');
    if(req.method !== 'GET') {res.writeHead(405);return res.end('{}');}
    if(req.url === '/api/status') return res.end(JSON.stringify({state:'RECEIVING',valid_data:true,running:true,observation_id:id,writer_active:false,recording:null,inputs:[],owned_blocks:[8]}));
    if(req.url === '/api/monitor/v1/catalog') return res.end(JSON.stringify({receiver_session_id:id,hub_base_url:`http://127.0.0.1:${upstream.address().port}`,inputs:[]}));
    if(req.url === `/api/v3/workbench/runs/${id}`) {
      if(unavailable) {res.writeHead(503);return res.end('{}');}
      return res.end(JSON.stringify({id,kind:'receiver',runtime:{recording,workloads:{'writer-1':{state:'RUNNING',process:{pid:42}}}}}));
    }
    res.writeHead(503);res.end('{}');
  });
  await new Promise(resolve => upstream.listen(0,'127.0.0.1',resolve));
  const panel = spawn(process.env.XENGINE_MONITOR_BINARY || 'target/debug/xengine-monitor',
    ['--current-backend',`http://127.0.0.1:${upstream.address().port}`,'--listen','127.0.0.1:18892'],{stdio:['ignore','ignore','pipe']});
  let log=''; panel.stderr.on('data',value => {log+=value;});
  const browser = await chromium.launch({headless:true});
  const page = await browser.newPage({viewport:{width:1600,height:1000}}), errors=[];
  page.on('pageerror',error => errors.push(String(error)));
  try {
    for(let i=0;i<60;i++) {try{if((await fetch('http://127.0.0.1:18892/health/live')).ok)break;}catch{} await new Promise(resolve=>setTimeout(resolve,100));}
    await page.goto('http://127.0.0.1:18892/');await page.locator('[data-tab="overview"]').click();
    await page.waitForFunction(()=>document.querySelector('#recording').textContent.includes('已预约'));
    recording.node_results={spark:{state:'RECORDING',recording_id:'record-A',receiver_session_id:id,observation_id:id,
      stream_id:'stream-A',rows_written:'9007199254740993',rows_received:'9007199254740993',files:[]}};
    await page.waitForFunction(()=>document.querySelector('#recording').textContent==='录制中');
    assert.ok((await page.locator('#recordingDetails').textContent()).includes('进程 RUNNING'));
    assert.ok((await page.locator('#recordingDetails').textContent()).includes('已写 9007199254740993'));
    recording.state='SEALED';recording.node_results.spark={...recording.node_results.spark,state:'SEALED',rows_written:'10',rows_received:'10',recording_integrity:'PASS',files:[{format:'ms',path:'/observations/record-A/spark.ms'}]};
    await page.waitForFunction(()=>document.querySelector('#recording').textContent==='已封存');
    assert.ok((await page.locator('#recordingDetails').textContent()).includes('/observations/record-A/spark.ms'));
    await page.screenshot({path:out+'/sealed.png',fullPage:true});
    recording.node_results.spark.recording_id='old-recording';
    await page.waitForFunction(()=>document.querySelector('#recording').textContent==='状态不可用');
    assert.ok(!(await page.locator('#recordingDetails').textContent()).includes('/observations/record-A/spark.ms'));
    recording=null;await page.waitForFunction(()=>document.querySelector('#recording').textContent==='尚未录制');
    unavailable=true;await page.waitForFunction(()=>document.querySelector('#recording').textContent==='状态不可用');
    assert.deepEqual(errors,[]);assert.ok(requests.every(([method])=>method==='GET'));
    fs.writeFileSync(out+'/result.json',JSON.stringify({status:'PASS',scenarios:['scheduled','recording_with_legacy_writer_false','sealed_file_paths','stale_writer_identity','idle','unavailable_is_not_idle'],browser_errors:errors,control_writes:0},null,2)+'\n');
    console.log('PASS independent mswriter status in actual monitor UI, no control writes');
  } finally {await browser.close();panel.kill('SIGTERM');await new Promise(resolve=>upstream.close(resolve));fs.writeFileSync(out+'/monitor.log',log);}
})().catch(error=>{console.error(error);process.exitCode=1;});
