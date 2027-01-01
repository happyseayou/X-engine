// Offline UI and telemetry checks. Never starts a receiver or sends a command.
const { chromium }=require('playwright');
const http=require('node:http'), fs=require('node:fs'), assert=require('node:assert/strict');
const {spawn}=require('node:child_process');
const out=process.env.XENGINE_TEST_OUTPUT || 'build/node-performance-browser';
fs.mkdirSync(out,{recursive:true});
const observation='00000000-0000-4000-8000-000000000012';
const backend={
  observation_id:observation,owner_generation:'9007199254740993',node_id:'offline-test',
  state:'RECEIVING',running:true,valid_data:true,age_ms:2,packets:1000,inputs:[],owned_blocks:[8],
  receive_integrity:{kernel_drops:'0',user_ring_drops:'0',duplicates_or_late:'0'},
  sample_rate_hz:320000000,integration_spectra:'160000',integration_revision:'1',
  compute:{device_name:'Offline GPU',gpu_batch:4096,pipeline:{timing:{gpu_ms:0},batches:'0'},
    diagnostics:{last_batch:{gpu_ms:6},latest_sample:{route_depths:[1024,768],peak_depth:3072}},
    host_pages:{iq_locked_bytes:'2147483648'},coverage:{window_ready:true,minimum_block_baseline_fraction:1,state:'COMPLETE'}}
};
let i=0;
const writes=[];
const server=http.createServer((req,res)=>{
  if(req.method!=='GET') writes.push(req.method);
  res.setHeader('Content-Type','application/json');
  if(req.url==='/api/status'){
    i++;backend.packets+=1000;
    backend.receive_integrity.signal_quality={
      observation_id:observation,node_id:backend.node_id,unix_ms:String(Date.now()),end_sample0:String(i),
      expected:100,blocks:[8],inputs:[{input:0,board:130,adc:2,seen:100,received:[100],
        valid:97,clips:[2],fft:1,fir:0,fir_rate:0,fft_rate:.01,clip_rate:.02,missing_rate:0,valid_rate:.97}]
    };
    const c=backend.compute;
    c.pipeline.batches=String(i*4);c.pipeline.timing.gpu_ms=i*24;
    c.diagnostics.last_batch.unix_ms=c.diagnostics.latest_sample.unix_ms=String(Date.now());
    return res.end(JSON.stringify(backend));
  }
  if(req.url==='/api/monitor/v1/catalog') return res.end(JSON.stringify({inputs:[],receiver_session_id:observation}));
  res.writeHead(503);res.end('{}');
});
const base='http://127.0.0.1:18977';
(async()=>{
  await new Promise(r=>server.listen(0,'127.0.0.1',r));
  const panel=spawn(process.env.XENGINE_MONITOR_BINARY||'target/debug/xengine-monitor',
    ['--current-backend','http://127.0.0.1:'+server.address().port,'--listen','127.0.0.1:18977'],{stdio:'ignore'});
  const browser=await chromium.launch({headless:true});
  const page=await browser.newPage({viewport:{width:1440,height:960}});
  const errors=[];
  page.on('pageerror',e=>errors.push(String(e)));
  page.on('request',r=>{if (r.method()!=='GET') writes.push(r.method());});
  try {
    for(let n=0;n<60;n++) {
      try {if ((await fetch(base+'/health/live')).ok) break;} catch {}
      await page.waitForTimeout(100);
    }
    await page.goto(base);
    await page.click('[data-tab=overview]');
    const selector='[data-plot=timing] .perf-reading b';
    await page.waitForFunction(s=>document.querySelector(s).innerText==='6.00',selector);
    await page.waitForSelector('#signalGrid tbody tr');
    assert.match(await page.locator('#signalGrid tbody').innerText(),/97.000%/);
    assert.match(await page.locator('#signalGrid .clip').getAttribute('title'),/2 \/ 100/);
    const history=await (await fetch(base+'/api/monitor/v1/performance')).json();
    assert.equal(history.latest.budget_ms,52.4288);
    assert.equal(history.latest.capacity,131072);
    assert.equal(history.rows.at(-1).gpu_mean,6);
    assert.equal(history.rows.at(-1).gbps,undefined);
    assert.equal(await page.locator('[data-resource=write] b').innerText(),'—');
    let broken=false, unreported=false;
    await page.route('**/api/monitor/v1/performance?*', async route=>{
      if (broken) return route.fulfill({status:503,body:'{}'});
      const url=new URL(route.request().url());
      const after=Number(url.searchParams.get('after')), t=Math.floor(Date.now()/1000)*1000;
      const rows=[];
      for (let n=Number(url.searchParams.get('seconds'));n>=0;n--) {
        const stamp=t-n*1000;if(stamp<=after)continue;
        const j=stamp/1000, a=Math.sin(j*1.7), b=Math.cos(j*.3), v=(j%17===0?1:0);
        rows.push({t:String(stamp),valid:true,cpu:24+a*3,gpu:15+b*5,memory:34+a/15,write:v*200,
          port_pps:1250000,port_discards:3,ring_drops:0,no_buffer:1,crc_errors:0,
          port_drops:{enP2p1s0f1np1:1,enp1s0f0np0:2},
          gpu_last:6+a/4,gpu_mean:6+a/5,gbps:168+a,pps:1250000,ports:{enP2p1s0f1np1:84+a/2,enp1s0f0np0:84+a/2},
          depth:Math.round(2000+b*1100),peak:Math.round(5012+a*400),prepare:2+a/6,integrate:.3+a/10,
          release:52.4+v*3+b,wait:45+a,lock:.00014,uvm:0,faults:18});
      }
      const latest={...history.latest,verbs:true,ports:['enP2p1s0f1np1','enp1s0f0np0'],gpu:{name:'Offline GPU',temperature:64,power:24},
        disk_free:1290,disk_gib:3700,mem_available:82,mem_gib:122,gpu_max:14.5,release_max:63.6,
        incident_count:0,missed:'0',prepared:0,prepared_limit:8,freeze:'0',high_water:6700,roles:{5:'rx-0',6:'rx-1',17:'prepare',18:'compute'},
        cores:Object.fromEntries(Array.from({length:20},(_,i)=>[i,(i*13)%84])),
        cpu_topology:Object.fromEntries(Array.from({length:20},(_,i)=>[i,i%10<5?
          {kind:'little',model:'Cortex-A725'}:{kind:'big',model:'Cortex-X925'}])),
        softirq_pct:{12:20.6},
        affinity:{masks:{
          5:{'rx-0':1},6:{'rx-1':1},7:{'rx-2':1},8:{'rx-3':1},9:{'rx-4':1},
          12:{bgcal:3},15:{'rx-5':1},16:{'rx-6':1},17:{prepare:1},18:{compute:1,cuda:2,'visibility-tx':2},
          '0-4,10-14':{display:1,'xengine-monitor':8},'0-19':{diagnostics:1,mswriter:21,'processor-agent':22,xengine:21}
        },unavailable:[]}};
      if(unreported) {
        latest.cpu_topology={};
        latest.affinity={masks:{},unavailable:['xengine','processor-agent']};
      }
      await route.fulfill({json:{...history,rows,latest,age_ms:50}});
    });
    await page.click('[data-duration="300"]');
    await page.waitForSelector('[data-kind=little] [data-cpu="12"] .core-pin');
    assert.equal(await page.locator('[data-plot=loss] .perf-reading b').innerText(),'3');
    assert.match(await page.locator('[data-plot=loss] .perf-caption').innerText(),/enp1s0f0np0 2 包/);
    assert.match(await page.locator('#perfAlert').innerText(),/接收丢弃/);
    assert.equal(await page.locator('[data-plot=packets] .perf-reading b').innerText(),'1.250');
    for(const kind of ['little','big']) assert.equal(await page.locator('[data-kind='+kind+'] [data-cpu]').count(),10);
    assert.match(await page.locator('[data-kind=little] header').innerText(),/Cortex-A725/);
    assert.match(await page.locator('[data-kind=big] header').innerText(),/Cortex-X925/);
    assert.match(await page.locator('[data-cpu="12"]').innerText(),/bgcal/);
    assert.match(await page.locator('[data-cpu="18"]').innerText(),/GPU 调度.*数据发送/);
    assert.doesNotMatch(await page.locator('#perfCores').innerText(),/mswriter/);
    assert.match(await page.locator('#perfDynamic').innerText(),/0-19.*mswriter/);
    assert.match(await page.locator('#perfDynamic').innerText(),/0-4,10-14.*Web 监控/);
    await page.click('[data-cpu="12"]');
    assert.match(await page.locator('#perfCoreDetail').innerText(),/软中断 20.6%.*bgcal × 3/);
    await page.locator('[data-plot=ring] canvas').hover();
    await page.mouse.move(2,2);
    await page.screenshot({path:out+'/desktop.png',fullPage:true});
    await page.click('#pause');
    const label=await page.locator('#perfTime').innerText();
    await page.waitForTimeout(1300);
    assert.equal(await page.locator('#perfTime').innerText(),label);
    assert.match(label,/已暂停/);
    const [download]=await Promise.all([page.waitForEvent('download'),page.click('#perfExport')]);
    const csv=fs.readFileSync(await download.path(),'utf8');
    assert.match(csv,/port_discards_delta,user_ring_drops_delta/);
    assert.ok(csv.includes('mean_gpu_ms') && csv.split('\n').length>=300);
    await page.click('#pause');
    for (const width of [1280,1024,768,390]) {
      await page.setViewportSize({width,height:844});
      assert.ok(await page.evaluate(()=>document.documentElement.scrollWidth<=innerWidth),'overflow at '+width);
    }
    await page.screenshot({path:out+'/mobile.png',fullPage:true});
    unreported=true;
    await page.waitForSelector('[data-kind=unknown]');
    assert.match(await page.locator('[data-cpu="5"]').innerText(),/RX 0/);
    assert.doesNotMatch(await page.locator('#perfCores').innerText(),/bgcal|Cortex/);
    assert.ok(await page.locator('#perfDynamic').isHidden());
    assert.ok(await page.locator('#perfAffinityNote').isVisible());
    broken=true;
    await page.waitForFunction(()=>document.querySelector('#perfTime').textContent.includes('不可用'));
    assert.equal(await page.locator(selector).innerText(),'—');
    assert.equal(await page.locator('[data-cpu]').count(),0);
    assert.ok(await page.locator('#perfCoreDetail').isHidden());
    assert.deepEqual(errors,[]);assert.deepEqual(writes,[]);
    console.log('PASS node telemetry, synchronized plots, CSV, pause, responsive layouts and unavailable fields');
  } catch(e) {
    console.error(errors);await page.screenshot({path:out+'/error.png',fullPage:true});throw e;
  } finally {
    await browser.close();panel.kill('SIGTERM');server.close();
  }
})().catch(e=>{console.error(e);process.exitCode=1;});
