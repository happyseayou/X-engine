// Offline, deterministic signal shapes. The monitor binary talks only to
// the loopback fixture. Every other sequence is intentionally not published.
const { chromium } = require('playwright');
const http = require('node:http');
const fs = require('node:fs');
const assert = require('node:assert/strict');
const { spawn } = require('node:child_process');
const out = process.env.XENGINE_TEST_OUTPUT || 'build/waterfall-browser';
fs.mkdirSync(out, {recursive:true});
const inputs = Array.from({length:16}, (_, id) => ({
  id, board_id: 129 + Math.floor(id / 8), board_input: id % 8,
  antenna: 'ANT-' + String(id + 1).padStart(2, '0'), polarization: 'X'
}));
const rawBins = Array.from({length:1536}, (_, i) => i < 256 ? i : 2048 + i);
const bins = rawBins.filter((_, i) => i % 3 === 0);
const scienceBins = rawBins.filter((_, i) => i % 256 === 255 || i % 256 % 3 === 1);
const base = 9007199254740999n;
const id = '11111111-1111-4111-8111-111111111111';
const status = {
  state:'RECEIVING', running:true, valid_data:true, data_origin:'simulator',
  observation_id:id, node_id:'spark-sim', sample_rate_hz:320000000, center_hz:342000000,
  packets:'1217648123', receive_integrity:{kernel_drops:'0', user_ring_drops:'0', duplicates_or_late:'0'},
  owned_blocks:[0,9,10,11,12,13], inputs
};
const catalog = {
  ...status, receiver_session_id:id, raw_bins:rawBins, boards:[{board_id:129},{board_id:130}]
};
const contexts = {valid_runs:status.owned_blocks.map(block => ({
  block, spectra:'16000', valid_inputs:inputs.map(() => 1), contexts:[{source_epoch:String(base), revision_id:'2'}],
  output_scales:[{scale_id:'2'}]
}))};
function frame(q) {
  const reference = Number(q.get('reference') || 0);
  const targets = (q.get('targets') || '8').split(',').map(Number);
  const focus_bin = Number(q.get('bin') ?? 3164);
  const now = Date.now();
  const x = Math.floor(now / 204.8), f = Math.floor(now * 30 / 1000);
  const start = base + BigInt(x) * 65536000n, fastStart = base + BigInt(f) * 10666667n;
  const matrix = [];
  for (let i = 0; i < inputs.length; i++) for (let j = i; j < inputs.length; j++) {
    const p = 1.2 * Math.sin(i * 2.9 + j * 1.7) + Math.cos(i+j) + Math.sin(x / 60);
    matrix.push({i,j,mean:[Math.cos(p),Math.sin(p)],coherence:0.09 + 0.04 * Math.cos(p),count:'16000',flags:0});
  }
  const noise = (k, t) => Math.sin(k * 139.3 + t * 0.8) * Math.cos(k * 13.1 - t * 0.37);
  const power = (k, t) => 14 + 0.45 * Math.cos(k / 95) + 0.24 * Math.sin(k / 23 + t / 12) +
    0.55 * noise(k,t) + 2 * Math.exp(-(((k - 260 - 50*Math.cos(t/40)) / 7) ** 2)) + (k === 584 ? 2 : 0);
  const angle = k => 1.75 * Math.sin(k / 44) + 0.7 * Math.sin(k / 11) + 0.23 * noise(k,x);
  const trace = fn => scienceBins.map((_, k) => power(k,x) * fn(angle(k)));
  return {
    catalog, science_age_ms:9, fast_age_ms:5,
    science:{reference,targets,focus_bin,sequence:String(x),start_sample0:String(start),end_sample0:String(start+65536000n),
      duration_ms:204.8,expected_spectra:'16000',matrix,bins:scienceBins,contexts,
      traces:(JSON.parse(q.get('baselines')) || targets.filter(t=>!q.has('spectrum_target')||t===Number(q.get('spectrum_target'))).map(t=>[reference,t])).map(([reference,target])=>({
        reference,target,real:trace(a=>Math.cos(a+target)),imag:trace(a=>Math.sin(a+target))})),auto_db:[]},
    fast:{reference,focus_bin,sequence:String(base+BigInt(f)*2n),start_sample0:String(fastStart),end_sample0:String(fastStart+32768n),
      bins,window_spectra:8,contexts,power:(q.has("view")?[reference]:[reference,...targets]).map(input=>({input,db:bins.map((_,k)=>power(k,f)+input/10)})),
      phases:targets.map(target=>({target,mean:[1,0.35],coherence:0.21,count:8}))}
  };
}
const writes = [];
const server = http.createServer((req,res)=>{
  const url = new URL(req.url,'http://localhost');
  if (req.method !== 'GET') writes.push(req.method);
  res.setHeader('Content-Type','application/json');
  res.end(JSON.stringify(url.pathname === '/api/monitor/v1/snapshot' ? frame(url.searchParams) :
    url.pathname === '/api/monitor/v1/catalog' ? catalog : status));
});
const listen = s => new Promise(resolve=>s.listen(0, '127.0.0.1', resolve));

async function rasterTest(forceCpu) {
  const { Waterfall } = await import('/plots.js');
  const canvas = document.createElement('canvas');
  if (forceCpu) canvas.getContext('2d');
  const wf = new Waterfall(canvas, 6);
  wf.limit = 4;
  const first = 9007199254740999n;
  wf.setRangeOverride([0, 10]);
  for (let i=0; i<9; i++) {
    wf.push(first+BigInt(i)*1000n, [i, null, i], { end_sample0:String(first+BigInt(i)) });
    wf.draw();
  }
  const pixels = document.createElement('canvas');
  pixels.width = canvas.width; pixels.height = canvas.height;
  const ctx = pixels.getContext('2d');
  ctx.drawImage(canvas, 0, 0);
  const rgb = (x,y) => [...ctx.getImageData(x,y,1,1).data.slice(0,3)];
  const result = {
    backend: wf.gl ? 'WebGL2' : 'Canvas2D', latest: wf.infoAt(1).sequence, rows:wf.visible,
    samples:[0.1,0.35,0.6,0.85].map(y => wf.sampleAt(0,y)), missing:wf.sampleAt(0.5,0.1),
    nullColor:rgb(100,20), dataColors:[20,60,100,140].map(y=>rgb(10,y))
  };
  wf.reorderColumns([1,2,0]);
  wf.draw();
  result.reordered = [wf.sampleAt(0,0.1),wf.sampleAt(0.5,0.1),wf.sampleAt(0.9,0.85)];
  wf.dispose();
  return result;
}

(async()=>{
  await listen(server);
  const probe = http.createServer();
  await listen(probe);
  const addr = '127.0.0.1:' + probe.address().port;
  await new Promise(resolve=>probe.close(resolve));
  const panel = spawn(process.env.XENGINE_MONITOR_BINARY || 'target/debug/xengine-monitor',
    ['--current-backend','http://127.0.0.1:'+server.address().port,'--listen',addr]);
  let browser;
  const errors = [], rasters = [];
  try {
    browser = await chromium.launch({headless:true});
    const page = await browser.newPage({viewport:{width:1440,height:900}});
    page.setDefaultTimeout(8000);
    page.on('pageerror',e=>errors.push(String(e)));
    for (let attempt=0; attempt<60; attempt++) {
      try { if ((await fetch('http://' + addr + '/health/live')).ok) break; } catch {}
      await new Promise(resolve=>setTimeout(resolve,100));
    }
    await page.route('**/api/monitor/v1/background?*', route => {
      const product = frame(new URL(route.request().url()).searchParams).science;
      const cells = rawBins.map((bin, k) => {
        k %= scienceBins.length;
        const raw = [product.traces[0].real[k],-product.traces[0].imag[k]];
        const residual = [2+Math.sin(k/30),Math.cos(k/17)];
        return { bin, raw, background: raw.map((v,i)=>v-residual[i]), corrected:residual };
      });
      return route.fulfill({json:{observation_id:id,receiver_session_id:id,pair:[9,10],state:'VALIDATING',
        applied:false,template_id:'demo-01',age_seconds:24,start_sample0:product.start_sample0,
        end_sample0:product.end_sample0,cells}});
    });
    await page.route('**/api/monitor/v1/recording', route => route.fulfill({json:{
      receiver_session_id:id,processes:{'spark-sim':{state:'RUNNING'}},
      recording:{format:'MS',duration_seconds:3600,state:'RECORDING',recording_id:'simulated-capture',
        node_results:{'spark-sim':{state:'RECORDING',rows_received:'8126',rows_written:'8124',recording_integrity:'待封存'}}}
    }}));
    await page.goto('http://' + addr);
    await page.waitForFunction(()=>document.querySelector('#phase').textContent !== '—');
    for (const forceCpu of [false,true]) {
      const raster = await page.evaluate(rasterTest,forceCpu);
      rasters.push(raster);
      assert.equal(raster.latest,String(base+8000n));
      assert.deepEqual(raster.samples,[5,6,7,8]);
      assert.equal(raster.missing,null);
      assert.deepEqual(raster.reordered,[null,5,8]);
      assert.equal(raster.rows,4);
      assert.equal(new Set(raster.dataColors.map(String)).size,4);
      assert.ok(raster.dataColors.every(c => String(c) !== String(raster.nullColor)));
    }
    const pick = async keys=>{
      await page.click('#pickPairs');
      await page.click('#pairClear');
      for(const key of keys) await page.click('#pairGrid button[value="'+key+'"]');
      await page.click('#pairApply');
    };
    await page.click('#pickPairs');
    const cells = page.locator('#pairGrid button');
    assert.equal(await cells.count(),120);
    assert.ok(await page.locator('#pairGrid').evaluate(el=>el.scrollHeight<=el.clientHeight));
    assert.ok(await cells.evaluateAll(bs=>bs.every(b=>{
      const [i,j]=b.value.split(':').map(Number);
      return i<j && +b.style.gridRowStart===i+2 && +b.style.gridColumnStart===j+2;
    })));
    await page.hover('#pairGrid button[value="9:10"]');
    assert.match(await page.textContent('#pairHint'),/10 − 9 · 板内 · B130/);
    await page.screenshot({path:out+'/picker.png'});
    await page.selectOption('#pairFilter','跨板');
    assert.equal(await cells.count(),64);
    await page.click('#pairClear');
    await page.click('#pairAll');
    assert.equal(await page.textContent('#pairCount'),'已选 64 条');
    await page.selectOption('#pairFilter','板内');
    assert.equal(await cells.count(),56);
    await page.selectOption('#pairFilter','自相关');
    assert.equal(await cells.count(),16);
    await page.click('#pairCancel');
    await pick(['9:10']);
    await page.selectOption('#amplitudeUnit','db');
    await page.waitForFunction(()=>document.querySelector('#phase').textContent !== '—');
    await page.keyboard.press('g');
    await page.selectOption('#locateUnit','mhz');
    await page.fill('#locateValue','1200');
    assert.ok(await page.isDisabled('#locateGo'));
    await page.fill('#locateValue','269.1875');
    await page.click('#locateGo');
    assert.equal(await page.inputValue('#bin'),'3164');
    await page.waitForFunction(()=>document.querySelector('#phase').textContent !== '—' && document.querySelector('#kernel').textContent === '0' &&
      document.querySelector('#activeCadence').textContent.includes('Hz'));
    await page.mouse.move(1,1);
    await page.screenshot({path:out+'/spectrum.png'});
    await page.click('[data-chart="comparison"]');
    await page.waitForFunction(()=>document.querySelector('#backgroundStatus').textContent.includes('demo-01'));
    await page.selectOption('#comparisonSpan','64');
    await page.hover('#backgroundAmplitude');
    await page.waitForFunction(()=>document.querySelector('#plotTooltip').textContent.includes('扣除后'));
    await page.click('[data-trace="raw"]');
    assert.equal(await page.getAttribute('[data-trace="raw"]','aria-pressed'),'false');
    await page.click('[data-trace="raw"]');
    await page.mouse.move(1,1);
    await page.screenshot({path:out+'/comparison.png'});
    await page.click('[data-chart="waterfall"]');
    const rows = id => page.locator(id).evaluate(el=>parseInt(el.textContent.match(/\d+/)?.[0] || '0'));
    await page.waitForFunction(()=>/抽样 [4-9] 行/.test(document.querySelector('#fallSpan').textContent));
    // Wire order starts with bin 0, but the low-frequency half must be on
    // the left in MHz and signed FFT views, including historical rows.
    const left = async (selector, pattern) => {
      await page.hover(selector,{position:{x:2,y:65}});
      await page.waitForFunction(re=>new RegExp(re).test(document.querySelector('#plotTooltip').textContent),pattern.source);
    };
    await left('#amplitudeWaterfall',/20[234]\.\d+ MHz/);
    await page.selectOption('#frequencyUnit','raw');
    await left('#amplitudeWaterfall',/34[23]\.\d+ MHz/);
    await page.selectOption('#frequencyUnit','fft');
    await left('#amplitudeWaterfall',/20[234]\.\d+ MHz/);
    await page.selectOption('#frequencyUnit','mhz');
    const n = await rows('#fallSpan');
    await page.click('#amplitudeWaterfall',{position:{x:200,y:70}});
    await page.waitForFunction(()=>document.querySelector('#phase').textContent !== '—');
    assert.ok(await rows('#fallSpan') >= n, 'focus-only selection must retain rows');
    await pick(['0:10','9:10','2:11','9:12','9:13']);
    const waitGrid = async (kind,count) => page.waitForFunction(({kind,count})=>{
      const cards=[...document.querySelectorAll('#'+kind+'Grid > section:not([hidden])')];
      return cards.length===count && cards.every(el=>el.querySelector('canvas:not([hidden])').width>300);
    },{kind,count});
    await waitGrid('science',4);
    const labels = kind => page.locator('#'+kind+'Grid > section:visible .fall-label').allTextContents();
    assert.deepEqual((await labels('science')).map(x=>x.split('　')[0]),['10 − 0 · 跨板','10 − 9 · 板内 · B130','11 − 2 · 跨板','12 − 9 · 板内 · B130']);
    await page.selectOption('#fallMode','phase');
    await waitGrid('science',4);
    await page.hover('#scienceGrid section:nth-child(3) canvas:not([hidden])');
    await page.waitForFunction(()=>document.querySelector('#plotTooltip').textContent.includes('11 − 2 · 跨板'));
    await page.mouse.move(1,1);
    await page.screenshot({path:out+'/multi-x.png'});
    await page.click('#science [aria-label="下一组"]');
    await waitGrid('science',1);
    assert.ok((await labels('science'))[0].startsWith('13 − 9 · 板内 · B130'));
    await page.click('#science [aria-label="上一组"]');
    await waitGrid('science',4);
    await page.click('#science .expand');
    await page.keyboard.press('Escape');
    assert.ok(await page.locator('#matrix').isVisible());
    await page.click('[data-tab="fengine"]');
    await page.selectOption('#reference','9');
    await page.fill('#targets','8,10,11,12,13');
    await page.click('#apply');
    await page.selectOption('#profile','high');
    await page.click('[data-chart="fastWaterfall"]');
    await page.waitForFunction(()=>parseInt(document.querySelector('#fastFallSpan').textContent.split(' ')[1]) >= 15);
    await waitGrid('fast',4);
    await left('#fastWaterfall',/20[234]\.\d+ MHz/);
    assert.deepEqual((await labels('fast')).map(x=>x.split('　')[0]),['输入 9 · 参考','输入 8','输入 10','输入 11']);
    await page.hover('#fastGrid section:nth-child(4) canvas:not([hidden])');
    await page.waitForFunction(()=>document.querySelector('#plotTooltip').textContent.includes('输入 11'));
    await page.mouse.move(1,1);
    await page.screenshot({path:out+'/multi-f.png'});
    await page.click('#fengine [aria-label="下一组"]');
    await waitGrid('fast',3);
    assert.deepEqual((await labels('fast')).map(x=>x.split('　')[0]),['输入 9 · 参考','输入 12','输入 13']);
    await page.click('#fengine .fall-nav button:nth-child(2)');
    await waitGrid('fast',1);
    await page.click('#fengine .fall-nav button:first-child');
    await waitGrid('fast',4);
    await page.waitForFunction(()=>parseInt(document.querySelector('#fastFallSpan').textContent.split(' ')[1]) >= 5);
    await page.selectOption('#fastFallColormap','viridis');
    await page.click('#fastFallLock');
    const scale = await page.textContent('#fastFallScaleMin');
    const start = await rows('#fastFallSpan'), t0 = performance.now();
    await page.waitForTimeout(2700);
    const hz = (await rows('#fastFallSpan') - start) * 1000 / (performance.now() - t0);
    assert.equal(await page.textContent('#fastFallScaleMin'),scale);
    await page.screenshot({path:out+'/waterfall.png'});
    await page.hover('#fastWaterfall');
    await page.waitForFunction(()=>document.querySelector('#plotTooltip').textContent.includes('序号'));
    await page.click('#pause');
    const count = await rows('#fastFallSpan');
    await page.waitForTimeout(300);
    assert.equal(await rows('#fastFallSpan'),count);
    await page.click('#pause');
    await page.click('#models > summary');
    await page.waitForFunction(()=>document.querySelector('#fastContexts').textContent.includes('有效区段'));
    await page.click('[data-tab="overview"]');
    await page.click('#nodeDetails > summary');
    await page.waitForFunction(()=>document.querySelector('#details').textContent.includes('接收节点'));
    await page.waitForFunction(()=>document.querySelector('#connection').textContent==='状态已连接');
    await page.screenshot({path:out+'/diagnostics.png',fullPage:true});
    assert.equal(await page.locator('pre').count(),0);
    for (const width of [1280,1024,768,390]) {
      await page.setViewportSize({width,height:844});
      for (const tab of ['overview','science','fengine']) {
        await page.click('[data-tab="'+tab+'"]');
        if (tab !== 'overview') assert.ok(await page.locator('#bin').evaluate(el=>el.clientWidth > 60), tab+' bin too narrow at '+width);
        assert.ok(await page.evaluate(()=>document.documentElement.scrollWidth<=innerWidth),tab+' overflow at '+width);
      }
    }
    await page.screenshot({path:out+'/mobile.png',fullPage:true});
    assert.deepEqual(errors,[]);
    assert.deepEqual(writes,[]);
    const result = {scope:'offline_synthetic_512_preview_bins',rowsPerSecond:hz,rasters,errors,writes};
    fs.writeFileSync(out+'/result.json',JSON.stringify(result,null,2));
    console.log('PASS waterfall',result);
  } catch(e) { console.error(errors,rasters); throw e; }
  finally { await browser?.close(); panel.kill('SIGTERM'); server.close(); }
})().catch(e=>{console.error(e);process.exitCode=1;server.close();});
