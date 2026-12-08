// Offline display-contract regression for diagonal-ignored baseline matrix. No hardware is contacted.
const { chromium } = require('playwright');
const { spawn } = require('node:child_process');
const http = require('node:http');
const fs = require('node:fs');
const path = require('node:path');
const assert = require('node:assert/strict');

const out = process.env.XENGINE_TEST_OUTPUT || 'build/matrix-diagonal-browser';
fs.mkdirSync(out, { recursive: true });

const id = '22222222-2222-4222-8222-222222222222';
const inputs = Array.from({ length: 16 }, (_, idx) => ({
  id: idx,
  board_id: idx < 8 ? 7 : 42,
  board_input: idx % 8,
  antenna: 'ANT' + Math.floor(idx / 2),
  polarization: idx % 2 ? 'Y' : 'X'
}));
const bins = [2304, 2305, 2306, 2307];
const base = 9007199254740999000n;
let cohMode = 'gradient';
const requests = [];

function statusPayload() {
  return {
    state: 'RECEIVING',
    running: true,
    valid_data: true,
    inputs,
    owned_blocks: [9],
    observation_id: id,
    node_id: 'spark-fixture',
    data_origin: 'simulator',
    time_kind: 'simulated',
    sample_rate_hz: 320000000,
    center_hz: 200000000,
    latest_sample0: String(base + 320000000n),
    recording: { state: 'idle' },
    receive_integrity: { kernel_drops: '0', user_ring_drops: '0' }
  };
}

function snapshotPayload(q) {
  const ref = Number(q.get('reference') || 0);
  const targets = (q.get('targets') || '1').split(',').map(Number);
  const focus = Number(q.get('bin') ?? 2304);
  const seq = Math.floor(Date.now() / 100);
  const start = base + BigInt(seq) * 32000000n;
  const matrix = [];
  for (let i = 0; i < 16; i++) {
    for (let j = i; j < 16; j++) {
      const coherence = i === j
        ? 1.0
        : (cohMode === 'gradient' ? Number((0.02 + 0.01 * ((i + j) % 10)).toFixed(6)) : 1.0);
      matrix.push({
        i,
        j,
        mean: i === j ? [100, 0] : [0, -100],
        coherence,
        count: '7812',
        flags: 0
      });
    }
  }
  return {
    schema: 'xengine.monitor.frame.v1',
    science_age_ms: 8,
    fast_age_ms: 8,
    dropped: '0',
    catalog: {
      ...statusPayload(),
      receiver_session_id: id + '-rx',
      boards: [{ board_id: 7 }, { board_id: 42 }],
      raw_bins: bins,
      power_unit: 'SPEC_output_squared'
    },
    science: {
      sequence: String(seq),
      start_sample0: String(start),
      end_sample0: String(start + 32000000n),
      reference: ref,
      focus_bin: focus,
      expected_spectra: 7812,
      bins,
      auto_db: inputs.map((_, idx) => bins.map((_b, k) => 40 + idx + k)),
      traces: targets.map(target => ({
        target,
        real: bins.map(() => 0),
        imag: bins.map(() => 100),
        count: bins.map(() => '7812'),
        flags: bins.map(() => 0)
      })),
      matrix
    },
    fast: null
  };
}

(async () => {
  const upstream = http.createServer((req, res) => {
    requests.push([req.method, req.url]);
    res.setHeader('content-type', 'application/json');
    if (req.method !== 'GET') {
      res.writeHead(405);
      return res.end('{}');
    }
    const u = new URL(req.url, 'http://localhost');
    if (u.pathname === '/api/status') return res.end(JSON.stringify(statusPayload()));
    if (u.pathname === '/api/monitor/v1/snapshot') return res.end(JSON.stringify(snapshotPayload(u.searchParams)));
    res.writeHead(503);
    res.end('{}');
  });
  await new Promise(resolve => upstream.listen(0, '127.0.0.1', resolve));

  const portProbe = http.createServer();
  await new Promise(resolve => portProbe.listen(0, '127.0.0.1', resolve));
  const port = portProbe.address().port;
  await new Promise(resolve => portProbe.close(resolve));

  const panel = spawn(
    process.env.XENGINE_MONITOR_BINARY || 'target/debug/xengine-monitor',
    ['--current-backend', `http://127.0.0.1:${upstream.address().port}`, '--listen', `127.0.0.1:${port}`],
    { stdio: ['ignore', 'ignore', 'pipe'] }
  );
  let panelLog = '';
  panel.stderr.on('data', d => { panelLog += d; });

  const browser = await chromium.launch({ headless: true });
  const page = await browser.newPage({ viewport: { width: 1600, height: 1100 } });
  const errors = [];
  page.on('pageerror', e => errors.push(String(e)));

  try {
    const baseUrl = `http://127.0.0.1:${port}`;
    for (let i = 0; i < 60; i++) {
      try {
        if ((await fetch(`${baseUrl}/health/live`)).ok) break;
      } catch {}
      await new Promise(resolve => setTimeout(resolve, 100));
    }

    await page.goto(baseUrl);
    await page.waitForFunction(() => {
      const s = document.querySelector('#matrix')._matrixState;
      return s && s.mode === 'phase' && s.diagonalIgnored === true && s.diagNull === true;
    }, { timeout: 20000 });
    assert.ok((await page.locator('#matrixScaleMin').textContent()).includes('180'));

    cohMode = 'gradient';
    await page.selectOption('#matrixMode', 'coherence');
    await page.waitForFunction(() => (
      document.querySelector('#matrix')._matrixState?.mode === 'coherence'
      && document.querySelector('#matrixScaleMin').textContent === '0.020000'
      && document.querySelector('#matrixScaleMax').textContent === '0.110000'
    ), { timeout: 10000 });
    const cohState = await page.evaluate(() => document.querySelector('#matrix')._matrixState);
    assert.equal(cohState.diagonalIgnored, true);
    assert.equal(cohState.diagNull, true);
    assert.ok(Math.abs(cohState.range[0] - 0.02) < 1e-9 && Math.abs(cohState.range[1] - 0.11) < 1e-9);

    cohMode = 'uniform';
    await page.waitForFunction(() => (
      document.querySelector('#matrix')._matrixState?.mode === 'coherence'
      && document.querySelector('#matrixScaleMin').textContent === '0.000000'
      && document.querySelector('#matrixScaleMax').textContent === '1.000000'
    ), { timeout: 10000 });
    assert.equal(await page.evaluate(() => document.querySelector('#matrix')._matrixState.diagNull), true);

    await page.selectOption('#matrixMode', 'coverage');
    await page.waitForFunction(() => (
      document.querySelector('#matrix')._matrixState?.mode === 'coverage'
      && document.querySelector('#matrixScaleMin').textContent === '0.000000'
      && document.querySelector('#matrixScaleMax').textContent === '1.000000'
    ), { timeout: 10000 });
    assert.equal(await page.evaluate(() => document.querySelector('#matrix')._matrixState.diagNull), true);

    const mBox = await page.locator('#matrix').boundingBox();
    await page.mouse.move(mBox.x + mBox.width * (0.5 / 16), mBox.y + mBox.height * (0.5 / 16));
    await page.waitForFunction(() => document.querySelector('#matrixLegend').textContent.includes('自相关(对角已忽略)'), { timeout: 5000 });

    assert.deepEqual(errors, []);
    assert.ok(requests.every(([method]) => method === 'GET'));

    await page.screenshot({ path: path.join(out, 'matrix-diagonal-ignored.png'), fullPage: true });
    fs.writeFileSync(
      path.join(out, 'result.json'),
      JSON.stringify({
        status: 'PASS',
        scope: 'offline_actual_monitor_binary',
        hardware_writes: 0,
        browser_errors: errors,
        scenarios: ['phase_diag_ignored', 'coherence_off_diag_autoscale', 'coherence_uniform_fallback', 'coverage_diag_ignored', 'diagonal_hover_label']
      }, null, 2) + '\n'
    );
    console.log('PASS baseline matrix diagonal ignored and off-diagonal coherence auto-scaled');
  } finally {
    await browser.close();
    panel.kill('SIGTERM');
    await new Promise(resolve => upstream.close(resolve));
    fs.writeFileSync(path.join(out, 'monitor.log'), panelLog);
  }
})().catch(error => {
  console.error(error);
  process.exitCode = 1;
});
