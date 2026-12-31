import {
  sparkLabel, finite, phase, wrap, oriented, relativeSeconds, quality,
  clusterFrequency, formatCompact, findPeak, phaseStats
} from './model.js';
import { line, Heatmap, Waterfall, phasor, drawWaterfallOverlay, colors } from './plots.js';
import { createClusterPerf, roleName } from './perf.js';

const $ = id => document.getElementById(id);

function put(id, value) {
  const el = $(id);
  if (!el) return;
  const text = String(value);
  if (el.textContent === text) return;
  el.textContent = text;
  if (el.closest('.status-strip')) el.parentElement.title = text;
}

function setConnection(text, tone = 'ok') {
  put('connection', text);
  const el = $('connection');
  el.classList.toggle('bad', tone === 'warn');
  el.classList.toggle('err', tone === 'err');
  const dot = $('statusDot');
  if (dot) {
    dot.classList.toggle('bad', tone === 'warn');
    dot.classList.toggle('err', tone === 'err');
    dot.classList.toggle('live', tone === 'ok' && !paused && text === '实时显示');
  }
}

function setNotice(text, bad = false) {
  put('notice', text);
  $('notice').title = text;
  $('notice').classList.toggle('bad', bad);
}

// Persistent display preferences
const PREF_PREFIX = 'xengine-cluster-';
const prefDefs = {
  frequencyUnit: ['mhz', 'fft', 'raw'],
  amplitudeUnit: ['db', 'linear', 're', 'im'],
  phaseUnit: ['deg', 'rad'],
  powerUnit: ['db', 'linear'],
  coherenceUnit: ['ratio', 'percent'],
  timeUnit: ['s', 'ms'],
  fallColormap: ['inferno', 'viridis', 'teal', 'gray'],
  fastFallColormap: ['inferno', 'viridis', 'teal', 'gray'],
  fallDepth: ['60', '240', '600'],
  fastFallDepth: ['60', '240', '600'],
  matrixMode: ['phase', 'coherence', 'coverage'],
};
function loadPref(key, allowed) {
  try {
    const v = localStorage.getItem(PREF_PREFIX + key);
    return allowed.includes(v) ? v : null;
  } catch { return null; }
}
function savePref(key, value) {
  try { localStorage.setItem(PREF_PREFIX + key, value); } catch {}
}

let fallDb = true;
try {
  if (localStorage.getItem(PREF_PREFIX + 'fallDb') === '0') fallDb = false;
} catch {}

// Application state
let tab = 'science';
const choices = { science: 'spectrum', fast: 'fastSpectrum' };
let run = null;
let fleet = [];
let hubUrl = '';
let scope = '';
let selectedRunId = new URLSearchParams(location.search).get('run') || '';
let refIdx = 0;
let tgtIdx = 1;
let focusBin = 0;
let paused = false;
let stale = false;
let errors = {};
let stream = null;
let dataStreamKey = '';
let subscribedFocus = null;
let focusTimer = null;
let discoverTimer = null;
let lastFrameAt = 0;
let frameCountWindow = 0;
let latestFrame = null;
let latestLookup = new Map();
let latestMatrix = null;
let latestPhases = null;
let latestMeta = {};
let trendRows = [];
let bins = [];
let fastBins = [];
let fastBinOrderMode = 'freq';
const fastNodeBins = new Map();
let binOrderMode = 'freq'; // 'freq' (8..15, 0..7) or 'raw' (0..15)
let scopeLayoutKey = '';
let blocksLayoutKey = '';
let overviewNodesKey = '';
const overviewCardEls = new Map();
let perfSummaries = new Map();
let dirty = true;
let lockAmplitude = false;
let amplitudeRange = null;
let cursorBin = null;
let lastOverviewPoll = 0;

const peakHoldEnabled = { science: false, fast: false };
const peakHoldMap = { science: new Map(), fast: new Map() };
const zoom = { spectrum: null, trend: null, fastSpectrum: null };
const zoomY = { amplitude: null, spectrumPhase: null, trend: null, fastSpectrum: null };
const yAxisHover = { amplitude: false, spectrumPhase: false, trend: false, fastSpectrum: false };
const dragBox = { spectrum: null, trend: null, fastSpectrum: null };
const hoverX = { spectrum: null, trend: null, fastSpectrum: null };
const waterfallHover = { science: null, fast: null };
const plotGeoms = {};
const renderedSeries = {};

const falls = {
  amp: new Waterfall($('amplitudeWaterfall'), 600, 'power'),
  phase: new Waterfall($('phaseWaterfall'), 600, 'phase'),
  fast: new Waterfall($('fastWaterfall'), 600, 'power'),
};
const matrixCanvas = new Heatmap($('matrix'));
const clusterPerf = createClusterPerf({
  onSummary(nodeId, summary) {
    perfSummaries.set(nodeId, summary);
    if (tab === 'overview') {
      updateOverviewNodeCard(nodeId);
      updateBandwidthKpi();
    }
  }
});

// Restore saved preferences into controls
for (const [id, allowed] of Object.entries(prefDefs)) {
  const el = $(id);
  const saved = loadPref(id, allowed);
  if (el && saved) el.value = saved;
}
$('frequencyUnitF').value = $('frequencyUnit').value;
$('fallDb').setAttribute('aria-pressed', String(fallDb));
$('fallDb').textContent = fallDb ? 'dB 标度' : '线性标度';
falls.amp.setColormap($('fallColormap').value);
falls.fast.setColormap($('fastFallColormap').value);
syncColorbar('fallColorbar', $('fallColormap').value);
syncColorbar('fastFallColorbar', $('fastFallColormap').value);
for (const wf of [falls.amp, falls.phase]) wf.limit = Number($('fallDepth').value);
falls.fast.limit = Number($('fastFallDepth').value);

// Helpers
const isFastTab = () => tab === 'fast';
const currentMode = () => isFastTab() ? 'fast' : $('scienceSource').value;
const isFastMode = () => currentMode() === 'fast';
const isRad = () => $('phaseUnit').value === 'rad';
const phaseLimit = () => isRad() ? Math.PI : 180;
const phaseUnit = () => isRad() ? 'rad' : '°';
const phaseValue = deg => finite(deg) ? (isRad() ? deg * Math.PI / 180 : deg) : null;
const phaseText = deg => finite(deg) ? (isRad() ? (deg * Math.PI / 180).toFixed(3) + ' rad' : deg.toFixed(2) + '°') : '—';
const coherenceText = v => finite(v) ? ($('coherenceUnit').value === 'percent' ? (v * 100).toFixed(1) + '%' : v.toFixed(3)) : '—';
const pctText = v => v == null || !Number.isFinite(v) ? '—' : (v * 100).toFixed(3) + '%';
const timeFactor = () => $('timeUnit').value === 'ms' ? 1000 : 1;

function freqHz(bin, input = refIdx) {
  return run ? clusterFrequency(bin, run, input) : bin;
}
function freqValue(bin, input = refIdx) {
  const unit = $('frequencyUnit').value;
  if (unit === 'mhz') return freqHz(bin, input) / 1e6;
  if (unit === 'fft') return bin < 2048 ? bin + 2048 : bin - 2048;
  return bin;
}
function freqUnitLabel() {
  const unit = $('frequencyUnit').value;
  return unit === 'mhz' ? 'MHz' : unit === 'fft' ? 'FFT bin' : '原始 bin';
}
function formatFreqTick(val, bin) {
  if ($('frequencyUnit').value === 'mhz') return val.toFixed(2);
  return String(bin);
}
function amplitudeUnitLabel() {
  const u = $('amplitudeUnit').value;
  if (u === 'db') return 'dB(SPEC²)';
  if (u === 'linear') return 'SPEC²';
  if (u === 're') return 'Re';
  return 'Im';
}
function scienceValue(entry) {
  if (!entry) return null;
  const u = $('amplitudeUnit').value;
  if (u === 'db') return entry.db;
  if (u === 'linear') return entry.amp;
  if (u === 're') return entry.re;
  return entry.im;
}
function powerValue(dbVal) {
  if (!finite(dbVal)) return null;
  return $('powerUnit').value === 'linear' ? Math.pow(10, dbVal / 10) : dbVal;
}
function powerUnitLabel() {
  return $('powerUnit').value === 'linear' ? 'SPEC²' : 'dB(SPEC²)';
}
function inputName(idx) {
  const v = run?.inputs?.[idx];
  return v ? `${idx} · ${v.antenna} ${v.polarization}` : String(idx);
}
function pairLabel(r, t) {
  return `${t} − ${r}`;
}
function ownerOf(bin) {
  return run?.blocks?.[bin >> 8] || null;
}
function isOwned(bin) {
  return Boolean(ownerOf(bin));
}
function syncColorbar(elId, cmap) {
  const el = $(elId);
  if (!el) return;
  el.classList.remove('inferno', 'viridis', 'teal', 'gray', 'coverage');
  if (cmap) el.classList.add(cmap);
}

function nodeHealthInfo(n) {
  const s = n?.status || {};
  const err = errors[n?.id] || s.error || '';
  if (!s.state || s.state === '不可用') return { tone: 'err', color: '#ff7b89', label: s.state || '等待读数', err };
  if (s.state !== 'RECEIVING' || !s.valid) return { tone: 'err', color: '#ff7b89', label: s.state, err };
  if (s.coverage != null && s.coverage < 1) return { tone: 'warn', color: '#f0bf7a', label: '覆盖不足', err };
  return { tone: 'ok', color: '#52dec8', label: '接收中', err };
}

function orderedBlocks() {
  if (!run) return [];
  const rawOrder = $('frequencyUnit').value === 'raw';
  const order = Array.from({ length: 16 }, (_, i) => rawOrder ? i : (i + 8) % 16);
  return order.filter(b => !scope || run.blocks[b] === scope);
}

function nodeName(id) {
  const node = run?.nodes.find(n => n.id === id);
  return node ? sparkLabel(node) : id;
}

function expectedFastNodeBins(nodeId) {
  if (fastNodeBins.has(nodeId)) return fastNodeBins.get(nodeId);
  if (!run) return [];
  const all = [];
  for (let b = 0; b < 16; b++) {
    if (run.blocks[b] === nodeId) {
      for (let i = 0; i < 256; i++) all.push(b * 256 + i);
    }
  }
  const step = Math.max(1, Math.ceil(all.length / 512));
  return all.filter((_, idx) => idx % step === 0);
}

function rebuildFastBins(reorderWaterfall = false) {
  if (!run) { fastBins = []; return; }
  const nextOrderMode = $('frequencyUnit').value === 'raw' ? 'raw' : 'freq';
  const prevFast = fastBins;
  const targetNodes = run.nodes.filter(n => !scope || n.id === scope);
  const set = new Set();
  for (const n of targetNodes) {
    for (const b of expectedFastNodeBins(n.id)) set.add(b);
  }
  const signed = b => b < 2048 ? b : b - 4096;
  const nextFast = [...set].sort((a, b) => nextOrderMode === 'raw' ? a - b : signed(a) - signed(b));
  const sameSet = prevFast.length === nextFast.length && reorderWaterfall && nextOrderMode !== fastBinOrderMode;
  if (sameSet && prevFast.length) {
    const oldIdx = new Map(prevFast.map((b, i) => [b, i]));
    const perm = nextFast.map(b => oldIdx.get(b));
    if (perm.every(i => i !== undefined)) falls.fast.reorderColumns(perm);
  }
  fastBins = nextFast;
  fastBinOrderMode = nextOrderMode;
}

function rebuildBins(reorderWaterfalls = false) {
  if (!run) { bins = []; fastBins = []; return; }
  const nextOrderMode = $('frequencyUnit').value === 'raw' ? 'raw' : 'freq';
  const prevBins = bins;
  const nextBlocks = orderedBlocks();
  const nextBins = nextBlocks.flatMap(b => Array.from({ length: 256 }, (_, i) => b * 256 + i));
  const sameSet = prevBins.length === nextBins.length && reorderWaterfalls && nextOrderMode !== binOrderMode;
  if (sameSet && prevBins.length) {
    const oldIdx = new Map(prevBins.map((b, i) => [b, i]));
    const perm = nextBins.map(b => oldIdx.get(b));
    if (perm.every(i => i !== undefined)) {
      falls.amp.reorderColumns(perm);
      falls.phase.reorderColumns(perm);
    }
  }
  bins = nextBins;
  binOrderMode = nextOrderMode;
  rebuildFastBins(reorderWaterfalls);

  if (!bins.includes(focusBin)) {
    const firstOwned = bins.find(isOwned) ?? bins[0] ?? 0;
    focusBin = firstOwned;
    $('focusInput').value = String(focusBin);
  }
  const ownedCount = bins.filter(isOwned).length;
  put('rangeSummary', `${nodeName(scope) || '全部节点'} · ${ownedCount} bin · ${run.inputs.length} 输入`);
  put('stripScope', scope ? `${nodeName(scope)} (${ownedCount})` : `全频带 (${ownedCount})`);
}

function clearStreamData() {
  latestFrame = null;
  latestLookup = new Map();
  latestMatrix = null;
  latestPhases = null;
  latestMeta = {};
  trendRows = [];
  lastFrameAt = 0;
  frameCountWindow = 0;
  amplitudeRange = null;
  peakHoldMap.science.clear();
  peakHoldMap.fast.clear();
  falls.amp.clear();
  falls.phase.clear();
  falls.fast.clear();
  for (const id of ['frequency', 'phase', 'coherence', 'count', 'focusAmp', 'fastFocus', 'fastDetailNode', 'fastDetailPower', 'fastDetailPhase', 'fastDetailCoh', 'fastDetailMeta', 'windowSummary']) {
    put(id, '—');
  }
  const dial = $('phaseDial');
  if (dial) dial.classList.add('empty');
  $('coherenceBar').style.width = '0%';
  $('countBar').style.width = '0%';
  dirty = true;
}

function clearZoomState() {
  zoom.spectrum = null;
  zoom.trend = null;
  zoom.fastSpectrum = null;
  zoomY.amplitude = null;
  zoomY.spectrumPhase = null;
  zoomY.trend = null;
  zoomY.fastSpectrum = null;
  amplitudeRange = null;
  updateZoomButtons();
}

function updateZoomButtons() {
  $('resetZoom').hidden = !(zoom.spectrum || zoomY.amplitude || zoomY.spectrumPhase);
  $('resetTrendZoom').hidden = !(zoom.trend || zoomY.trend);
  $('resetFastZoom').hidden = !(zoom.fastSpectrum || zoomY.fastSpectrum);
}

// Header & Scope Strip Rendering
function renderStatusStrip() {
  if (!run) {
    for (const id of ['stripRun', 'stripNodes', 'stripScope', 'stripCoverage', 'stripKernel', 'stripRing']) put(id, '—');
    return;
  }
  put('stripRun', run.id);
  const okNodes = run.nodes.filter(n => nodeHealthInfo(n).tone === 'ok').length;
  put('stripNodes', `${okNodes} / ${run.nodes.length}`);
  $('stripNodes').classList.toggle('healthy', okNodes === run.nodes.length && run.nodes.length > 0);
  $('stripNodes').classList.toggle('bad', okNodes < run.nodes.length);

  const covs = run.nodes.map(n => n.status?.coverage).filter(finite);
  const minCov = covs.length ? Math.min(...covs) : null;
  put('stripCoverage', pctText(minCov));
  $('stripCoverage').classList.toggle('healthy', minCov !== null && minCov >= 1);
  $('stripCoverage').classList.toggle('bad', minCov !== null && minCov < 1);

  const anyNullKernel = run.nodes.some(n => n.status?.kernel == null);
  const anyNullRing = run.nodes.some(n => n.status?.drops == null);
  const kernelSum = anyNullKernel ? null : run.nodes.reduce((a, n) => a + BigInt(n.status.kernel || 0), 0n);
  const ringSum = anyNullRing ? null : run.nodes.reduce((a, n) => a + BigInt(n.status.drops || 0), 0n);
  put('stripKernel', kernelSum === null ? '—' : kernelSum.toString());
  put('stripRing', ringSum === null ? '—' : ringSum.toString());
  $('stripKernel').classList.toggle('bad', kernelSum !== null && kernelSum > 0n);
  $('stripRing').classList.toggle('bad', ringSum !== null && ringSum > 0n);
}

function renderNotice() {
  if (!run) return;
  const msgs = [...Object.values(errors)];
  if (stale) msgs.push('Hub 拓扑暂不可用');
  for (const n of run.nodes) {
    const s = n.status || {};
    if (s.valid && s.coverage != null && s.coverage < 1) msgs.push(`${sparkLabel(n)} 覆盖率不足 (${pctText(s.coverage)})`);
    if (s.error) msgs.push(`${sparkLabel(n)}: ${s.error}`);
  }
  const uniqueMsgs = [...new Set(msgs.filter(Boolean))];
  if (uniqueMsgs.length) {
    setNotice(uniqueMsgs.join(' · '), true);
  } else if (paused) {
    setNotice('视图已冻结 · 上游订阅已释放', false);
  } else if (tab === 'overview') {
    setNotice('集群健康与节点性能每秒更新 · 不占用节点显示槽', false);
  } else if (latestFrame) {
    const expectedNodes = scope ? 1 : run.nodes.length;
    const gotNodes = latestFrame.parts.filter(p => !scope || p.id === scope).length;
    if (gotNodes < expectedNodes) {
      setNotice(`当前窗口缺少节点帧 (${gotNodes}/${expectedNodes}) · 缺失频段留空`, true);
    } else {
      setNotice(isFastMode() ? 'F 输出 SPEC · 8 谱抽样预览 · ≤15 Hz' : `sample0 严格对齐 · ${latestMeta.spectra ?? '—'} 谱积分`, false);
    }
  } else {
    setNotice('等待共同采样窗首帧', false);
  }
}

function renderScopeAndBlocks() {
  if (!run) {
    scopeLayoutKey = '';
    blocksLayoutKey = '';
    $('scopePills').replaceChildren();
    $('blocks').replaceChildren();
    return;
  }
  const nextScopeKey = JSON.stringify([run.id, run.nodes.map(n => [n.id, n.url])]);
  if (nextScopeKey !== scopeLayoutKey) {
    scopeLayoutKey = nextScopeKey;
    const pills = [];
    const allBtn = document.createElement('button');
    allBtn.type = 'button';
    allBtn.className = 'scope-pill';
    allBtn.dataset.scope = '';
    allBtn.textContent = '全频带';
    allBtn.onclick = () => chooseScope('');
    pills.push(allBtn);

    for (const n of run.nodes) {
      const group = document.createElement('span');
      group.className = 'scope-pill-group';
      const btn = document.createElement('button');
      btn.type = 'button';
      btn.className = 'scope-pill';
      btn.dataset.scope = n.id;
      const dot = document.createElement('i');
      dot.className = 'node-dot';
      btn.append(dot, document.createTextNode(sparkLabel(n)));
      btn.onclick = () => chooseScope(n.id);
      const link = document.createElement('a');
      link.className = 'scope-ext';
      link.href = n.url;
      link.target = '_blank';
      link.rel = 'noopener noreferrer';
      link.textContent = '↗';
      link.title = `打开 ${sparkLabel(n)} 单机监控`;
      group.append(btn, link);
      pills.push(group);
    }
    $('scopePills').replaceChildren(...pills);
  }

  const nextBlocksKey = JSON.stringify([run.id, run.blocks]);
  if (nextBlocksKey !== blocksLayoutKey) {
    blocksLayoutKey = nextBlocksKey;
    const blockBtns = Array.from({ length: 16 }, (_, i) => {
      const b = (i + 8) % 16;
      const owner = run.blocks[b];
      const el = document.createElement('button');
      el.type = 'button';
      el.dataset.block = String(b);
      el.textContent = String(b).padStart(2, '0');
      el.disabled = !owner;
      const f0 = (freqHz(b * 256) / 1e6).toFixed(2);
      el.title = owner ? `频块 ${String(b).padStart(2, '0')} · ${nodeName(owner)} · ${f0} MHz` : `频块 ${String(b).padStart(2, '0')} · 未分配`;
      el.onclick = () => {
        if (owner) chooseScope(scope === owner ? '' : owner);
      };
      return el;
    });
    $('blocks').replaceChildren(...blockBtns);
  }

  // Update existing DOM nodes in place (never destroy buttons during click)
  const infoMap = new Map(run.nodes.map(n => [n.id, nodeHealthInfo(n)]));
  for (const btn of $('scopePills').querySelectorAll('button.scope-pill')) {
    const id = btn.dataset.scope;
    btn.classList.toggle('active', scope === id);
    if (id) {
      const info = infoMap.get(id);
      const dot = btn.querySelector('.node-dot');
      if (dot && info) dot.className = 'node-dot ' + info.tone;
      if (info) btn.title = `${nodeName(id)} (${info.label}) · 点击筛选该节点频段`;
    }
  }
  const focusBlock = focusBin >> 8;
  for (const el of $('blocks').children) {
    const b = Number(el.dataset.block);
    const owner = run.blocks[b];
    const info = owner ? infoMap.get(owner) : null;
    el.style.setProperty('--blk-color', owner ? (info?.color || '#52dec8') : '#46566a');
    el.classList.toggle('in-scope', Boolean(owner && (!scope || scope === owner)));
    el.classList.toggle('has-focus', b === focusBlock);
  }
  renderNotice();
}

function updateOverviewNodeCard(nodeId) {
  const els = overviewCardEls.get(nodeId);
  const n = run?.nodes.find(x => x.id === nodeId);
  if (!els || !n) return;
  const s = n.status || {};
  const info = nodeHealthInfo(n);
  const summary = perfSummaries.get(nodeId);
  const pr = (!summary?.failed && summary?.latestRow) || null;
  const pd = (!summary?.failed && summary?.details) || {};

  els.card.style.setProperty('--node-color', info.color);
  els.card.classList.toggle('selected-perf', clusterPerf.getSelectedNode() === nodeId);
  putEl(els.pill, s.state || '等待读数');
  els.covFill.className = 'gauge-fill' + (s.coverage != null && s.coverage < 1 ? ' warn' : '');
  els.covFill.style.width = s.coverage != null ? Math.max(0, Math.min(100, s.coverage * 100)).toFixed(1) + '%' : '0%';

  const metricVals = [
    [pctText(s.coverage), s.coverage != null && s.coverage < 1 ? 'bad' : s.coverage === 1 ? 'healthy' : ''],
    [s.pps > 0 ? (s.pps / 1e6).toFixed(3) + ' Mpps' : '—', ''],
    [s.gpu != null ? s.gpu.toFixed(2) + ' ms/批' : '—', ''],
    [s.queue ?? '—', ''],
    [s.kernel ?? '—', Number(s.kernel) > 0 ? 'bad' : ''],
    [s.drops ?? '—', Number(s.drops) > 0 ? 'bad' : ''],
    [`${s.late ?? '—'} / ${s.quarantined ?? '—'}`, Number(s.late) > 0 || Number(s.quarantined) > 0 ? 'bad' : ''],
    [s.products ?? '—', ''],
  ];
  metricVals.forEach(([v, cls], i) => {
    putEl(els.metrics[i], String(v));
    els.metrics[i].className = cls;
  });

  // Hardware telemetry strip from /perf
  const hwVals = [
    [finite(pr?.cpu) ? pr.cpu.toFixed(1) + '%' : '—', pr?.cpu > 85],
    [finite(pr?.gpu) ? `${pr.gpu.toFixed(0)}%${finite(pd.gpu?.temperature) ? ' ' + pd.gpu.temperature.toFixed(0) + '°C' : ''}` : '—', pd.gpu?.temperature > 82],
    [finite(pr?.memory) ? pr.memory.toFixed(1) + '%' : '—', pr?.memory > 90],
    [finite(pr?.gbps) ? pr.gbps.toFixed(2) + 'G' : '—', false],
    [finite(pr?.write) ? pr.write.toFixed(0) + 'M/s' : '—', false],
  ];
  hwVals.forEach(([v, hot], i) => {
    putEl(els.hw[i], v);
    els.hw[i].classList.toggle('hot', Boolean(hot));
  });

  // Mini per-core bar strip
  const topo = pd.cpu_topology || {};
  const coreLoads = pd.cores || {};
  const coreIds = Object.keys({ ...topo, ...coreLoads }).sort((a, b) => Number(a) - Number(b));
  const masks = pd.affinity?.masks || {};
  if (coreIds.length) {
    els.miniCores.hidden = false;
    if (els.miniCores.children.length !== coreIds.length) {
      els.miniCores.replaceChildren(...coreIds.map(() => {
        const bar = document.createElement('i');
        bar.className = 'mini-core';
        return bar;
      }));
    }
    coreIds.forEach((cid, i) => {
      const bar = els.miniCores.children[i];
      const pct = coreLoads[cid] ?? 0;
      const irq = pd.softirq_pct?.[cid] ?? 0;
      const kind = topo[cid]?.kind;
      bar.style.setProperty('--busy', Math.min(100, pct).toFixed(1) + '%');
      bar.style.setProperty('--irq', Math.min(100, irq).toFixed(1) + '%');
      bar.style.setProperty('--core-col', kind === 'little' ? '#78b8ff' : '#52dec8');
      const roleLabels = Object.keys(masks[cid] || {}).map(roleName).join(', ');
      bar.title = `CPU ${cid}: ${finite(coreLoads[cid]) ? coreLoads[cid].toFixed(1) + '%' : '—'} (软中断 ${irq.toFixed(1)}%)${roleLabels ? ' · ' + roleLabels : ''}`;
    });
  } else {
    els.miniCores.hidden = true;
  }

  putEl(els.rec, s.recording ? '● 输出活动' : '○ 无活动输出');
  const errText = s.error || errors[n.id] || '';
  els.errBox.hidden = !errText;
  if (errText) putEl(els.errBox, errText);
}

function putEl(el, value) {
  if (el && el.textContent !== value) el.textContent = value;
}

function updateBandwidthKpi() {
  const el = $('kpiBandwidth');
  if (!el) return;
  if (!run) {
    put('kpiBandwidth', '—');
    el.classList.remove('healthy', 'bad');
    put('kpiBandwidthSub', '等待拓扑');
    return;
  }
  const vals = [];
  let verbs = false;
  for (const n of run.nodes) {
    const summary = perfSummaries.get(n.id);
    if (!summary || summary.failed) continue;
    const gbps = summary.latestRow?.gbps;
    if (finite(gbps)) {
      vals.push(gbps);
      if (summary.details?.verbs) verbs = true;
    }
  }
  if (!vals.length) {
    put('kpiBandwidth', '—');
    el.classList.remove('healthy', 'bad');
    put('kpiBandwidthSub', '等待节点网口采样');
    return;
  }
  const totalGbps = vals.reduce((a, b) => a + b, 0);
  put('kpiBandwidth', totalGbps.toFixed(2) + ' Gbit/s');
  const complete = vals.length === run.nodes.length && totalGbps > 0;
  el.classList.toggle('healthy', complete);
  el.classList.toggle('bad', !complete);
  put('kpiBandwidthSub', `${verbs ? '网卡物理口' : '数据口'}合计 · ${vals.length}/${run.nodes.length} 节点`);
}

function renderOverview() {
  if (!run) {
    overviewNodesKey = '';
    overviewCardEls.clear();
    for (const id of ['kpiNodes', 'kpiCoverage', 'kpiPps', 'kpiDrops']) put(id, '—');
    updateBandwidthKpi();
    $('overviewBlocks').replaceChildren();
    $('overviewNodes').replaceChildren(Object.assign(document.createElement('div'), { className: 'empty-banner', textContent: '当前无活动 X 观测，请确认 Hub 中有正在接收的 managed_x 管线。' }));
    clusterPerf.setRun('', []);
    renderFleet();
    return;
  }

  clusterPerf.setRun(run.id, run.nodes);
  updateBandwidthKpi();

  const okCount = run.nodes.filter(n => nodeHealthInfo(n).tone === 'ok').length;
  put('kpiNodes', `${okCount} / ${run.nodes.length}`);
  $('kpiNodes').classList.toggle('healthy', okCount === run.nodes.length);
  $('kpiNodes').classList.toggle('bad', okCount < run.nodes.length);
  const assignedBlocks = Object.values(run.blocks).filter(Boolean).length;
  put('kpiNodesSub', `已分配 ${assignedBlocks} / 16 频块`);

  const covs = run.nodes.map(n => n.status?.coverage).filter(finite);
  const minCov = covs.length ? Math.min(...covs) : null;
  put('kpiCoverage', pctText(minCov));
  $('kpiCoverage').classList.toggle('healthy', minCov !== null && minCov >= 1);
  $('kpiCoverage').classList.toggle('bad', minCov !== null && minCov < 1);

  const ppsVals = run.nodes.map(n => n.status?.pps).filter(v => finite(v) && v >= 0);
  const totalPps = ppsVals.length ? ppsVals.reduce((a, b) => a + b, 0) : null;
  put('kpiPps', totalPps !== null ? (totalPps / 1e6).toFixed(3) + ' Mpps' : '—');

  const kKnown = run.nodes.every(n => n.status?.kernel != null);
  const dKnown = run.nodes.every(n => n.status?.drops != null);
  const kSum = kKnown ? run.nodes.reduce((a, n) => a + BigInt(n.status.kernel || 0), 0n) : null;
  const dSum = dKnown ? run.nodes.reduce((a, n) => a + BigInt(n.status.drops || 0), 0n) : null;
  put('kpiDrops', `${kSum === null ? '—' : kSum} / ${dSum === null ? '—' : dSum}`);
  $('kpiDrops').classList.toggle('bad', (kSum !== null && kSum > 0n) || (dSum !== null && dSum > 0n));

  // 16 frequency blocks grid
  const colorMap = Object.fromEntries(run.nodes.map(n => [n.id, nodeHealthInfo(n).color]));
  $('overviewBlocks').replaceChildren(...Array.from({ length: 16 }, (_, i) => {
    const b = (i + 8) % 16;
    const owner = run.blocks[b];
    const btn = document.createElement('button');
    btn.type = 'button';
    btn.className = 'block-tile';
    btn.disabled = !owner;
    btn.style.setProperty('--blk-color', owner ? (colorMap[owner] || '#52dec8') : '#46566a');
    const fStart = (freqHz(b * 256) / 1e6).toFixed(2);
    const fEnd = (freqHz(b * 256 + 255) / 1e6).toFixed(2);
    const head = document.createElement('div');
    head.className = 'block-tile-head';
    head.innerHTML = `<b>BLK ${String(b).padStart(2, '0')}</b><span>${b * 256}–${b * 256 + 255}</span>`;
    const freqEl = document.createElement('div');
    freqEl.className = 'block-tile-freq';
    freqEl.textContent = `${fStart} – ${fEnd} MHz`;
    const nodeEl = document.createElement('div');
    nodeEl.className = 'block-tile-node';
    nodeEl.textContent = nodeName(owner) || '未分配';
    btn.append(head, freqEl, nodeEl);
    btn.onclick = () => {
      if (!owner) return;
      scope = owner;
      focusBin = b * 256;
      $('focusInput').value = String(focusBin);
      rebuildBins(false);
      switchTab('science');
    };
    return btn;
  }));

  // Node cards built once per run/node-list, updated in place for instant clicks
  const nextKey = JSON.stringify([run.id, run.nodes.map(n => [n.id, n.url])]);
  if (nextKey !== overviewNodesKey) {
    overviewNodesKey = nextKey;
    overviewCardEls.clear();
    const cards = run.nodes.map(n => {
      const card = document.createElement('div');
      card.className = 'node-card';

      const head = document.createElement('div');
      head.className = 'node-card-head';
      const title = document.createElement('h3');
      title.textContent = sparkLabel(n);
      const pill = document.createElement('span');
      pill.className = 'node-state-pill';
      const actions = document.createElement('div');
      actions.className = 'node-card-actions';
      const perfBtn = document.createElement('button');
      perfBtn.type = 'button';
      perfBtn.className = 'ghost';
      perfBtn.textContent = '性能详情';
      perfBtn.onclick = () => {
        clusterPerf.selectNode(n.id);
        for (const id of overviewCardEls.keys()) updateOverviewNodeCard(id);
        $('clusterPerf').scrollIntoView({ behavior: 'smooth', block: 'start' });
      };
      const focusBtn = document.createElement('button');
      focusBtn.type = 'button';
      focusBtn.className = 'ghost';
      focusBtn.textContent = '仅看频谱';
      focusBtn.onclick = () => { scope = n.id; rebuildBins(false); switchTab('science'); };
      const ext = document.createElement('a');
      ext.className = 'button ghost';
      ext.href = n.url;
      ext.target = '_blank';
      ext.rel = 'noopener noreferrer';
      ext.textContent = '单机 ↗';
      actions.append(perfBtn, focusBtn, ext);
      head.append(title, pill, actions);

      const covTrack = document.createElement('span');
      covTrack.className = 'gauge-track';
      const covFill = document.createElement('i');
      covFill.className = 'gauge-fill';
      covTrack.append(covFill);

      // Compact hardware strip (CPU, GPU, Mem, NIC, Disk)
      const hwStrip = document.createElement('div');
      hwStrip.className = 'node-hw-strip';
      const hw = ['CPU', 'GPU', '内存', '网口', '磁盘写'].map(lbl => {
        const box = document.createElement('div');
        box.className = 'node-hw-item';
        const sp = document.createElement('span');
        sp.textContent = lbl;
        const b = document.createElement('b');
        b.textContent = '—';
        box.append(sp, b);
        hwStrip.append(box);
        return b;
      });

      const miniCores = document.createElement('div');
      miniCores.className = 'mini-cores';
      miniCores.hidden = true;

      const metricsWrap = document.createElement('div');
      metricsWrap.className = 'node-card-metrics';
      const metrics = ['覆盖率', '包速率', 'GPU 耗时', '队列峰值', '内核丢弃', '用户环丢弃', '迟到 / 隔离', '积分产物'].map(k => {
        const cell = document.createElement('div');
        const sp = document.createElement('span');
        sp.textContent = k;
        const b = document.createElement('b');
        b.textContent = '—';
        cell.append(sp, b);
        metricsWrap.append(cell);
        return b;
      });

      const foot = document.createElement('div');
      foot.className = 'node-card-foot';
      const owned = Object.entries(run.blocks).filter(([, id]) => id === n.id).map(([b]) => String(b).padStart(2, '0')).join(', ');
      const ownedSpan = document.createElement('span');
      ownedSpan.textContent = `频块: ${owned || '—'}`;
      const rec = document.createElement('span');
      foot.append(ownedSpan, rec);

      const errBox = document.createElement('div');
      errBox.className = 'node-card-error';
      errBox.hidden = true;

      card.append(head, covTrack, hwStrip, miniCores, metricsWrap, foot, errBox);
      overviewCardEls.set(n.id, { card, pill, covFill, hw, miniCores, metrics, rec, errBox });
      return card;
    });
    $('overviewNodes').replaceChildren(...cards);
  }
  for (const n of run.nodes) updateOverviewNodeCard(n.id);

  renderFleet();
  renderInputsTable();
  put('overviewHealthTime', `更新于 ${new Date().toLocaleTimeString()} · 不占用实时显示槽`);
}

function renderFleet() {
  const others = fleet.filter(x => !run?.nodes.some(n => n.url === x.url));
  put('fleetSummary', others.length ? `${others.length} 台未参与当前观测` : '无其他空闲/离线 X 节点');
  $('fleetList').replaceChildren(...others.map(x => {
    const a = document.createElement('a');
    a.className = 'fleet-item';
    a.href = x.url;
    a.target = '_blank';
    a.rel = 'noopener noreferrer';
    a.innerHTML = `<span>${sparkLabel(x)}</span><span class="state">${x.state}</span><span>↗</span>`;
    return a;
  }));
}

function renderInputsTable() {
  if (!run?.inputs?.length) {
    put('inputCount', '—');
    $('inputsTable').replaceChildren();
    return;
  }
  put('inputCount', `${run.inputs.length} 路输入`);
  const q = ($('inputFilter').value || '').trim().toLowerCase();
  const rows = run.inputs.map((v, i) => ({ v, i })).filter(({ v, i }) => {
    if (!q) return true;
    return [i, v.antenna, v.polarization, v.board_id, v.board_input, v.adc].some(x => String(x ?? '').toLowerCase().includes(q));
  });
  $('inputsTable').replaceChildren(...rows.map(({ v, i }) => {
    const tr = document.createElement('tr');
    for (const val of [i, `${v.antenna ?? '—'} / ${v.polarization ?? '—'}`, v.board_id != null ? `B${v.board_id}` : '—', v.adc ?? v.board_input ?? '—']) {
      const td = document.createElement('td');
      td.textContent = String(val);
      tr.append(td);
    }
    return tr;
  }));
}

// Subscription Management
// Only reconnect SSE immediately when dataStreamKey changes (run/mode/ref/tgt/scope).
// When only focusBin changes, keep waterfalls & spectrum intact and debounce matrix refresh.
function closeStream() {
  clearTimeout(focusTimer);
  focusTimer = null;
  if (stream) {
    stream.close();
    stream = null;
  }
}

function openStream(forceReset = false) {
  if (!run || paused || tab === 'overview') {
    closeStream();
    if (paused) setConnection('已冻结视图', 'warn');
    else if (tab === 'overview') setConnection('集群健康轮询', 'ok');
    return;
  }
  const mode = currentMode();
  const nextKey = JSON.stringify([run.id, mode, refIdx, tgtIdx, scope]);
  if (!forceReset && stream && dataStreamKey === nextKey && subscribedFocus === focusBin) return;
  if (forceReset || dataStreamKey !== nextKey) {
    clearStreamData();
  }
  closeStream();
  dataStreamKey = nextKey;
  subscribedFocus = focusBin;
  errors = {};

  const params = new URLSearchParams({
    run: run.id,
    mode,
    a: String(refIdx),
    b: String(tgtIdx),
    focus: String(focusBin),
    scope,
  });
  setConnection('连接中', 'warn');
  const s = stream = new EventSource('/events?' + params.toString());
  s.onopen = () => {
    if (s !== stream) return;
    setConnection('等待首帧', 'warn');
  };
  s.onerror = () => {
    if (s !== stream) return;
    setConnection('订阅中断 · 重连中', 'warn');
    setNotice('订阅中断或节点显示槽已满（每观测最多 3 组），正在重连', true);
  };
  s.addEventListener('health', e => {
    if (s !== stream) return;
    const v = JSON.parse(e.data);
    run.nodes = v.nodes;
    errors = v.errors || {};
    stale = Boolean(v.stale);
    renderStatusStrip();
    renderScopeAndBlocks();
    if (tab === 'fast') renderFastNodesStatus();
  });
  s.addEventListener('frame', e => {
    if (s !== stream || paused) return;
    ingestFrame(JSON.parse(e.data));
  });
}

function scheduleFocusResubscribe() {
  if (!run || paused || tab === 'overview') return;
  trendRows = [];
  latestMatrix = null;
  latestPhases = null;
  dirty = true;
  clearTimeout(focusTimer);
  focusTimer = setTimeout(() => {
    if (!run || paused || tab === 'overview') return;
    if (subscribedFocus !== focusBin) openStream(false);
  }, 120);
}

function chooseScope(nextScope) {
  if (scope === nextScope) return;
  scope = nextScope;
  clearZoomState();
  rebuildBins(false);
  renderStatusStrip();
  renderScopeAndBlocks();
  openStream(true);
  dirty = true;
}

function setFocusBin(nextBin, fromClick = false) {
  const clamped = Math.max(0, Math.min(4095, Math.round(nextBin)));
  if (!Number.isFinite(clamped)) return;
  if (!isOwned(clamped)) {
    setNotice(`bin ${clamped} 未分配给当前观测节点`, true);
    return;
  }
  const owner = ownerOf(clamped);
  if (scope && owner !== scope) {
    scope = '';
    clearZoomState();
    rebuildBins(false);
  }
  if (clamped === focusBin && !fromClick) return;
  focusBin = clamped;
  $('focusInput').value = String(focusBin);
  renderScopeAndBlocks();
  scheduleFocusResubscribe();
}

function ingestFrame(frame) {
  latestFrame = frame;
  lastFrameAt = Date.now();
  frameCountWindow++;
  setConnection('实时显示', 'ok');

  const fast = isFastMode();
  const parts = (frame.parts || []).filter(p => !scope || p.id === scope);
  const lookup = new Map();
  let templateInfo = [];
  let durationMs = null;
  let spectra = null;
  let expected = null;
  let decimation = null;

  for (const p of parts) {
    if (p.duration_ms != null && durationMs == null) durationMs = p.duration_ms;
    if (p.spectra != null && spectra == null) spectra = p.spectra;
    if (p.expected != null && expected == null) expected = p.expected;
    if (p.decimation != null && decimation == null) decimation = p.decimation;
    if (p.template) templateInfo.push(`${nodeName(p.id)} ${p.quality || ''}${p.preview ? ' (候选)' : ''} ${p.template}`);
    if (fast && p.bins.length) {
      const prev = fastNodeBins.get(p.id);
      if (!prev || prev.length !== p.bins.length || prev[0] !== p.bins[0] || prev.at(-1) !== p.bins.at(-1)) {
        fastNodeBins.set(p.id, [...p.bins]);
        rebuildFastBins(false);
      }
    }
    const t = p.trace;
    p.bins.forEach((bin, i) => {
      if (fast) {
        const db = t.db?.[i];
        if (finite(db)) lookup.set(bin, { db, nodeId: p.id });
      } else {
        const r = t.real?.[i];
        const j = t.imag?.[i];
        if (!finite(r) || !finite(j)) return;
        const amp = Math.hypot(r, j);
        const db = 10 * Math.log10(Math.max(1e-20, amp));
        const ph = phase(r, j);
        lookup.set(bin, { re: r, im: j, amp, db, phase: ph, count: t.count?.[i], flags: t.flags?.[i], nodeId: p.id });
      }
    });
  }

  latestLookup = lookup;
  const activeBins = fast ? fastBins : bins;
  latestMeta = {
    start: frame.start,
    end: frame.end,
    durationMs,
    spectra,
    expected,
    decimation,
    templates: templateInfo,
    gotNodes: parts.length,
    expectedNodes: scope ? 1 : run.nodes.length,
    validCount: activeBins.reduce((c, b) => c + (lookup.has(b) ? 1 : 0), 0),
  };

  const focusPart = parts.find(p => p.focus === focusBin);
  latestMatrix = !fast && focusPart?.matrix ? focusPart.matrix : null;
  latestPhases = fast && focusPart?.phases ? focusPart.phases : null;

  // Feed waterfalls continuously (missing bins push null -> NaN gray cell)
  const prodInfo = { start_sample0: frame.start, end_sample0: frame.end, duration_ms: durationMs || 0 };
  if (fast) {
    falls.fast.push(frame.start, fastBins.map(b => lookup.get(b)?.db ?? null), prodInfo);
  } else {
    falls.amp.push(frame.start, bins.map(b => {
      const e = lookup.get(b);
      if (!e) return null;
      return fallDb ? e.db : e.amp;
    }), prodInfo);
    falls.phase.push(frame.start, bins.map(b => lookup.get(b)?.phase ?? null), prodInfo);

    // Feed focus-bin phase trend
    const fe = lookup.get(focusBin);
    const lastRow = trendRows.at(-1);
    if (!lastRow || BigInt(frame.start) > BigInt(lastRow.start)) {
      trendRows.push({
        start: frame.start,
        end: frame.end,
        phaseDeg: fe?.phase ?? null,
        flags: fe?.flags ?? 0,
      });
      if (trendRows.length > 3000) trendRows.shift();
    }
  }

  // Peak hold accumulation
  if (fast && peakHoldEnabled.fast) {
    for (const b of fastBins) {
      const v = powerValue(lookup.get(b)?.db);
      if (finite(v)) {
        const prev = peakHoldMap.fast.get(b);
        if (prev === undefined || v > prev) peakHoldMap.fast.set(b, v);
      }
    }
  } else if (!fast && peakHoldEnabled.science) {
    for (const b of bins) {
      const v = scienceValue(lookup.get(b));
      if (finite(v)) {
        const prev = peakHoldMap.science.get(b);
        if (prev === undefined || v > prev) peakHoldMap.science.set(b, v);
      }
    }
  }

  // Status bar summary
  const modeVal = currentMode();
  const srcEl = $('scienceSourceStatus');
  if (modeVal === 'bgcal' || modeVal === 'bgcal_candidate') {
    const lbl = modeVal === 'bgcal_candidate' ? 'bgcal 候选 · 仅查看' : 'bgcal 扣除预览';
    put('scienceSourceStatus', templateInfo.length ? `${lbl} · ${templateInfo.length} 节点` : `${lbl} · 等待模板`);
    srcEl.classList.toggle('bad', modeVal === 'bgcal_candidate' || !templateInfo.length);
  } else if (fast) {
    put('scienceSourceStatus', '8 谱抽样快速功率');
    srcEl.classList.remove('bad');
  } else {
    put('scienceSourceStatus', 'X 原始输出');
    srcEl.classList.remove('bad');
  }
  put('windowSummary', fast
    ? `${latestMeta.validCount}/${fastBins.length} 抽稀点 · ${latestMeta.gotNodes}/${latestMeta.expectedNodes} 节点`
    : `${latestMeta.validCount}/${bins.length} 点 · ${latestMeta.gotNodes}/${latestMeta.expectedNodes} 节点`);
  renderNotice();
  dirty = true;
}

// Plotting helpers
function buildSeries(transform, color, key, label) {
  const points = bins.map((bin, i) => {
    const prev = i > 0 ? bins[i - 1] : null;
    const contiguous = prev !== null && (bin === prev + 1 || (prev === 4095 && bin === 0));
    return { bin, x: freqValue(bin), y: transform(bin), break: prev !== null && !contiguous };
  });
  return { key, label, color, points };
}

function renderScience() {
  const m = latestMeta;
  const fe = latestLookup.get(focusBin);
  const fOwner = ownerOf(focusBin);
  const fMhz = (freqHz(focusBin) / 1e6).toFixed(5);
  put('frequency', `${fMhz} MHz · #${focusBin}`);
  put('readoutPair', pairLabel(refIdx, tgtIdx));
  put('integrationTime', finite(m.durationMs) ? ` · 积分 ${Number(m.durationMs.toFixed(4))} ms` : '');
  put('legend', `${pairLabel(refIdx, tgtIdx)} · ${inputName(tgtIdx)} − ${inputName(refIdx)}`);

  const cell = latestMatrix?.find(p => p.i === Math.min(refIdx, tgtIdx) && p.j === Math.max(refIdx, tgtIdx));
  const deg = cell ? oriented(cell, refIdx, tgtIdx) : (fe?.phase ?? null);
  put('phase', phaseText(deg));
  put('coherence', coherenceText(cell?.coherence));
  const expCount = m.expected ?? m.spectra;
  const cntStr = cell?.count ?? fe?.count;
  put('count', cntStr != null ? `${cntStr}${expCount != null ? ' / ' + expCount : ''}` : '—');
  put('focusAmp', fe ? `${formatCompact(fe.db, 4)} dB · ${formatCompact(fe.amp, 4)}` : '—');

  const dial = $('phaseDial');
  const needle = $('phaseDialNeedle');
  if (finite(deg)) {
    dial.classList.remove('empty');
    needle.setAttribute('transform', `rotate(${-deg} 32 32)`);
  } else {
    dial.classList.add('empty');
    needle.setAttribute('transform', 'rotate(0 32 32)');
  }
  const cohPct = finite(cell?.coherence) ? Math.max(0, Math.min(100, cell.coherence * 100)) : 0;
  $('coherenceBar').style.width = cohPct.toFixed(1) + '%';
  $('coherenceBar').classList.toggle('warn', finite(cell?.coherence) && cell.coherence < 0.5);
  const ratio = cell && expCount ? quality(cell, expCount) * 100 : (cntStr != null && expCount ? Math.min(100, Number(cntStr) / Number(expCount) * 100) : 0);
  $('countBar').style.width = ratio.toFixed(1) + '%';
  $('countBar').classList.toggle('warn', (cell || cntStr != null) && ratio < 99.9);

  // Quality detail panel
  put('detailNode', nodeName(fOwner) || '未分配');
  put('detailIntegration', m.spectra != null ? `${m.spectra} 谱${finite(m.durationMs) ? ' · ' + m.durationMs.toFixed(3) + ' ms' : ''}` : '—');
  put('detailFlags', fe?.flags ?? cell?.flags ?? '—');
  put('detailWindow', m.start ? `[${m.start}, ${m.end})` : '—');
  put('detailTemplate', m.templates?.length ? m.templates.join(' · ') : '无（原始输出）');
  put('detailCompleteness', m.expectedNodes ? `${m.gotNodes} / ${m.expectedNodes}` : '—');
  put('detailValidPoints', m.validCount != null ? `${m.validCount} / ${bins.length}` : '—');

  // Resolution badge
  const badge = $('resolutionBadge');
  badge.hidden = false;
  const modeVal = currentMode();
  if (modeVal === 'bgcal' || modeVal === 'bgcal_candidate') {
    badge.className = 'downsample-badge';
    badge.textContent = modeVal === 'bgcal_candidate' ? '候选扣除' : 'bgcal 扣除';
  } else {
    badge.className = 'downsample-badge native';
    badge.textContent = '1× 源分辨率';
  }

  // Matrix & phasor
  renderMatrix(expCount);
  if ($('phasor').offsetParent) {
    const pMean = cell?.mean ? { ...cell, target: 0, label: pairLabel(refIdx, tgtIdx), mean: [cell.mean[0], cell.mean[1] * (tgtIdx > refIdx ? -1 : 1)] } : null;
    phasor($('phasor'), pMean ? [pMean] : []);
  }

  const chart = choices.science;
  if (chart === 'spectrum') {
    const ampSeries = [buildSeries(b => scienceValue(latestLookup.get(b)), '#48ddc8', 'amp', pairLabel(refIdx, tgtIdx))];
    const phSeries = [buildSeries(b => phaseValue(latestLookup.get(b)?.phase), '#8da9ff', 'ph', pairLabel(refIdx, tgtIdx))];
    renderedSeries.amp = ampSeries;
    renderedSeries.ph = phSeries;

    const peakHoldPoints = peakHoldEnabled.science
      ? ampSeries[0].points.map(p => ({ ...p, y: peakHoldMap.science.get(p.bin) ?? p.y }))
      : null;
    const peakPoint = findPeak(ampSeries[0].points);
    const hX = finite(hoverX.spectrum) ? hoverX.spectrum : (finite(cursorBin) ? freqValue(cursorBin) : null);
    const axes = { xlabel: freqUnitLabel(), focusX: freqValue(focusBin), hoverX: hX, viewX: zoom.spectrum, dragBox: dragBox.spectrum, formatX: (v) => $('frequencyUnit').value === 'mhz' ? v.toFixed(2) : Math.round(v).toString() };

    const bounds = line($('amplitude'), ampSeries, {
      ...axes,
      ylabel: amplitudeUnitLabel(),
      fillArea: $('amplitudeUnit').value === 'db' || $('amplitudeUnit').value === 'linear',
      peakHoldPoints,
      peakPoint,
      viewY: zoomY.amplitude,
      yAxisHover: yAxisHover.amplitude,
      ...(zoomY.amplitude ? {} : amplitudeRange),
    });
    plotGeoms.amplitude = bounds;
    if (lockAmplitude && !amplitudeRange && !zoomY.amplitude && latestFrame) {
      amplitudeRange = { min: bounds.min, max: bounds.max };
    }

    plotGeoms.spectrumPhase = line($('spectrumPhase'), phSeries, {
      ...axes,
      scatter: true,
      min: -phaseLimit(),
      max: phaseLimit(),
      viewY: zoomY.spectrumPhase,
      yAxisHover: yAxisHover.spectrumPhase,
      phaseAxis: true,
      phaseUnitRad: isRad(),
      ylabel: phaseUnit(),
    });

    const inspectBin = cursorBin ?? focusBin;
    const ie = latestLookup.get(inspectBin);
    put('cursor', ie ? `#${inspectBin} · ${formatCompact(scienceValue(ie), 4)} ${amplitudeUnitLabel()} · ${phaseText(ie.phase)} · ${nodeName(ie.nodeId)}` : `#${inspectBin} · 缺测`);
  } else if (chart === 'trend') {
    const factor = timeFactor();
    const unwrapped = $('unwrap').checked;
    const anchor = trendRows.at(-1)?.end;
    let prev = null, offset = 0, lastEnd = null;
    const pts = trendRows.map(row => {
      let y = row.phaseDeg;
      const gap = lastEnd !== null && row.start !== lastEnd;
      if (gap || !finite(y) || row.flags) { prev = null; offset = 0; }
      if (unwrapped && finite(y)) {
        if (prev !== null) offset += wrap(y - prev) - (y - prev);
        prev = y;
        y += offset;
      }
      lastEnd = row.end;
      return { x: anchor ? relativeSeconds(row.end, anchor) * factor : 0, y: phaseValue(y), break: gap || !finite(y) || Boolean(row.flags) };
    });
    const tSeries = [{ key: 'focus', label: `#${focusBin} · ${pairLabel(refIdx, tgtIdx)}`, color: colors[0], points: pts }];
    renderedSeries.trend = tSeries;
    plotGeoms.trend = line($('trend'), tSeries, {
      ...(unwrapped ? {} : { min: -phaseLimit(), max: phaseLimit(), phaseAxis: true, phaseUnitRad: isRad() }),
      viewX: zoom.trend,
      viewY: zoomY.trend,
      yAxisHover: yAxisHover.trend,
      hoverX: hoverX.trend,
      dragBox: dragBox.trend,
      xlabel: `距最新数据 / ${$('timeUnit').value}`,
      ylabel: phaseUnit(),
    });
    const stats = phaseStats(pts, unwrapped, isRad());
    const statsEl = $('trendStats');
    if (stats.count > 0) {
      const u = phaseUnit();
      statsEl.hidden = false;
      statsEl.innerHTML = `<span>样本 <b>${stats.count}</b></span><span>均值 <b>${stats.mean.toFixed(2)}${u}</b></span><span>σ <b>${stats.std.toFixed(2)}${u}</b></span><span>极差 <b>${stats.span.toFixed(2)}${u}</b></span>`;
    } else {
      statsEl.hidden = true;
    }
  } else if (chart === 'waterfall') {
    const phaseMode = $('fallMode').value === 'phase';
    const wf = phaseMode ? falls.phase : falls.amp;
    const map = $('fallColormap').value;
    if (!phaseMode) wf.setColormap(map);
    wf.sharedLevels = phaseMode ? [-180, 180] : null;
    wf.draw();
    const focusIndex = bins.indexOf(focusBin);
    drawWaterfallOverlay($('scienceFallOverlay'), {
      bins,
      focusIndex,
      waterfall: wf,
      hoverNorm: waterfallHover.science,
      formatX: b => formatFreqTick(freqValue(b), b),
      xUnit: freqUnitLabel(),
    });
    const levels = wf.effectiveLevels();
    const fmtLvl = v => phaseMode ? phaseText(v) : (wf.initialized ? formatCompact(v, 3) + (fallDb ? ' dB' : '') : '—');
    put('fallScaleMin', fmtLvl(levels[0]));
    put('fallScaleMax', fmtLvl(levels[1]));
    syncColorbar('fallColorbar', phaseMode ? '' : map);
    updateFallInfo('fall', wf);
    if (waterfallHover.science) showWaterfallTooltip('science');
  }
}

function renderMatrix(expected) {
  const n = run?.inputs?.length || 0;
  if (!n) return;
  const mode = $('matrixMode').value;
  const cells = Array.from({ length: n }, () => Array(n).fill(null));
  let lo = Infinity, hi = -Infinity;
  for (const p of latestMatrix || []) {
    if (p.i === p.j) continue;
    if (mode === 'coherence' && finite(p.coherence)) {
      if (p.coherence < lo) lo = p.coherence;
      if (p.coherence > hi) hi = p.coherence;
    }
    for (const [r, t] of [[p.i, p.j], [p.j, p.i]]) {
      if (r < 0 || r >= n || t < 0 || t >= n) continue;
      cells[r][t] = mode === 'phase' ? oriented(p, r, t) : mode === 'coherence' ? p.coherence : quality(p, expected);
    }
  }
  const range = mode === 'phase' ? null : (mode === 'coherence' && finite(lo) && finite(hi) && hi - lo > 1e-9 ? [lo, hi] : [0, 1]);
  const drawn = matrixCanvas.draw(cells, mode === 'phase' ? 'phase' : 'coverage', range);
  $('matrixColor').classList.toggle('coverage', mode !== 'phase');
  put('matrixScaleMin', mode === 'phase' ? phaseText(-180) : coherenceText(drawn.min));
  put('matrixScaleMax', mode === 'phase' ? phaseText(180) : coherenceText(drawn.max));

  const outline = $('matrixSelection');
  outline.hidden = false;
  outline.style.cssText = `left:${100 * tgtIdx / n}%;top:${100 * refIdx / n}%;width:${100 / n}%;height:${100 / n}%`;

  const colsWrap = $('matrixColumns');
  const rowsWrap = $('matrixRows');
  if (colsWrap.dataset.n !== String(n)) {
    colsWrap.dataset.n = String(n);
    const step = n > 16 ? 2 : 1;
    colsWrap.style.gridTemplateColumns = `repeat(${n}, minmax(0, 1fr))`;
    rowsWrap.style.gridTemplateRows = `repeat(${n}, minmax(0, 1fr))`;
    colsWrap.replaceChildren(...Array.from({ length: n }, (_, i) => Object.assign(document.createElement('span'), { textContent: i % step === 0 ? String(i) : '' })));
    rowsWrap.replaceChildren(...Array.from({ length: n }, (_, i) => Object.assign(document.createElement('span'), { textContent: i % step === 0 ? String(i) : '' })));
  }
}

function renderFastNodesStatus() {
  if (!run) { $('fastNodesStatus').replaceChildren(); return; }
  const partsById = new Map((latestFrame?.parts || []).map(p => [p.id, p]));
  let arrived = 0;
  $('fastNodesStatus').replaceChildren(...run.nodes.map(n => {
    const p = partsById.get(n.id);
    const row = document.createElement('div');
    row.className = 'fast-node-row';
    const name = document.createElement('span');
    name.textContent = sparkLabel(n);
    const st = document.createElement('span');
    if (errors[n.id]) {
      st.className = 'err';
      st.textContent = errors[n.id];
    } else if (p) {
      arrived++;
      st.className = 'ok';
      st.textContent = `${p.bins.length} 点 · 已对齐`;
    } else {
      st.className = 'warn';
      st.textContent = scope && scope !== n.id ? '未筛选' : '等待帧';
    }
    row.append(name, st);
    return row;
  }));
  put('fastNodesSummary', `${arrived} / ${scope ? 1 : run.nodes.length} 节点`);
}

function nearestFastBin(targetBin) {
  if (!fastBins.length) return -1;
  const fOwner = ownerOf(targetBin);
  let bestIdx = -1, bestDist = Infinity;
  for (let i = 0; i < fastBins.length; i++) {
    const b = fastBins[i];
    const d = Math.abs(b - targetBin);
    const samePenalty = fOwner && ownerOf(b) !== fOwner ? 10000 : 0;
    if (d + samePenalty < bestDist) {
      bestDist = d + samePenalty;
      bestIdx = i;
    }
  }
  return bestIdx;
}

function renderFast() {
  const fOwner = ownerOf(focusBin);
  const fMhz = (freqHz(focusBin) / 1e6).toFixed(5);
  put('fastFocus', `${fMhz} MHz · #${focusBin}`);
  put('fastWindow', latestMeta.start ? `sample0 [${latestMeta.start}, ${latestMeta.end})` : '等待共同 sample0 的 8 谱短窗');
  put('fastDetailNode', nodeName(fOwner) || '未分配');
  let fe = latestLookup.get(focusBin);
  let powerNote = '';
  if (!fe && fastBins.length) {
    const ni = nearestFastBin(focusBin);
    const nb = ni >= 0 ? fastBins[ni] : null;
    if (nb != null && ownerOf(nb) === fOwner && Math.abs(nb - focusBin) <= Math.max(8, (latestMeta.decimation || 4) * 2)) {
      fe = latestLookup.get(nb);
      if (fe) powerNote = ` (#${nb})`;
    }
  }
  put('fastDetailPower', fe ? `${formatCompact(powerValue(fe.db), 4)} ${powerUnitLabel()}${powerNote}` : '—');
  const phInfo = latestPhases?.find(p => p.target === tgtIdx);
  put('fastDetailPhase', phInfo?.mean ? phaseText(phase(...phInfo.mean)) : '—');
  put('fastDetailCoh', phInfo ? coherenceText(phInfo.coherence) : '—');
  put('fastDetailMeta', latestMeta.decimation != null ? `${latestMeta.decimation}× 抽稀 · 8 谱短窗` : '8 谱短窗');
  renderFastNodesStatus();

  if ($('fastPhasor').offsetParent) {
    phasor($('fastPhasor'), latestPhases || []);
  }

  if (choices.fast === 'fastSpectrum') {
    const maxGap = Math.max(1, latestMeta.decimation || 1) * 2;
    const points = fastBins.map((bin, i) => {
      const prev = i > 0 ? fastBins[i - 1] : null;
      const diff = prev !== null ? Math.abs(bin - prev) : 0;
      const wrapAdj = prev === 4095 - (prev % maxGap) || (prev !== null && prev > 3900 && bin < 200);
      const contiguous = prev !== null && (diff <= maxGap || wrapAdj);
      return { bin, x: freqValue(bin), y: powerValue(latestLookup.get(bin)?.db), break: prev !== null && !contiguous };
    });
    const sList = [{ key: 'fast', label: `输入 ${refIdx}`, color: '#38dfd0', points }];
    renderedSeries.fast = sList;
    const peakHoldPoints = peakHoldEnabled.fast
      ? sList[0].points.map(p => ({ ...p, y: peakHoldMap.fast.get(p.bin) ?? p.y }))
      : null;
    plotGeoms.fastSpectrum = line($('fastSpectrum'), sList, {
      ylabel: powerUnitLabel(),
      xlabel: freqUnitLabel(),
      viewX: zoom.fastSpectrum,
      viewY: zoomY.fastSpectrum,
      yAxisHover: yAxisHover.fastSpectrum,
      focusX: freqValue(focusBin),
      hoverX: hoverX.fastSpectrum,
      dragBox: dragBox.fastSpectrum,
      peakHoldPoints,
      peakPoint: findPeak(sList[0].points),
      fillArea: true,
    });
    const inspectBin = cursorBin ?? focusBin;
    const ie = latestLookup.get(inspectBin);
    put('fastCursor', ie ? `#${inspectBin} · ${formatCompact(powerValue(ie.db), 4)} ${powerUnitLabel()} · ${nodeName(ie.nodeId)}` : `#${inspectBin} · 缺测`);
  } else {
    const map = $('fastFallColormap').value;
    falls.fast.setColormap(map);
    falls.fast.sharedLevels = null;
    falls.fast.draw();
    drawWaterfallOverlay($('fastFallOverlay'), {
      bins: fastBins,
      focusIndex: nearestFastBin(focusBin),
      waterfall: falls.fast,
      hoverNorm: waterfallHover.fast,
      formatX: b => formatFreqTick(freqValue(b), b),
      xUnit: freqUnitLabel(),
    });
    const levels = falls.fast.effectiveLevels();
    put('fastFallScaleMin', falls.fast.initialized ? formatCompact(levels[0], 3) + ' dB' : '—');
    put('fastFallScaleMax', falls.fast.initialized ? formatCompact(levels[1], 3) + ' dB' : '—');
    syncColorbar('fastFallColorbar', map);
    updateFallInfo('fastFall', falls.fast);
    if (waterfallHover.fast) showWaterfallTooltip('fast');
  }
}

function updateFallInfo(prefix, wf) {
  const first = wf.infoAt(0), last = wf.infoAt(1);
  const span = first?.start != null && last?.end != null ? relativeSeconds(last.end, first.start) : null;
  put(prefix + 'Span', wf.visible ? `抽样 ${wf.visible} 行${finite(span) ? ' · ' + span.toFixed(2) + ' s' : ''}` : '等待谱数据');
  const lock = $(prefix + 'Lock');
  lock.disabled = !wf.initialized && !wf.rangeOverride;
  lock.setAttribute('aria-pressed', String(Boolean(wf.rangeOverride)));
  put(prefix + 'Lock', wf.rangeOverride ? '解锁色阶' : '锁定色阶');
}

// Floating tooltip helpers
function showTooltip(clientX, clientY, html) {
  const tip = $('plotTooltip');
  if (!tip || !html) { hideTooltip(); return; }
  tip.innerHTML = html;
  tip.hidden = false;
  const pad = 12;
  const rect = tip.getBoundingClientRect();
  let left = clientX + pad, top = clientY + pad;
  if (left + rect.width > window.innerWidth - 8) left = clientX - rect.width - pad;
  if (top + rect.height > window.innerHeight - 8) top = clientY - rect.height - pad;
  tip.style.left = Math.max(8, left) + 'px';
  tip.style.top = Math.max(8, top) + 'px';
}
function hideTooltip() {
  waterfallHover.science = null;
  waterfallHover.fast = null;
  const tip = $('plotTooltip');
  if (tip) tip.hidden = true;
}

function showWaterfallTooltip(kind) {
  const e = waterfallHover[kind];
  const active = kind === 'fast' ? fastBins : bins;
  if (!e || !active.length) return;
  const bin = active[Math.floor(e.x * active.length)];
  const wf = kind === 'fast' ? falls.fast : ($('fallMode').value === 'phase' ? falls.phase : falls.amp);
  const row = wf.infoAt(e.y);
  if (!row) return;
  const latest = wf.infoAt(1);
  const val = wf.sampleAt(e.x, e.y);
  const when = latest?.end != null && row.end != null ? relativeSeconds(row.end, latest.end).toFixed(3) + ' s' : '—';
  const unit = kind === 'fast' ? 'dB(SPEC²)' : ($('fallMode').value === 'phase' ? phaseUnit() : (fallDb ? 'dB(SPEC²)' : 'SPEC²'));
  const valText = finite(val) ? (kind === 'science' && $('fallMode').value === 'phase' ? phaseText(val) : `${formatCompact(val, 4)} ${unit}`) : '缺测 / 缺失节点';
  const fMhz = run ? (freqHz(bin) / 1e6).toFixed(5) + ' MHz' : '';
  const owner = ownerOf(bin) || '未分配';
  showTooltip(e.clientX, e.clientY, `<div class="tt-title">#${bin}${fMhz ? ' · ' + fMhz : ''} · ${nodeName(owner)}</div><div class="tt-row"><span>数值</span><b>${valText}</b></div><div class="tt-row"><span>距最新谱</span><b>${when}</b></div><div class="tt-row"><span>sample0</span><b>${row.start ?? '—'}</b></div>`);
}

// Line plot interactions (zoom, pan, Y-axis zoom, hover, click)
function attachLineInteraction(canvasId, { zoomKey, geomKey, seriesKey, isSpectrum = false, onHover }) {
  const el = $(canvasId);
  if (!el) return;
  let drag = null;
  const isClampZero = () => (canvasId === 'amplitude' && $('amplitudeUnit').value === 'linear') || (canvasId === 'fastSpectrum' && $('powerUnit').value === 'linear');

  const toPlot = (clientX, clientY, geom) => {
    const rect = el.getBoundingClientRect();
    const px = clientX - rect.left, py = clientY - rect.top;
    const { left, right, top, bottom } = geom.plot;
    const rX = Math.max(0, Math.min(1, (px - left) / Math.max(1, right - left)));
    return {
      px, py,
      dataX: geom.xmin + rX * (geom.xmax - geom.xmin),
      inPlot: px >= left && px <= right && py >= top && py <= bottom,
      inYGutter: px < left && py >= top - 8 && py <= bottom + 8,
    };
  };

  el.onpointerdown = e => {
    if (e.button !== 0) return;
    const geom = plotGeoms[geomKey];
    if (!geom) return;
    const { px, py, inYGutter } = toPlot(e.clientX, e.clientY, geom);
    el.setPointerCapture?.(e.pointerId);
    if (inYGutter) {
      drag = { mode: 'y-pan', startPy: py, startClientY: e.clientY, moved: false, origY: [geom.min, geom.max] };
    } else {
      drag = { mode: 'x', startPx: px, startClientX: e.clientX, shift: e.shiftKey, moved: false, origZoom: zoom[zoomKey] ? [...zoom[zoomKey]] : null };
    }
  };

  el.onpointermove = e => {
    const geom = plotGeoms[geomKey];
    if (!geom) return;
    const { px, py, dataX, inYGutter } = toPlot(e.clientX, e.clientY, geom);
    if (drag) {
      if (drag.mode === 'y-pan') {
        if (Math.abs(e.clientY - drag.startClientY) > 3) drag.moved = true;
        if (drag.moved) {
          const span = drag.origY[1] - drag.origY[0];
          const dy = ((py - drag.startPy) / Math.max(1, geom.plot.bottom - geom.plot.top)) * span;
          let lo = drag.origY[0] + dy, hi = drag.origY[1] + dy;
          if (isClampZero() && lo < 0) { lo = 0; hi = span; }
          zoomY[canvasId] = [lo, hi];
          updateZoomButtons();
          hideTooltip();
          dirty = true;
        }
        return;
      }
      if (Math.abs(e.clientX - drag.startClientX) > 6) drag.moved = true;
      if (drag.moved) {
        if (drag.shift && drag.origZoom) {
          const span = drag.origZoom[1] - drag.origZoom[0];
          const dx = ((px - drag.startPx) / Math.max(1, geom.plot.right - geom.plot.left)) * span;
          zoom[zoomKey] = [drag.origZoom[0] - dx, drag.origZoom[1] - dx];
        } else {
          dragBox[zoomKey] = { x0: drag.startPx, x1: px };
        }
        hideTooltip();
        dirty = true;
        return;
      }
    }
    if (inYGutter) {
      yAxisHover[canvasId] = true;
      el.classList.add('canvas-y-resize');
      hoverX[zoomKey] = null;
      if (isSpectrum) cursorBin = null;
      showTooltip(e.clientX, e.clientY, '<div class="tt-title">纵轴范围调整</div><div class="tt-row"><span>滚轮</span><b>缩放纵轴</b></div><div class="tt-row"><span>拖拽 / 双击</span><b>平移 / 重置</b></div>');
      dirty = true;
      return;
    }
    if (yAxisHover[canvasId]) {
      yAxisHover[canvasId] = false;
      el.classList.remove('canvas-y-resize');
    }
    const pts = renderedSeries[seriesKey]?.[0]?.points || [];
    let snapX = dataX, bin = null;
    if (pts.length) {
      const nearest = pts.reduce((best, p) => Math.abs(p.x - dataX) < Math.abs(best.x - dataX) ? p : best);
      snapX = nearest.x;
      bin = nearest.bin ?? null;
    }
    hoverX[zoomKey] = snapX;
    if (isSpectrum && bin !== null) cursorBin = bin;
    if (onHover) showTooltip(e.clientX, e.clientY, onHover(snapX, bin));
    dirty = true;
  };

  el.onpointerup = e => {
    if (!drag) return;
    const d = drag; drag = null; dragBox[zoomKey] = null;
    const geom = plotGeoms[geomKey];
    if (d.mode === 'y-pan') { dirty = true; return; }
    if (d.moved && !d.shift && geom) {
      const { px: endPx } = toPlot(e.clientX, e.clientY, geom);
      const wPlot = Math.max(1, geom.plot.right - geom.plot.left);
      const r0 = Math.max(0, Math.min(1, (Math.min(d.startPx, endPx) - geom.plot.left) / wPlot));
      const r1 = Math.max(0, Math.min(1, (Math.max(d.startPx, endPx) - geom.plot.left) / wPlot));
      if (r1 - r0 > 0.01) {
        zoom[zoomKey] = [geom.xmin + r0 * (geom.xmax - geom.xmin), geom.xmin + r1 * (geom.xmax - geom.xmin)];
        updateZoomButtons();
      }
      dirty = true;
      return;
    }
    if (!d.moved && isSpectrum && !paused && cursorBin !== null && isOwned(cursorBin)) {
      setFocusBin(cursorBin, true);
    }
    dirty = true;
  };

  el.onpointerleave = () => {
    yAxisHover[canvasId] = false;
    el.classList.remove('canvas-y-resize');
    if (!drag) {
      hoverX[zoomKey] = null;
      if (isSpectrum) cursorBin = null;
      hideTooltip();
      dirty = true;
    }
  };

  el.ondblclick = e => {
    const geom = plotGeoms[geomKey];
    if (geom && toPlot(e.clientX, e.clientY, geom).inYGutter) {
      zoomY[canvasId] = null;
    } else {
      zoom[zoomKey] = null;
      if (zoomKey === 'spectrum') { zoomY.amplitude = null; zoomY.spectrumPhase = null; }
      else zoomY[canvasId] = null;
    }
    updateZoomButtons();
    dirty = true;
  };

  el.addEventListener('wheel', e => {
    const geom = plotGeoms[geomKey];
    if (!geom) return;
    const { py, dataX, inPlot, inYGutter } = toPlot(e.clientX, e.clientY, geom);
    if (inYGutter) {
      e.preventDefault();
      const span = Math.max(1e-9, geom.max - geom.min);
      if (e.shiftKey) {
        const delta = (e.deltaY > 0 ? -0.15 : 0.15) * span;
        let lo = geom.min + delta, hi = geom.max + delta;
        if (isClampZero() && lo < 0) { lo = 0; hi = span; }
        zoomY[canvasId] = [lo, hi];
      } else {
        const rY = Math.max(0, Math.min(1, (geom.plot.bottom - py) / Math.max(1, geom.plot.bottom - geom.plot.top)));
        const anchor = geom.min + rY * span;
        const factor = e.deltaY > 0 ? 1.25 : 0.8;
        let lo = anchor - (anchor - geom.min) * factor;
        let hi = anchor + (geom.max - anchor) * factor;
        if (isClampZero() && lo < 0) lo = 0;
        if (hi <= lo + 1e-9) hi = lo + 1e-6;
        zoomY[canvasId] = [lo, hi];
      }
      updateZoomButtons();
      dirty = true;
      return;
    }
    if (!inPlot) return;
    e.preventDefault();
    const pts = renderedSeries[seriesKey]?.[0]?.points || [];
    const xs = pts.map(p => p.x).filter(finite);
    if (!xs.length) return;
    const fullMin = Math.min(...xs), fullMax = Math.max(...xs);
    const fullSpan = Math.max(1e-6, fullMax - fullMin);
    const factor = e.deltaY > 0 ? 1.25 : 0.78;
    const lo = Math.max(fullMin, dataX - (dataX - geom.xmin) * factor);
    const hi = Math.min(fullMax, dataX + (geom.xmax - dataX) * factor);
    zoom[zoomKey] = hi - lo >= fullSpan * 0.98 ? null : (hi > lo ? [lo, hi] : zoom[zoomKey]);
    updateZoomButtons();
    dirty = true;
  }, { passive: false });
}

function spectrumTooltip(bin) {
  if (bin == null || !run) return '';
  const e = latestLookup.get(bin);
  const fMhz = (freqHz(bin) / 1e6).toFixed(5) + ' MHz';
  const owner = ownerOf(bin) || '未分配';
  if (!e) return `<div class="tt-title">#${bin} · ${fMhz} · ${nodeName(owner)}</div><div class="tt-row"><span>状态</span><b>缺测 / 缺失节点</b></div>`;
  return `<div class="tt-title">#${bin} · ${fMhz} · ${nodeName(owner)}</div>
    <div class="tt-row"><span>幅度</span><b>${formatCompact(scienceValue(e), 4)} ${amplitudeUnitLabel()}</b></div>
    <div class="tt-row"><span>相位</span><b>${phaseText(e.phase)}</b></div>
    <div class="tt-row"><span>样本 / 标记</span><b>${e.count ?? '—'} / ${e.flags ?? '—'}</b></div>`;
}
function fastTooltip(bin) {
  if (bin == null || !run) return '';
  const e = latestLookup.get(bin);
  const fMhz = (freqHz(bin) / 1e6).toFixed(5) + ' MHz';
  const owner = ownerOf(bin) || '未分配';
  if (!e) return `<div class="tt-title">#${bin} · ${fMhz} · ${nodeName(owner)}</div><div class="tt-row"><span>状态</span><b>缺测 / 缺失节点</b></div>`;
  return `<div class="tt-title">#${bin} · ${fMhz} · ${nodeName(owner)}</div>
    <div class="tt-row"><span>功率</span><b>${formatCompact(powerValue(e.db), 4)} ${powerUnitLabel()}</b></div>`;
}

attachLineInteraction('amplitude', { zoomKey: 'spectrum', geomKey: 'amplitude', seriesKey: 'amp', isSpectrum: true, onHover: (_, b) => spectrumTooltip(b) });
attachLineInteraction('spectrumPhase', { zoomKey: 'spectrum', geomKey: 'spectrumPhase', seriesKey: 'ph', isSpectrum: true, onHover: (_, b) => spectrumTooltip(b) });
attachLineInteraction('trend', { zoomKey: 'trend', geomKey: 'trend', seriesKey: 'trend', onHover: x => `<div class="tt-title">Δt ${x.toFixed(2)} ${$('timeUnit').value}</div>` });
attachLineInteraction('fastSpectrum', { zoomKey: 'fastSpectrum', geomKey: 'fastSpectrum', seriesKey: 'fast', isSpectrum: true, onHover: (_, b) => fastTooltip(b) });

// Waterfall hover & click
function bindWaterfall(canvasId, kind) {
  const el = $(canvasId);
  el.onpointermove = e => {
    if (!bins.length) return;
    const rect = el.getBoundingClientRect();
    waterfallHover[kind] = {
      x: Math.max(0, Math.min(0.9999, (e.clientX - rect.left) / Math.max(1, rect.width))),
      y: Math.max(0, Math.min(0.9999, (e.clientY - rect.top) / Math.max(1, rect.height))),
      clientX: e.clientX,
      clientY: e.clientY,
    };
    showWaterfallTooltip(kind);
    dirty = true;
  };
  el.onpointerleave = () => {
    waterfallHover[kind] = null;
    hideTooltip();
    dirty = true;
  };
  el.onclick = e => {
    const active = kind === 'fast' ? fastBins : bins;
    if (!active.length || paused) return;
    const rect = el.getBoundingClientRect();
    const nx = Math.max(0, Math.min(0.9999, (e.clientX - rect.left) / Math.max(1, rect.width)));
    setFocusBin(active[Math.floor(nx * active.length)], true);
  };
}
bindWaterfall('amplitudeWaterfall', 'science');
bindWaterfall('phaseWaterfall', 'science');
bindWaterfall('fastWaterfall', 'fast');

// Matrix hover & click
function matrixPos(event) {
  const rect = $('matrix').getBoundingClientRect(), n = run.inputs.length;
  return [
    Math.min(n - 1, Math.max(0, Math.floor((event.clientY - rect.top) / rect.height * n))),
    Math.min(n - 1, Math.max(0, Math.floor((event.clientX - rect.left) / rect.width * n))),
  ];
}
$('matrix').onpointermove = event => {
  if (!run || !latestMatrix) return;
  const [r, t] = matrixPos(event), n = run.inputs.length;
  const hover = $('matrixHover');
  hover.hidden = false;
  hover.style.cssText = `left:${100 * t / n}%;top:${100 * r / n}%;width:${100 / n}%;height:${100 / n}%`;
  const cell = latestMatrix.find(p => p.i === Math.min(r, t) && p.j === Math.max(r, t));
  const ph = phaseText(oriented(cell, r, t));
  const coh = coherenceText(cell?.coherence);
  const diag = r === t ? ' · 自相关(忽略)' : '';
  put('matrixLegend', `基线 ${pairLabel(r, t)}${diag} · ${ph}`);
  showTooltip(event.clientX, event.clientY, `<div class="tt-title">基线 ${pairLabel(r, t)}${diag}</div>
    <div class="tt-row"><span>输入</span><b>${run.inputs[r]?.antenna ?? r} × ${run.inputs[t]?.antenna ?? t}</b></div>
    <div class="tt-row"><span>相对相位</span><b>${ph}</b></div>
    <div class="tt-row"><span>相干幅度</span><b>${coh}</b></div>
    <div class="tt-row"><span>有效谱数</span><b>${cell?.count ?? '—'}</b></div>`);
};
$('matrix').onpointerleave = () => {
  $('matrixHover').hidden = true;
  hideTooltip();
  put('matrixLegend', '点击选择基线 · 相位为列减行');
};
$('matrix').onclick = event => {
  if (!run || paused) return;
  const [r, t] = matrixPos(event);
  if (r === t) return;
  refIdx = r;
  tgtIdx = t;
  $('refInput').value = String(r);
  $('tgtInput').value = String(t);
  openStream(true);
};

// Tab & Chart switching
function switchTab(nextTab) {
  if (tab === nextTab) return;
  tab = nextTab;
  hideTooltip();
  for (const el of document.querySelectorAll('.workspace')) {
    el.hidden = (el.dataset.workspace || el.id) !== tab;
  }
  for (const btn of document.querySelectorAll('[data-tab]')) {
    btn.classList.toggle('active', btn.dataset.tab === tab);
    btn.setAttribute('aria-pressed', String(btn.dataset.tab === tab));
  }
  const sel = $('selection');
  sel.hidden = tab === 'overview';
  $('sourceField').hidden = tab !== 'science';
  $('tgtField').hidden = tab === 'fast';
  put('refLabel', tab === 'fast' ? '输入' : '参考');
  $('selectionControls').classList.toggle('fast', tab === 'fast');
  $('scienceSourceStatus').hidden = tab === 'overview';
  $('windowSummary').hidden = tab === 'overview';
  $('activeCadence').hidden = tab === 'overview';

  if (tab === 'overview') {
    closeStream();
    setConnection('集群健康轮询', 'ok');
    renderOverview();
    clusterPerf.sync(true, paused);
  } else {
    clusterPerf.sync(false, paused);
    openStream(false);
  }
  renderScopeAndBlocks();
  dirty = true;
}
for (const btn of document.querySelectorAll('[data-tab]')) {
  btn.onclick = () => switchTab(btn.dataset.tab);
}

for (const btn of document.querySelectorAll('[data-chart]')) {
  btn.onclick = () => {
    const chart = btn.dataset.chart;
    if (chart === choices[tab]) return;
    choices[tab] = chart;
    hideTooltip();
    for (const sib of btn.parentElement.querySelectorAll('button')) {
      sib.classList.toggle('active', sib === btn);
      sib.setAttribute('aria-pressed', String(sib === btn));
    }
    if (tab === 'science') {
      $('spectrumView').hidden = chart !== 'spectrum';
      $('trendView').hidden = chart !== 'trend';
      $('waterfallView').hidden = chart !== 'waterfall';
      $('exportCsv').hidden = chart === 'waterfall';
    } else if (tab === 'fast') {
      $('fastSpectrum').hidden = chart !== 'fastSpectrum';
      $('fastWaterfallWrap').hidden = chart !== 'fastWaterfall';
      $('fastFallBar').hidden = chart !== 'fastWaterfall';
      $('fastPeakHold').hidden = chart !== 'fastSpectrum';
      $('exportFastCsv').hidden = chart === 'fastWaterfall';
    }
    updateZoomButtons();
    dirty = true;
  };
}

// Controls binding
$('run').onchange = () => {
  selectedRunId = $('run').value;
  const u = new URL(location.href);
  if (selectedRunId) u.searchParams.set('run', selectedRunId);
  else u.searchParams.delete('run');
  history.replaceState(null, '', u);
  void discover();
};
$('scienceSource').onchange = () => { if (run) openStream(true); };
$('refInput').onchange = () => { refIdx = Number($('refInput').value); if (run) openStream(true); };
$('tgtInput').onchange = () => { tgtIdx = Number($('tgtInput').value); if (run) openStream(true); };
$('swapPair').onclick = () => {
  if (!run || paused) return;
  [refIdx, tgtIdx] = [tgtIdx, refIdx];
  $('refInput').value = String(refIdx);
  $('tgtInput').value = String(tgtIdx);
  openStream(true);
};
$('focusInput').onchange = () => { if (run) setFocusBin(Number($('focusInput').value)); };
$('binPrev').onclick = e => { if (run && !paused) stepFocus(e.shiftKey ? -16 : -1); };
$('binNext').onclick = e => { if (run && !paused) stepFocus(e.shiftKey ? 16 : 1); };
function stepFocus(delta) {
  const idx = bins.indexOf(focusBin);
  if (idx < 0) return;
  const target = Math.max(0, Math.min(bins.length - 1, idx + delta));
  if (isOwned(bins[target])) setFocusBin(bins[target]);
}
function jumpToPeak() {
  if (!run || paused) return;
  const series = isFastTab() ? renderedSeries.fast?.[0]?.points : renderedSeries.amp?.[0]?.points;
  const peak = findPeak(series || []);
  if (!peak) { setNotice('当前谱暂无可跳转的有效峰值', true); return; }
  setFocusBin(peak.bin, true);
}
$('jumpPeak').onclick = jumpToPeak;

$('pause').onclick = () => {
  paused = !paused;
  $('pause').textContent = paused ? '恢复视图' : '暂停视图';
  $('pause').setAttribute('aria-pressed', String(paused));
  for (const el of document.querySelectorAll('#selection input, #selection select, #selection button')) {
    el.disabled = paused;
  }
  if (paused) {
    closeStream();
    setConnection('已冻结视图', 'warn');
  } else {
    openStream(false);
  }
  clusterPerf.sync(tab === 'overview', paused);
  renderScopeAndBlocks();
  dirty = true;
};

for (const id of Object.keys(prefDefs)) {
  const el = $(id);
  if (!el) continue;
  el.onchange = () => {
    savePref(id, el.value);
    if (id === 'frequencyUnit') {
      $('frequencyUnitF').value = el.value;
      clearZoomState();
      peakHoldMap.science.clear();
      peakHoldMap.fast.clear();
      rebuildBins(true);
    } else if (id === 'amplitudeUnit') {
      amplitudeRange = null;
      zoomY.amplitude = null;
      peakHoldMap.science.clear();
    } else if (id === 'phaseUnit') {
      zoomY.spectrumPhase = null;
      zoomY.trend = null;
    } else if (id === 'powerUnit') {
      zoomY.fastSpectrum = null;
      peakHoldMap.fast.clear();
    } else if (id === 'timeUnit') {
      zoom.trend = null;
    } else if (id === 'fallColormap') {
      falls.amp.setColormap(el.value);
      syncColorbar('fallColorbar', el.value);
    } else if (id === 'fastFallColormap') {
      falls.fast.setColormap(el.value);
      syncColorbar('fastFallColorbar', el.value);
    } else if (id === 'fallDepth') {
      falls.amp.limit = falls.phase.limit = Number(el.value);
      falls.amp.changed = falls.phase.changed = true;
    } else if (id === 'fastFallDepth') {
      falls.fast.limit = Number(el.value);
      falls.fast.changed = true;
    }
    updateZoomButtons();
    dirty = true;
  };
}
$('frequencyUnitF').onchange = () => {
  $('frequencyUnit').value = $('frequencyUnitF').value;
  $('frequencyUnit').onchange();
};
$('unwrap').onchange = () => { zoom.trend = null; zoomY.trend = null; updateZoomButtons(); dirty = true; };
$('scale').onclick = () => {
  lockAmplitude = !lockAmplitude;
  amplitudeRange = null;
  $('scale').textContent = lockAmplitude ? '解锁量程' : '锁定量程';
  $('scale').setAttribute('aria-pressed', String(lockAmplitude));
  dirty = true;
};
$('peakHold').onclick = () => {
  peakHoldEnabled.science = !peakHoldEnabled.science;
  if (!peakHoldEnabled.science) peakHoldMap.science.clear();
  $('peakHold').setAttribute('aria-pressed', String(peakHoldEnabled.science));
  dirty = true;
};
$('fastPeakHold').onclick = () => {
  peakHoldEnabled.fast = !peakHoldEnabled.fast;
  if (!peakHoldEnabled.fast) peakHoldMap.fast.clear();
  $('fastPeakHold').setAttribute('aria-pressed', String(peakHoldEnabled.fast));
  dirty = true;
};
$('fallDb').onclick = () => {
  fallDb = !fallDb;
  savePref('fallDb', fallDb ? '1' : '0');
  $('fallDb').setAttribute('aria-pressed', String(fallDb));
  $('fallDb').textContent = fallDb ? 'dB 标度' : '线性标度';
  falls.amp.clear();
  dirty = true;
};
$('fallMode').onchange = () => {
  const phaseMode = $('fallMode').value === 'phase';
  $('phaseWaterfall').hidden = !phaseMode;
  $('amplitudeWaterfall').hidden = phaseMode;
  $('fallLock').hidden = phaseMode;
  $('fallDb').hidden = phaseMode;
  $('fallColormap').hidden = phaseMode;
  falls.amp.changed = falls.phase.changed = true;
  dirty = true;
};
$('fallLock').onclick = () => { falls.amp.setRangeOverride(falls.amp.rangeOverride ? null : falls.amp.effectiveLevels()); dirty = true; };
$('fastFallLock').onclick = () => { falls.fast.setRangeOverride(falls.fast.rangeOverride ? null : falls.fast.effectiveLevels()); dirty = true; };
$('resetZoom').onclick = () => { zoom.spectrum = null; zoomY.amplitude = null; zoomY.spectrumPhase = null; updateZoomButtons(); dirty = true; };
$('resetTrendZoom').onclick = () => { zoom.trend = null; zoomY.trend = null; updateZoomButtons(); dirty = true; };
$('resetFastZoom').onclick = () => { zoom.fastSpectrum = null; zoomY.fastSpectrum = null; updateZoomButtons(); dirty = true; };
$('inputFilter').oninput = renderInputsTable;

// Expand buttons
function setExpanded(area, on) {
  const button = area?.querySelector('.expand');
  if (!button) return;
  area.classList.toggle('expanded', on);
  button.setAttribute('aria-pressed', String(on));
  button.setAttribute('aria-label', on ? '还原布局' : '展开图表');
  dirty = true;
}
for (const btn of document.querySelectorAll('.expand')) {
  btn.onclick = () => {
    const area = btn.closest('.workspace');
    setExpanded(area, !area.classList.contains('expanded'));
  };
}

// Export PNG & CSV
function downloadBlob(blob, name) {
  const a = document.createElement('a');
  a.href = URL.createObjectURL(blob);
  a.download = name;
  a.click();
  setTimeout(() => URL.revokeObjectURL(a.href), 1500);
}
function exportCanvasPng(canvas, filename) {
  if (!canvas) return;
  canvas.toBlob(b => { if (b) downloadBlob(b, filename); });
}
$('exportPng').onclick = () => {
  const c = choices.science;
  if (c === 'spectrum') exportCanvasPng($('amplitude'), `xengine-cluster-${run?.id || 'run'}-spectrum.png`);
  else if (c === 'trend') exportCanvasPng($('trend'), `xengine-cluster-${run?.id || 'run'}-trend.png`);
  else exportCanvasPng($('fallMode').value === 'phase' ? $('phaseWaterfall') : $('amplitudeWaterfall'), `xengine-cluster-${run?.id || 'run'}-waterfall.png`);
};
$('exportFastPng').onclick = () => {
  exportCanvasPng(choices.fast === 'fastSpectrum' ? $('fastSpectrum') : $('fastWaterfall'), `xengine-cluster-${run?.id || 'run'}-fast.png`);
};
$('exportCsv').onclick = () => {
  if (!run || !latestFrame) return;
  const lines = ['bin,freq_mhz,node,re,im,amp,db,phase_deg,count,flags'];
  for (const b of bins) {
    const e = latestLookup.get(b);
    const fMhz = (freqHz(b) / 1e6).toFixed(6);
    lines.push(e ? [b, fMhz, e.nodeId, e.re, e.im, e.amp, e.db, e.phase, e.count ?? '', e.flags ?? ''].join(',') : [b, fMhz, ownerOf(b) || '', '', '', '', '', '', '', ''].join(','));
  }
  downloadBlob(new Blob([lines.join('\n')], { type: 'text/csv;charset=utf-8' }), `xengine-cluster-${run.id}-${refIdx}-${tgtIdx}.csv`);
};
$('exportFastCsv').onclick = () => {
  if (!run || !latestFrame) return;
  const lines = ['bin,freq_mhz,node,power_db'];
  for (const b of bins) {
    const e = latestLookup.get(b);
    lines.push([b, (freqHz(b) / 1e6).toFixed(6), e?.nodeId || ownerOf(b) || '', e?.db ?? ''].join(','));
  }
  downloadBlob(new Blob([lines.join('\n')], { type: 'text/csv;charset=utf-8' }), `xengine-cluster-${run.id}-fast-${refIdx}.csv`);
};

// Locate dialog (G)
function resolveLocateBin() {
  if (!run) return null;
  const raw = Number($('locateValue').value);
  if (!Number.isFinite(raw)) return null;
  if ($('locateUnit').value === 'bin') {
    const b = Math.max(0, Math.min(4095, Math.round(raw)));
    return isOwned(b) ? b : null;
  }
  let best = null, bestDist = Infinity;
  for (let b = 0; b < 4096; b++) {
    if (!isOwned(b)) continue;
    const d = Math.abs(freqHz(b) / 1e6 - raw);
    if (d < bestDist) { bestDist = d; best = b; }
  }
  return best;
}
function updateLocateMatch() {
  const b = resolveLocateBin();
  put('locateMatch', b == null ? '未找到已分配频点' : `匹配原始 bin #${b} · ${(freqHz(b) / 1e6).toFixed(5)} MHz · ${ownerOf(b)}`);
}
function openLocate() {
  if (!run || paused) return;
  $('locateValue').value = $('locateUnit').value === 'bin' ? String(focusBin) : (freqHz(focusBin) / 1e6).toFixed(4);
  updateLocateMatch();
  $('locateDialog').showModal();
  $('locateValue').select();
}
$('locate').onclick = openLocate;
$('locateCancel').onclick = () => $('locateDialog').close();
$('locateValue').oninput = updateLocateMatch;
$('locateUnit').onchange = updateLocateMatch;
$('locateForm').onsubmit = e => {
  e.preventDefault();
  const b = resolveLocateBin();
  if (b != null) {
    setFocusBin(b, true);
    $('locateDialog').close();
  }
};

// Help dialog (?)
$('helpBtn').onclick = () => $('helpDialog').showModal();
$('closeHelp').onclick = () => $('helpDialog').close();

// Keyboard shortcuts
document.addEventListener('keydown', e => {
  if (e.target.matches('input, select, textarea') || $('locateDialog').open || $('helpDialog').open) {
    if (e.key === 'Escape') {
      $('locateDialog').close();
      $('helpDialog').close();
    }
    return;
  }
  if (e.key === '?') { e.preventDefault(); $('helpDialog').showModal(); }
  else if (e.key === '1') switchTab('science');
  else if (e.key === '2') switchTab('fast');
  else if (e.key === '3') switchTab('overview');
  else if (e.key === ' ') { e.preventDefault(); $('pause').click(); }
  else if (e.key === 'g' || e.key === 'G') { e.preventDefault(); openLocate(); }
  else if (e.key === 'p' || e.key === 'P') jumpToPeak();
  else if (e.key === 'r' || e.key === 'R') { clearZoomState(); dirty = true; }
  else if (e.key === 'f' || e.key === 'F') {
    const area = document.querySelector('.workspace:not([hidden])');
    if (area?.querySelector('.expand')) setExpanded(area, !area.classList.contains('expanded'));
  } else if (e.key === 'Escape') {
    document.querySelectorAll('.workspace.expanded').forEach(a => setExpanded(a, false));
  } else if (e.key === 'ArrowLeft' && run && !paused) {
    stepFocus(e.shiftKey ? -16 : -1);
  } else if (e.key === 'ArrowRight' && run && !paused) {
    stepFocus(e.shiftKey ? 16 : 1);
  }
});

// Discovery loop
async function discover() {
  clearTimeout(discoverTimer);
  try {
    const res = await fetch('/runs', { cache: 'no-store' });
    if (!res.ok) throw new Error('HTTP ' + res.status);
    const data = await res.json();
    fleet = data.fleet || [];
    stale = Boolean(data.stale);
    hubUrl = data.hub || `http://${location.hostname}/`;
    $('hubLink').href = hubUrl;

    if (!selectedRunId || !data.runs.some(r => r.id === selectedRunId)) {
      selectedRunId = data.runs[0]?.id || '';
    }
    const sel = $('run');
    sel.replaceChildren(...data.runs.map(r => new Option(r.id, r.id)));
    if (!data.runs.length) {
      sel.prepend(new Option('暂无活动观测', ''));
      sel.value = '';
      run = null;
      closeStream();
      clearStreamData();
      setConnection('无活动观测', 'warn');
      setNotice('当前无活动 X 观测，请在 Center-HUB 启动受管接收', true);
      renderStatusStrip();
      renderScopeAndBlocks();
      if (tab === 'overview') renderOverview();
      return;
    }
    sel.value = selectedRunId;
    const next = data.runs.find(r => r.id === selectedRunId);
    if (run && run.id === next.id) {
      run.nodes = next.nodes;
      run.blocks = next.blocks;
      renderStatusStrip();
      renderScopeAndBlocks();
      if (tab === 'overview') renderOverview();
      return;
    }
    run = next;
    scope = '';
    fastNodeBins.clear();
    perfSummaries.clear();
    scopeLayoutKey = '';
    blocksLayoutKey = '';
    overviewNodesKey = '';
    refIdx = 0;
    tgtIdx = Math.min(1, Math.max(0, run.inputs.length - 1));
    for (const id of ['refInput', 'tgtInput']) {
      $(id).replaceChildren(...run.inputs.map((v, i) => new Option(inputName(i), String(i))));
    }
    $('refInput').value = String(refIdx);
    $('tgtInput').value = String(tgtIdx);
    clearZoomState();
    rebuildBins(false);
    renderStatusStrip();
    renderScopeAndBlocks();
    clusterPerf.setRun(run.id, run.nodes);
    if (tab === 'overview') {
      renderOverview();
      clusterPerf.sync(true, paused);
    } else {
      openStream(true);
    }
  } catch {
    setConnection('集群拓扑不可达', 'err');
    setNotice('无法读取 /runs 集群拓扑', true);
  } finally {
    const interval = tab === 'overview' ? 2000 : 5000;
    discoverTimer = setTimeout(discover, interval);
  }
}

// Render loop (rAF-throttled)
function paintLoop() {
  if (dirty && !paused && run) {
    dirty = false;
    if (tab === 'science') renderScience();
    else if (tab === 'fast') renderFast();
  }
  requestAnimationFrame(paintLoop);
}
requestAnimationFrame(paintLoop);

// Resize handler
window.addEventListener('resize', () => { dirty = true; });

// 1 Hz rate meter
setInterval(() => {
  const rate = paused ? '已暂停' : tab === 'overview' ? '健康轮询' : (!lastFrameAt ? '等待读数' : Date.now() - lastFrameAt > 2500 ? '帧已过时' : `${frameCountWindow} Hz`);
  put('stripRate', rate);
  put('activeCadence', rate);
  if (!isFastTab()) put('productHz', paused ? '暂停' : `${frameCountWindow} Hz`);
  else put('fastHz', paused ? '暂停' : `${frameCountWindow} Hz`);
  frameCountWindow = 0;
  if (tab === 'overview' && run && Date.now() - lastOverviewPoll > 1800) {
    lastOverviewPoll = Date.now();
    renderOverview();
  }
}, 1000);

void discover();
