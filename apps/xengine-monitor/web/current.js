import {
  finite, phase, oriented, quality, History, trend, relativeSeconds,
  frequency, dataUTC, receiveCounters, formatCompact, findPeak, phaseStats, binGroupBounds
} from './model.js';
import { line, Heatmap, Waterfall, phasor, drawWaterfallOverlay, sparkline, colors } from './plots.js';

const $ = id => document.getElementById(id);

function put(id, value) {
  const el = $(id);
  if (!el) return;
  const text = String(value);
  if (el.textContent === text) return;
  el.textContent = text;
  if (el.closest('.status-strip')) el.parentElement.title = text;
}

function notice(text, bad = false) {
  put('notice', text);
  $('notice').title = text;
  $('notice').classList.toggle('bad', bad);
}

function connection(text, bad = false) {
  put('connection', text);
  $('connection').classList.toggle('bad', bad);
  const dot = $('statusDot');
  if (dot) {
    dot.classList.toggle('bad', bad);
    dot.classList.toggle('live', !bad && !paused && text === '实时显示');
  }
}

const choices = { science: 'spectrum', fengine: 'fastSpectrum' };
const histories = { science: new History(3000), fast: new History(1800, 16 * 1024 * 1024) };
const falls = {
  amplitudeWaterfall: new Waterfall($('amplitudeWaterfall'), 600),
  phaseWaterfall: new Waterfall($('phaseWaterfall'), 600, 'phase'),
  fastWaterfall: new Waterfall($('fastWaterfall'), 1800)
};
const matrix = new Heatmap($('matrix'));
const displayEncoder = new TextEncoder();
const meters = { at: performance.now(), render: 0, science: 0, fast: 0, bytes: 0 };
const bwHistory = [];

let tab = 'science', paused = false, dirty = true, socket, reconnect, frame, catalog, status, identity = '';
let lastStatus = 0, lastScience = 0, lastFast = 0, revision = 0, workerBusy = false, pending;
let scienceSequence = '', fastSequence = '', localCoalesced = 0, invalidated = false;
let selected = { reference: 0, targets: '8', bin: 3840, spectrum_target: null };
let ownedBins = new Set(), cursorBin = null, amplitudeRange = null, lockAmplitude = false;
let phaseRowKey = '', phaseRows = new Map(), coverageKey = '', boardsKey = '';
let pendingSelection = false, renderedSpectrum = [], renderedFastSpectrum = [];
let cachedInputs = [], inputBoardFilter = 'all', fallDb = true;
let peakHoldEnabled = { science: false, fast: false };
const peakHoldMap = { science: new Map(), fast: new Map() };
const waterfallBins = { science: [], fast: [] };
const waterfallHover = { science: null, fast: null };
const hiddenSeries = { trend: new Set(), fastSpectrum: new Set(), fastTrend: new Set(), autos: new Set() };
const highlightSeries = { trend: null, fastSpectrum: null, fastTrend: null, autos: null };
let autoFilterMode = 'selected';

const zoom = { spectrum: null, trend: null, fastSpectrum: null, fastTrend: null, autos: null };
const zoomY = { amplitude: null, spectrumPhase: null, trend: null, fastSpectrum: null, fastTrend: null, autos: null };
const yAxisHover = { amplitude: false, spectrumPhase: false, trend: false, fastSpectrum: false, fastTrend: false, autos: false };
const dragBox = { spectrum: null, trend: null, fastSpectrum: null, fastTrend: null, autos: null };
const hoverX = { spectrum: null, trend: null, fastSpectrum: null, fastTrend: null, autos: null };
const plotGeoms = {};
const renderedSeries = {};
const refinedPeaks = new Map();
let refineState = null;

const units = {
  frequencyUnit: ['mhz', 'fft', 'raw'],
  phaseUnit: ['deg', 'rad'],
  amplitudeUnit: ['linear', 'db'],
  powerUnit: ['db', 'linear'],
  coherenceUnit: ['ratio', 'percent'],
  timeUnit: ['s', 'ms'],
  profile: ['auto', 'high', 'low'],
  fallColormap: ['inferno', 'viridis', 'teal', 'gray'],
  fastFallColormap: ['inferno', 'viridis', 'teal', 'gray']
};

for (const [id, values] of Object.entries(units)) {
  const el = $(id);
  if (!el) continue;
  try {
    const value = localStorage.getItem('xengine-monitor-' + id);
    if (values.includes(value)) el.value = value;
  } catch {}
  el.onchange = () => {
    try { localStorage.setItem('xengine-monitor-' + id, el.value); } catch {}
    if (id === 'profile') { clearHistory(); updateSubscription(!paused); }
    if (id === 'frequencyUnit') {
      $('frequencyUnitF').value = $('frequencyUnit').value;
      zoom.spectrum = null; zoom.fastSpectrum = null; zoom.autos = null;
      peakHoldMap.science.clear(); peakHoldMap.fast.clear();
    }
    if (id === 'amplitudeUnit') {
      amplitudeRange = null;
      zoomY.amplitude = null;
      peakHoldMap.science.clear();
    }
    if (id === 'phaseUnit') {
      zoomY.spectrumPhase = null;
      zoomY.trend = null;
      zoomY.fastTrend = null;
    }
    if (id === 'powerUnit') {
      zoomY.fastSpectrum = null;
      zoomY.autos = null;
      peakHoldMap.fast.clear();
    }
    if (id === 'timeUnit') { zoom.trend = null; zoom.fastTrend = null; }
    if (id === 'fallColormap') {
      falls.amplitudeWaterfall.setColormap(el.value);
      syncColorbar('fallColorbar', el.value);
    }
    if (id === 'fastFallColormap') {
      falls.fastWaterfall.setColormap(el.value);
      syncColorbar('fastFallColorbar', el.value);
    }
    updateZoomButtons();
    dirty = true;
  };
}

try {
  const savedFallDb = localStorage.getItem('xengine-monitor-fallDb');
  if (savedFallDb === '0') fallDb = false;
} catch {}
$('fallDb').setAttribute('aria-pressed', String(fallDb));
$('fallDb').textContent = fallDb ? 'dB 标度' : '线性标度';

falls.amplitudeWaterfall.setColormap($('fallColormap').value);
falls.fastWaterfall.setColormap($('fastFallColormap').value);
syncColorbar('fallColorbar', $('fallColormap').value);
syncColorbar('fastFallColorbar', $('fastFallColormap').value);

$('frequencyUnitF').value = $('frequencyUnit').value;
$('frequencyUnitF').onchange = () => {
  $('frequencyUnit').value = $('frequencyUnitF').value;
  $('frequencyUnit').onchange();
};

function syncColorbar(elId, cmap) {
  const el = $(elId);
  if (!el) return;
  el.classList.remove('inferno', 'viridis', 'teal', 'gray', 'coverage');
  if (cmap) el.classList.add(cmap);
}

const targetIds = () => selected.targets.split(',').map(Number).filter(n => Number.isInteger(n) && n >= 0);
const phaseValue = value => finite(value) ? value * ($('phaseUnit').value === 'rad' ? Math.PI / 180 : 1) : null;
const phaseUnit = () => $('phaseUnit').value === 'rad' ? 'rad' : '°';
const phaseText = value => finite(value) ? phaseValue(value).toFixed(3) + (phaseUnit() === '°' ? '°' : ' rad') : '—';
const coherenceText = value => finite(value) ? ($('coherenceUnit').value === 'percent' ? (100 * value).toFixed(2) + '%' : value.toFixed(6)) : '—';
const signedBin = bin => bin < 2048 ? bin : bin - 4096;
const freqValue = (bin, input = selected.reference) => {
  if (!catalog) return bin;
  const u = $('frequencyUnit').value;
  return u === 'mhz' ? frequency(bin, catalog, input) / 1e6 : u === 'fft' ? signedBin(bin) : bin;
};
const formatXTick = (v, bin) => {
  const u = $('frequencyUnit').value;
  if (u === 'mhz' && finite(v)) return v.toFixed(2);
  if (bin !== undefined) return String(u === 'fft' ? signedBin(bin) : bin);
  return finite(v) ? Math.round(v).toString() : '—';
};
const freqUnit = () => $('frequencyUnit').value === 'mhz' ? '合同频率 MHz' : $('frequencyUnit').value === 'fft' ? 'FFT bin' : '原始 bin';
const amplitudeValue = value => $('amplitudeUnit').value === 'db' ? (value > 0 ? 10 * Math.log10(value) : null) : value;
const powerValue = value => finite(value) ? ($('powerUnit').value === 'db' ? value : 10 ** (value / 10)) : null;
const amplitudeUnit = () => $('amplitudeUnit').value === 'db' ? 'dB(SPEC²)' : 'SPEC²';
const powerUnit = () => $('powerUnit').value === 'db' ? 'dB(SPEC²)' : 'SPEC²';
const phaseLimit = () => phaseValue(180);
const timeFactor = () => $('timeUnit').value === 'ms' ? 1000 : 1;

function inputLabel(id) {
  const info = catalog?.inputs?.[id];
  return info ? `${id} · ${info.antenna}/${info.polarization} (B${info.board_id}/ADC${info.board_input})` : `输入 ${id}`;
}

function updateFrequency() {
  if (!catalog || selected.bin === null) { put('frequency', '—'); return; }
  const value = freqValue(selected.bin);
  const unit = $('frequencyUnit').value;
  put('frequency', unit === 'mhz' && finite(value) ? value.toFixed(5) + ' MHz · bin ' + selected.bin :
    unit === 'fft' ? 'FFT ' + value + ' · bin ' + selected.bin : '原始 bin ' + selected.bin);
  const sense = catalog.instrument?.[selected.reference]?.analytic_sense;
  $('frequency').title = '合同频率 · ' + (sense === 1 || sense === -1 ? '按输入 I/Q 方向参数' : '标称，I/Q 方向未标定') + ' · 绝对 RF 未独立标定';
}

function clearHistory() {
  Object.values(histories).forEach(h => h.clear());
  Object.values(falls).forEach(f => f.clear());
  peakHoldMap.science.clear();
  peakHoldMap.fast.clear();
  scienceSequence = ''; fastSequence = ''; cursorBin = null;
  amplitudeRange = null;
  dirty = true;
}

function cancelBinRefine() {
  if (!refineState) return;
  clearTimeout(refineState.timer);
  const next = { ...selected };
  if (refineState.restoreFrom !== undefined) next.from = refineState.restoreFrom;
  else delete next.from;
  if (refineState.restoreTo !== undefined) next.to = refineState.restoreTo;
  else delete next.to;
  selected = next;
  refineState = null;
}

function clearData() {
  cancelBinRefine();
  refinedPeaks.clear();
  clearHistory();
  frame = null; lastScience = 0; lastFast = 0; renderedSpectrum = []; renderedFastSpectrum = [];
  waterfallBins.science = []; waterfallBins.fast = [];
  coverageKey = ''; $('coverage').replaceChildren(); put('coverageSummary', '');
  if ($('downsampleBadge')) $('downsampleBadge').hidden = true;
  for (const id of ['phase', 'coherence', 'count', 'integration', 'window', 'flags', 'fastContexts', 'cursor', 'fastCursor', 'readoutPair']) put(id, '—');
  put('fastWindow', '等待共同 sample0 的八谱短窗');
  $('phaseDial')?.classList.add('empty');
  $('phaseDialNeedle')?.setAttribute('transform', 'rotate(0 32 32)');
  if ($('coherenceBar')) $('coherenceBar').style.width = '0%';
  if ($('countBar')) $('countBar').style.width = '0%';
  if ($('trendStats')) $('trendStats').hidden = true;
  for (const cells of phaseRows.values()) for (const cell of cells.slice(1)) cell.textContent = '—';
}

function send() {
  if (socket?.readyState !== WebSocket.OPEN) return;
  const picking = catalog && selected.bin !== null;
  socket.send(JSON.stringify({
    ...(picking ? selected : { reference: 0, targets: '0' }),
    view: tab,
    chart: choices[tab],
    revision,
    profile: $('profile').value,
    flow_control: true,
    paused: paused || document.hidden,
    details: $('models').open
  }));
}

function updateSubscription(wait = false) {
  revision++;
  pending = null;
  pendingSelection = wait;
  if (wait) notice('等待当前选择的产品');
  send();
}

function populateTargets(values, preferred) {
  const select = $('spectrumTarget');
  select.replaceChildren(...values.map(target => new Option(String(target), String(target))));
  select.value = values.includes(preferred) ? String(preferred) : String(values[0]);
}

function renderTargetChips() {
  const wrap = $('targetChips');
  if (!wrap) return;
  if (!catalog || tab === 'overview') {
    wrap.hidden = true;
    return;
  }
  const ids = targetIds();
  wrap.hidden = ids.length === 0;
  wrap.replaceChildren(...ids.map(t => {
    const chip = document.createElement('span');
    chip.className = 'target-chip' + (t === selected.spectrum_target ? ' active' : '');
    const dot = document.createElement('i');
    dot.className = 'chip-dot';
    dot.style.background = colors[t % colors.length];
    chip.appendChild(dot);

    const btn = document.createElement('button');
    btn.type = 'button';
    btn.className = 'chip-btn';
    const info = catalog.inputs?.[t];
    btn.textContent = info ? `${t}·${info.antenna}/${info.polarization}` : String(t);
    btn.title = `切换频谱目标至 ${inputLabel(t)}`;
    btn.onclick = () => {
      if (paused) return;
      $('spectrumTarget').value = String(t);
      choose();
    };
    chip.appendChild(btn);

    if (ids.length > 1) {
      const del = document.createElement('button');
      del.type = 'button';
      del.className = 'chip-del';
      del.textContent = '×';
      del.title = `移出目标 ${t}`;
      del.onclick = e => {
        e.stopPropagation();
        if (paused) return;
        const next = ids.filter(id => id !== t);
        $('targets').value = next.join(',');
        populateTargets(next, selected.spectrum_target === t ? next[0] : selected.spectrum_target);
        choose();
      };
      chip.appendChild(del);
    }
    return chip;
  }));
  renderTargetPicker();
}

function renderTargetPicker() {
  const grid = $('targetPickerGrid');
  if (!grid || !catalog?.inputs?.length) return;
  const activeSet = new Set(targetIds());
  const byBoard = new Map();
  catalog.inputs.forEach((inp, idx) => {
    const b = inp.board_id ?? 0;
    if (!byBoard.has(b)) byBoard.set(b, []);
    byBoard.get(b).push({ inp, idx });
  });
  const nodes = [];
  for (const [boardId, items] of byBoard) {
    const group = document.createElement('div');
    group.className = 'picker-group';
    const head = document.createElement('div');
    head.className = 'picker-group-title';
    head.textContent = `Board ${boardId}`;
    group.appendChild(head);
    const list = document.createElement('div');
    list.className = 'picker-items';
    for (const { inp, idx } of items) {
      const btn = document.createElement('button');
      btn.type = 'button';
      btn.className = 'picker-item' + (activeSet.has(idx) ? ' active' : '');
      const dot = document.createElement('i');
      dot.className = 'dot';
      dot.style.background = colors[idx % colors.length];
      btn.appendChild(dot);
      btn.appendChild(document.createTextNode(`${idx} ${inp.antenna}/${inp.polarization}`));
      btn.onclick = () => {
        if (paused) return;
        const cur = new Set(targetIds());
        if (cur.has(idx)) {
          if (cur.size <= 1) return;
          cur.delete(idx);
        } else {
          cur.add(idx);
        }
        const next = [...cur].sort((a, b) => a - b);
        $('targets').value = next.join(',');
        populateTargets(next, cur.has(selected.spectrum_target) ? selected.spectrum_target : next[0]);
        choose();
      };
      list.appendChild(btn);
    }
    group.appendChild(list);
    nodes.push(group);
  }
  grid.replaceChildren(...nodes);
}

function populateInputs(inputs) {
  cachedInputs = inputs || [];
  const boards = [...new Set(cachedInputs.map(i => i.board_id))];
  const pills = $('boardFilterPills');
  if (pills) {
    if (inputBoardFilter !== 'all' && !boards.includes(Number(inputBoardFilter))) inputBoardFilter = 'all';
    const allBtn = document.createElement('button');
    allBtn.type = 'button';
    allBtn.textContent = '全部';
    allBtn.classList.toggle('active', inputBoardFilter === 'all');
    allBtn.onclick = () => { inputBoardFilter = 'all'; renderInputTable(); };
    const boardBtns = boards.map(b => {
      const btn = document.createElement('button');
      btn.type = 'button';
      btn.textContent = 'B' + b;
      btn.classList.toggle('active', String(b) === String(inputBoardFilter));
      btn.onclick = () => { inputBoardFilter = String(b); renderInputTable(); };
      return btn;
    });
    pills.replaceChildren(allBtn, ...boardBtns);
  }
  renderInputTable();
  put('inputCount', cachedInputs.length + ' 路');
}

function renderInputTable() {
  const q = ($('inputFilter')?.value || '').trim().toLowerCase();
  const filtered = cachedInputs.filter(i => {
    if (inputBoardFilter !== 'all' && String(i.board_id) !== String(inputBoardFilter)) return false;
    if (!q) return true;
    return `${i.id} ${i.antenna} ${i.polarization} b${i.board_id} ${i.board_id} adc${i.board_input} ${i.board_input}`.toLowerCase().includes(q);
  });
  const rows = filtered.map(i => {
    const tr = document.createElement('tr');
    for (const v of [i.id, `${i.antenna} / ${i.polarization}`, i.board_id, i.board_input]) {
      tr.appendChild(document.createElement('td')).textContent = v;
    }
    return tr;
  });
  $('inputs').replaceChildren(...rows);
  document.querySelectorAll('#boardFilterPills button').forEach(btn => {
    const match = inputBoardFilter === 'all' ? btn.textContent === '全部' : btn.textContent === 'B' + inputBoardFilter;
    btn.classList.toggle('active', match);
  });
}

function matrixAxes(n) {
  const stride = Math.max(1, Math.ceil(n / 16));
  for (const [id, axis] of [['matrixColumns', 'gridTemplateColumns'], ['matrixRows', 'gridTemplateRows']]) {
    const el = $(id);
    el.style[axis] = `repeat(${Math.max(n, 1)},minmax(0,1fr))`;
    el.replaceChildren(...Array.from({ length: n }, (_, index) => {
      const label = document.createElement('span');
      if (index % stride === 0) label.textContent = String(index);
      return label;
    }));
  }
}

function configure(c) {
  if (!c?.inputs?.length || !c.raw_bins?.length) return;
  const key = JSON.stringify([c.observation_id, c.receiver_session_id, c.source_session_id, c.context_hash, c.sky_time?.mapping_id, c.raw_sample0_offsets, c.inputs, c.raw_bins]);
  catalog = c;
  if (key === identity) return;
  identity = key; invalidated = false; localCoalesced = 0;
  clearData();
  ownedBins = new Set(c.raw_bins);
  $('reference').replaceChildren(...c.inputs.map((input, index) => new Option(`${index} · ${input.antenna}/${input.polarization} · B${input.board_id}/ADC${input.board_input}`, index)));
  const reference = selected.reference < c.inputs.length ? selected.reference : 0;
  const keep = targetIds().filter(i => i < c.inputs.length);
  const targets = keep.length ? keep : [c.inputs.length > 1 ? (reference + 1) % c.inputs.length : reference];
  const bin = ownedBins.has(selected.bin) ? selected.bin : c.raw_bins[0];
  selected = { reference, targets: targets.join(','), bin, spectrum_target: targets.includes(selected.spectrum_target) ? selected.spectrum_target : targets[0] };
  $('reference').value = reference;
  $('targets').value = selected.targets;
  $('range').value = '';
  $('clearRange').hidden = true;
  zoom.spectrum = null; zoom.fastSpectrum = null; zoom.autos = null;
  updateZoomButtons();
  populateTargets(targets, selected.spectrum_target);
  $('bin').replaceChildren(...c.raw_bins.map(b => new Option(String(b), b)));
  $('bin').value = bin;
  if (c.hub_base_url) {
    try {
      const hub = new URL(c.hub_base_url);
      hub.searchParams.set('tab', 'science');
      hub.searchParams.set('workspace', 'monitor');
      if (c.observation_id) hub.searchParams.set('observation', c.observation_id);
      hub.searchParams.set('receiver', c.receiver_session_id || c.observation_id);
      if (c.environment_id) hub.searchParams.set('environment', c.environment_id);
      $('hubLink').href = hub.href;
    } catch {}
  }
  publishIdentity(c);
  populateInputs(c.inputs);
  matrixAxes(c.inputs.length);
  renderTargetChips();
  updateFrequency();
  put('skyTime', c.sky_time?.mapping_id ? `系统时钟与 PPS · ${c.sky_time.mapping_id}` : 'UTC 映射尚未确认');
  updateSubscription(true);
}

function publishIdentity(value) {
  for (const [id, key] of [['node', 'node_id'], ['observation', 'observation_id'], ['origin', 'data_origin']]) {
    if (value?.[key]) put(id, value[key]);
  }
}

function scienceBudget(science = frame?.science) {
  const start = status?.window_start_sample0, end = status?.window_end_sample0;
  const expected = start && end ? Number(BigInt(end) - BigInt(start)) / 320000 : 0;
  return Math.max(3000, (science?.duration_ms || 0) * 2 + 1000, expected * 2 + 1000);
}

function matching(matrixCell, reference, target) {
  return matrixCell.i === Math.min(reference, target) && matrixCell.j === Math.max(reference, target);
}

function cellFor(target, reference = selected.reference) {
  return frame?.science?.matrix?.find(cell => matching(cell, reference, target));
}

function accept(value) {
  if (paused || document.hidden || tab === 'overview' || !catalog || value.revision !== revision) return;
  const s = value.science, f = value.fast;
  if (s && (s.reference !== selected.reference || s.focus_bin !== selected.bin || (s.targets && s.targets.join(',') !== selected.targets))) return;
  if (f && (f.reference !== selected.reference || f.focus_bin !== selected.bin)) return;
  const scienceFresh = s && (!finite(value.science_age_ms) || value.science_age_ms < scienceBudget(s));
  const fastFresh = f && (!finite(value.fast_age_ms) || value.fast_age_ms < 1700);
  if (!scienceFresh && !fastFresh) return;

  // Handle single-bin refinement probe transparently without flickering the display
  if (refineState && scienceFresh && s.bins?.length && s.bins.length <= 64) {
    const inTarget = s.bins.filter(b => b >= refineState.targetStart && b <= refineState.targetEnd);
    const isUnitStep = s.bins.length <= 1 || s.bins.every((b, idx) => idx === 0 || b === s.bins[idx - 1] + 1);
    if (inTarget.length && isUnitStep) {
      let bestBin = null;
      let bestVal = -Infinity;
      const trace = s.traces?.find(t => t.target === selected.spectrum_target) || s.traces?.[0];
      if (trace) {
        for (let k = 0; k < s.bins.length; k++) {
          const b = s.bins[k];
          if (b < refineState.targetStart || b > refineState.targetEnd) continue;
          const re = trace.real?.[k], im = trace.imag?.[k];
          if (!finite(re) || !finite(im)) continue;
          const amp = Math.hypot(re, im);
          if (amp > bestVal) { bestVal = amp; bestBin = b; }
        }
      } else if (s.auto_db?.[selected.reference]) {
        const auto = s.auto_db[selected.reference];
        for (let k = 0; k < s.bins.length; k++) {
          const b = s.bins[k];
          if (b < refineState.targetStart || b > refineState.targetEnd) continue;
          const db = auto[k];
          if (finite(db) && db > bestVal) { bestVal = db; bestBin = b; }
        }
      }
      const exactBin = bestBin ?? refineState.fallbackBin;
      const peakKey = `${identity}|${selected.reference}|${selected.spectrum_target}|${refineState.targetStart}-${refineState.targetEnd}`;
      refinedPeaks.set(peakKey, exactBin);
      clearTimeout(refineState.timer);
      const next = { ...selected, bin: exactBin };
      if (refineState.restoreFrom !== undefined) next.from = refineState.restoreFrom;
      else delete next.from;
      if (refineState.restoreTo !== undefined) next.to = refineState.restoreTo;
      else delete next.to;
      selected = next;
      refineState = null;
      $('bin').value = String(exactBin);
      updateFrequency();
      updateSubscription(false);
      return;
    }
  }

  invalidated = false;
  pendingSelection = false;
  const now = performance.now();
  if (scienceFresh) lastScience = now - (value.science_age_ms ?? 0);
  if (fastFresh) lastFast = now - (value.fast_age_ms ?? 0);
  frame = { ...value, science: scienceFresh ? s : null, fast: fastFresh ? f : null };
  const key = identity + JSON.stringify(selected);

  if (scienceFresh && s.sequence !== scienceSequence) {
    if (tab === 'science' && scienceSequence && $('profile').value === 'high' && BigInt(s.sequence) > BigInt(scienceSequence) + 1n) {
      localCoalesced += Number(BigInt(s.sequence) - BigInt(scienceSequence) - 1n);
    }
    scienceSequence = s.sequence;
    meters.science++;
    if (tab === 'science') {
      histories.science.push({ ...s, matrix: s.matrix.filter(p => targetIds().some(t => matching(p, selected.reference, t))), bins: undefined, traces: undefined, auto_db: undefined }, key);
      const trace = s.traces?.find(t => t.target === selected.spectrum_target);
      if (trace && choices.science === 'waterfall') {
        waterfallBins.science = s.bins || [];
        falls.amplitudeWaterfall.push(s.sequence, trace.real.map((x, k) => {
          if (!finite(x) || !finite(trace.imag[k])) return null;
          const amp = Math.hypot(x, trace.imag[k]);
          return fallDb ? (amp > 0 ? 10 * Math.log10(amp) : null) : amp;
        }));
        falls.phaseWaterfall.push(s.sequence, trace.real.map((x, k) => phase(x, trace.imag[k])));
      }
    }
  }
  if (fastFresh && f.sequence !== fastSequence) {
    fastSequence = f.sequence;
    meters.fast++;
    histories.fast.push({ start_sample0: f.start_sample0, end_sample0: f.end_sample0, phases: f.phases }, key);
    if (choices.fengine === 'fastWaterfall') {
      waterfallBins.fast = f.bins || [];
      falls.fastWaterfall.push(f.sequence, f.power?.find(p => p.input === selected.reference)?.db || []);
    }
  }
  const profile = value.profile || $('profile').value;
  put('displayMode', profile === 'low' ? ($('profile').value === 'auto' ? '自动 · 低带宽' : '低带宽') : profile === 'high' ? '高刷' : '自动');
  connection('实时显示');
  notice(value.limited ? '带宽受限 · 聚焦读数优先' : profile === 'low' ? '低带宽 · 图表抽样更新' : 'F 输出 SPEC · ' + (tab === 'fengine' ? '短窗抽样' : 'X 科学积分'));
  dirty = true;
}

function compactBoards(boards) {
  const key = JSON.stringify(boards) + (boards?.length ? Math.floor(Date.now() / 1000) : '');
  if (key === boardsKey) return;
  boardsKey = key;
  const items = (boards || []).map(board => {
    const cache = board.cache?.result || board.cache || {};
    const age = cache.watchdog_updated_at_unix_ms ? Math.max(0, Date.now() - Number(cache.watchdog_updated_at_unix_ms)) / 1000 : null;
    const row = document.createElement('div');
    row.className = 'board';
    row.title = '点击查看板卡缓存 JSON 详情';
    row.onclick = () => { $('boardDetails').open = true; readDetails(); };
    const label = row.appendChild(document.createElement('b'));
    label.textContent = 'B' + board.board_id;
    const health = row.appendChild(document.createElement('span'));
    health.textContent = age !== null && age > 3 ? '缓存过期' : board.state === 'cached' ? (cache.watchdog_healthy ? '正常' : '异常') : board.state;
    if (board.state !== 'cached' || !cache.watchdog_healthy || age > 3) health.className = 'bad';
    const temp = cache.ams?.temperature_c;
    row.appendChild(document.createElement('span')).textContent = (temp == null ? '' : temp + ' °C · ') + (age === null ? '—' : age.toFixed(1) + ' s');
    return row;
  });
  if (!items.length) {
    const row = document.createElement('span');
    row.className = 'muted';
    row.textContent = $('profile').value === 'low' ? '低带宽 · 展开查看缓存' : '暂无板卡缓存';
    items.push(row);
  }
  $('boards').replaceChildren(...items);
}

function health(value) {
  const prior = status?.observation_id;
  status = value.backend;
  lastStatus = performance.now();
  publishIdentity(status);
  const state = status?.state || '—';
  const labels = { MATCHED: '模型匹配', WAITING: '待首包', STALE: '数据过期', INVALID: '补偿标志异常', FAULT: '接收故障', IDLE: '未接收' };
  const modelRows = Object.entries(status?.model_status || {}).map(([board, model]) => {
    const row = document.createElement('div');
    const actual = model.actual;
    row.textContent = `板 ${board} · ${labels[model.state] || '未确认'} · X 已批至 ${model.approved?.receiver?.valid_until_sample0 ?? '—'} · F 已加载至 ${model.loaded?.valid_until_sample0 ?? '—'} · 实收段 ${actual?.segment_id ?? '—'} / 修订 ${actual?.revision_id ?? '—'} · flags ${actual?.correction_flags ?? '—'} · ${model.age_ms ?? '—'} ms`;
    return row;
  });
  $('modelStatus').replaceChildren(...(modelRows.length ? modelRows : ['未接收']));
  if (prior && catalog?.observation_id === prior && status?.observation_id && status.observation_id !== prior) {
    catalog = null;
    identity = '';
    clearData();
    updateSubscription(!paused && tab !== 'overview');
    if (tab === 'overview') readDetails();
  }
  put('state', state);
  put('receiveState', state === 'RECEIVING' ? '接收中' : state);
  const recording = status?.recording;
  put('recording', status?.writer_active === false ? '未录制' : recording?.recording_id || (recording?.state === 'idle' ? '未录制' : recording?.state) || '—');
  put('blocks', status?.owned_blocks?.join(', ') || (finite(status?.block_count) ? status.block_count + ' 频块' : '—'));
  const counts = receiveCounters(status);
  put('kernel', counts.kernel ?? '—');
  put('ring', counts.ring ?? '—');
  put('receiveLoss', `收包 ${counts.received ?? '—'} · 内核 ${counts.kernel ?? '—'} · 用户环 ${counts.ring ?? '—'}`);
  put('integrity', `重复 / 迟到 ${counts.duplicates ?? '—'} · 隔离 ${counts.quarantined ?? '—'} · 预声明预滚动 ${counts.preroll ?? '—'}`);
  const display = status?.display;
  put('displayLoss', `产品丢弃 ${display?.dropped_products ?? '—'} · 预览包丢弃 ${display?.dropped_packets ?? '—'}`);
  put('drops', `浏览器合并 ${localCoalesced} · 传输失败 ${value.transport_failures ?? 0}`);
  if (!status?.valid_data || state !== 'RECEIVING') {
    if (!paused && !invalidated) { clearData(); invalidated = true; }
    connection(state, true);
    notice('当前无实时产品', true);
  } else if (tab === 'overview') {
    connection('状态已连接');
    notice('节点状态每秒更新');
  }
  if (tab === 'fengine') compactBoards(value.boards);
}

async function readDetails() {
  try {
    const response = await fetch('/api/monitor/v1/status', { cache: 'no-store' });
    if (!response.ok) return;
    const value = await response.json();
    if ($('boardDetails').open) put('boardDetailsData', JSON.stringify(value.boards, null, 2));
    if (tab !== 'overview') return;
    if (value.backend?.inputs?.length) populateInputs(value.backend.inputs);
    if (value.backend?.owned_blocks?.length) put('blocks', value.backend.owned_blocks.join(', '));
    if ($('nodeDetails').open) put('details', JSON.stringify(value, null, 2));
    if ($('networkDetails').open) put('networkSummary', Object.entries(value.network || {}).map(([name, n]) =>
      `${name} · 收包 ${n.rx_packets ?? '—'} · 字节 ${n.rx_bytes ?? '—'} · 丢弃 ${n.rx_dropped ?? '—'} · 错误 ${n.rx_errors ?? '—'} · 漏收 ${n.rx_missed_errors ?? '—'}`
    ).join('；') || 'OS 网口累计尚不可用');
  } catch { notice('诊断详情暂不可用', true); }
}

const workerCode = 'onmessage=e=>{try{postMessage({value:JSON.parse(new TextDecoder().decode(e.data))})}catch{postMessage({error:true})}}';
const workerURL = URL.createObjectURL(new Blob([workerCode], { type: 'text/javascript' }));
const parser = new Worker(workerURL);
URL.revokeObjectURL(workerURL);

function ready() {
  if (socket?.readyState === WebSocket.OPEN && !paused && !document.hidden) socket.send('{"type":"ready"}');
}
function parse(bytes) {
  workerBusy = true;
  parser.postMessage(bytes, [bytes]);
}
parser.onmessage = e => {
  workerBusy = false;
  if (e.data.error) notice('显示解码失败', true);
  else accept(e.data.value);
  if (pending) {
    const next = pending;
    pending = null;
    parse(next);
  } else ready();
};
parser.onerror = () => {
  workerBusy = false;
  pending = null;
  notice('显示解码器不可用', true);
};

function connect() {
  clearTimeout(reconnect);
  const current = socket = new WebSocket(`${location.protocol === 'https:' ? 'wss:' : 'ws:'}//${location.host}/api/monitor/v1/stream`);
  current.binaryType = 'arraybuffer';
  current.onopen = () => { connection('显示已连接'); send(); };
  current.onmessage = e => {
    if (current !== socket) return;
    if (typeof e.data === 'string') {
      meters.bytes += displayEncoder.encode(e.data).byteLength;
      let value;
      try { value = JSON.parse(e.data); } catch { return; }
      if (value.type === 'status') health(value);
      else if (value.type === 'catalog') configure(value.catalog);
      else if (value.type === 'unavailable') notice(value.message, true);
      return;
    }
    meters.bytes += e.data.byteLength;
    if (paused || document.hidden) return;
    if (workerBusy) {
      if (pending) localCoalesced++;
      pending = e.data;
    } else parse(e.data);
  };
  current.onclose = () => {
    if (current !== socket) return;
    pending = null;
    revision++;
    connection('显示断开', true);
    notice('正在重连 · 保留最后一帧', true);
    reconnect = setTimeout(connect, 1500);
  };
  current.onerror = () => current.close();
}

function readout(science) {
  updateFrequency();
  const cell = cellFor(selected.spectrum_target);
  const deg = oriented(cell, selected.reference, selected.spectrum_target);
  put('phase', phaseText(deg));
  put('coherence', coherenceText(cell?.coherence));
  put('count', cell ? `${cell.count} / ${science.expected_spectra ?? '—'}` : '—');
  put('flags', cell?.flags ?? '—');
  put('window', `[${science.start_sample0}, ${science.end_sample0})${dataUTC(science.end_sample0, catalog) ? ' · UTC ' + dataUTC(science.end_sample0, catalog) : ''}`);
  put('integration', `${science.duration_ms?.toFixed(6) ?? '—'} ms · ${science.integration_spectra ?? science.expected_spectra ?? '—'} 谱`);
  put('legend', `目标 ${selected.spectrum_target} − 参考 ${selected.reference}`);
  put('readoutPair', `${selected.spectrum_target} − ${selected.reference}`);

  const dial = $('phaseDial');
  const needle = $('phaseDialNeedle');
  if (dial && needle) {
    if (finite(deg)) {
      dial.classList.remove('empty');
      needle.setAttribute('transform', `rotate(${-deg} 32 32)`);
    } else {
      dial.classList.add('empty');
      needle.setAttribute('transform', 'rotate(0 32 32)');
    }
  }
  const cohBar = $('coherenceBar');
  if (cohBar) {
    const pct = finite(cell?.coherence) ? Math.max(0, Math.min(100, cell.coherence * 100)) : 0;
    cohBar.style.width = pct.toFixed(1) + '%';
    cohBar.classList.toggle('warn', finite(cell?.coherence) && cell.coherence < 0.5);
  }
  const cntBar = $('countBar');
  if (cntBar) {
    const ratio = cell ? quality(cell, science.expected_spectra) * 100 : 0;
    cntBar.style.width = ratio.toFixed(1) + '%';
    cntBar.classList.toggle('warn', cell && ratio < 99.9);
  }
}

function matrixPaint(science) {
  const mode = $('matrixMode').value, n = catalog.inputs.length;
  put('matrixTitle', frame.profile === 'low' ? '基线矩阵 · 聚焦' : '基线矩阵');
  const cells = Array.from({ length: n }, () => Array(n).fill(null));
  for (const p of science.matrix) {
    for (const [reference, target] of [[p.i, p.j], [p.j, p.i]]) {
      cells[reference][target] = mode === 'phase' ? oriented(p, reference, target) : mode === 'coherence' ? p.coherence : quality(p, science.expected_spectra);
    }
  }
  matrix.draw(cells, mode === 'phase' ? 'phase' : 'coverage', [0, 1]);
  $('matrixColor').classList.toggle('coverage', mode !== 'phase');
  put('matrixScaleMin', mode === 'phase' ? phaseText(-180) : coherenceText(0));
  put('matrixScaleMax', mode === 'phase' ? phaseText(180) : coherenceText(1));
  const outline = $('matrixSelection');
  outline.hidden = false;
  outline.style.cssText = `left:${100 * selected.spectrum_target / n}%;top:${100 * selected.reference / n}%;width:${100 / n}%;height:${100 / n}%`;

  const marksWrap = $('matrixTargets');
  if (marksWrap) {
    const others = targetIds().filter(t => t !== selected.spectrum_target && t < n);
    marksWrap.replaceChildren(...others.map(t => {
      const m = document.createElement('span');
      m.className = 'matrix-target-mark';
      m.style.cssText = `left:${100 * t / n}%;top:${100 * selected.reference / n}%;width:${100 / n}%;height:${100 / n}%`;
      return m;
    }));
  }

  const means = targetIds().map(target => {
    const cell = cellFor(target);
    return cell?.mean ? { ...cell, target, label: `T${target}`, mean: [cell.mean[0], cell.mean[1] * (target > selected.reference ? -1 : 1)] } : null;
  });
  if ($('phasor').offsetParent) phasor($('phasor'), means);
}

function xIsContiguous(before, after) {
  if (Math.abs(before - after) > 2048) return false;
  for (let b = Math.min(before, after) + 1; b < Math.max(before, after); b++) {
    if (!ownedBins.has(b)) return false;
  }
  return true;
}

function series(bins, transform, index, input = selected.reference, label = null) {
  const points = (bins || []).map((bin, i) => ({ bin, x: freqValue(bin, input), y: transform(i) })).sort((a, b) => a.x - b.x);
  for (let i = 1; i < points.length; i++) points[i].break = !xIsContiguous(points[i - 1].bin, points[i].bin);
  return { key: String(index), label: label ?? String(index), color: colors[index % colors.length], points };
}

function updateSeriesLegend(containerId, items, hiddenSet, keyName) {
  const wrap = $(containerId);
  if (!wrap) return;
  if (!items.length) { wrap.replaceChildren(); return; }
  wrap.replaceChildren(...items.map(item => {
    const btn = document.createElement('button');
    btn.type = 'button';
    btn.className = 'legend-pill' + (hiddenSet.has(item.key) ? ' hidden-series' : '');
    const swatch = document.createElement('i');
    swatch.className = 'swatch';
    swatch.style.background = item.color;
    btn.appendChild(swatch);
    btn.appendChild(document.createTextNode(item.label));
    btn.onclick = () => {
      if (hiddenSet.has(item.key)) hiddenSet.delete(item.key);
      else if (items.filter(x => !hiddenSet.has(x.key)).length > 1) hiddenSet.add(item.key);
      dirty = true;
    };
    btn.onpointerenter = () => { highlightSeries[keyName] = item.key; dirty = true; };
    btn.onpointerleave = () => { highlightSeries[keyName] = null; dirty = true; };
    return btn;
  }));
}

function scienceBinGrouping(science) {
  if (!catalog?.raw_bins?.length) return { baseWidth: 1, totalWidth: 1, rawCount: 0 };
  const from = selected.from ?? -Infinity;
  const to = selected.to ?? Infinity;
  let rawCount = 0;
  for (const b of catalog.raw_bins) {
    if (b >= from && b <= to) rawCount++;
  }
  const baseWidth = Math.max(1, Math.ceil(rawCount / 512));
  const totalWidth = baseWidth * (science?.transport_stride || 1);
  return { baseWidth, totalWidth, rawCount };
}

function spectrum(science) {
  const traces = science.traces || [], bins = science.bins || [];
  const { baseWidth, totalWidth, rawCount } = scienceBinGrouping(science);
  const badge = $('downsampleBadge');
  if (badge) {
    if (baseWidth > 1) {
      badge.hidden = false;
      badge.textContent = `${baseWidth}× 合并`;
      badge.title = `当前订阅范围共 ${rawCount} 个原始 bin，后端每 ${baseWidth} 个相邻 bin 合并显示；点击谱线或「峰值」可自动锁定精确单 bin`;
    } else {
      badge.hidden = true;
    }
  }

  const amp = traces.map((trace, tIdx) => {
    const s = series(bins, k => finite(trace.real[k]) && finite(trace.imag[k]) ? amplitudeValue(Math.hypot(trace.real[k], trace.imag[k])) : null, trace.target);
    if (tIdx === 0) {
      const binToIndex = new Map(bins.map((b, idx) => [b, idx]));
      for (const p of s.points) {
        const bounds = binGroupBounds(p.bin, totalWidth, ownedBins);
        p.binStart = bounds.start;
        p.binEnd = bounds.end;
        const k = binToIndex.get(p.bin);
        p.linAmp = k !== undefined && finite(trace.real[k]) && finite(trace.imag[k]) ? Math.hypot(trace.real[k], trace.imag[k]) : null;
      }
    }
    return s;
  });
  const angle = traces.map(trace => series(bins, k => phaseValue(phase(trace.real[k], trace.imag[k])), trace.target));
  renderedSpectrum = amp[0]?.points || [];
  renderedSeries.spectrumAmp = amp;
  renderedSeries.spectrumPhase = angle;

  if (peakHoldEnabled.science) {
    for (const p of renderedSpectrum) {
      if (!finite(p.y)) continue;
      const prev = peakHoldMap.science.get(p.bin);
      if (prev === undefined || p.y > prev) peakHoldMap.science.set(p.bin, p.y);
    }
  }
  const peakHoldPoints = peakHoldEnabled.science
    ? renderedSpectrum.map(p => ({ bin: p.bin, x: p.x, y: peakHoldMap.science.get(p.bin) ?? p.y, break: p.break }))
    : null;

  const rawPeak = findPeak(renderedSpectrum);
  let peakPoint = rawPeak;
  if (rawPeak && totalWidth > 1) {
    const peakBucketPt = renderedSpectrum.find(p => p.bin === rawPeak.bin);
    const bStart = peakBucketPt?.binStart ?? rawPeak.bin;
    const bEnd = peakBucketPt?.binEnd ?? rawPeak.bin;
    const peakKey = `${identity}|${selected.reference}|${selected.spectrum_target}|${bStart}-${bEnd}`;

    // Single-bin confirmation directly from science.matrix when focus_bin is inside the peak bucket
    if (selected.bin >= bStart && selected.bin <= bEnd) {
      const cell = cellFor(selected.spectrum_target);
      const singleAmp = cell?.mean ? Math.hypot(cell.mean[0], cell.mean[1]) : 0;
      if (singleAmp > 0 && finite(peakBucketPt?.linAmp) && singleAmp >= peakBucketPt.linAmp * 0.8) {
        refinedPeaks.set(peakKey, selected.bin);
      }
    }
    const exactBin = refinedPeaks.get(peakKey);
    if (exactBin !== undefined && ownedBins.has(exactBin)) {
      peakPoint = {
        bin: exactBin,
        binStart: bStart,
        binEnd: bEnd,
        x: freqValue(exactBin),
        y: rawPeak.y,
        label: `峰值 ${exactBin}`
      };
    } else {
      peakPoint = {
        bin: rawPeak.bin,
        binStart: bStart,
        binEnd: bEnd,
        x: rawPeak.x,
        y: rawPeak.y,
        label: `峰值 ${bStart}–${bEnd}`
      };
    }
  }

  const focusVal = finite(selected.bin) ? freqValue(selected.bin) : null;
  const hX = finite(hoverX.spectrum) ? hoverX.spectrum : (finite(cursorBin) ? freqValue(cursorBin) : null);
  const axes = { xlabel: freqUnit(), focusX: focusVal, hoverX: hX, viewX: zoom.spectrum, dragBox: dragBox.spectrum };

  const bounds = line($('amplitude'), amp, {
    ...axes,
    ylabel: amplitudeUnit(),
    fillArea: true,
    peakHoldPoints,
    peakPoint,
    viewY: zoomY.amplitude,
    yAxisHover: yAxisHover.amplitude,
    ...(zoomY.amplitude ? {} : amplitudeRange)
  });
  plotGeoms.amplitude = bounds;
  if (lockAmplitude && !amplitudeRange && !zoomY.amplitude && renderedSpectrum.length) {
    amplitudeRange = { min: bounds.min, max: bounds.max };
  }

  const pBounds = line($('spectrumPhase'), angle, {
    ...axes,
    min: -phaseLimit(),
    max: phaseLimit(),
    viewY: zoomY.spectrumPhase,
    yAxisHover: yAxisHover.spectrumPhase,
    phaseAxis: true,
    phaseUnitRad: $('phaseUnit').value === 'rad',
    ylabel: phaseUnit()
  });
  plotGeoms.spectrumPhase = pBounds;

  const inspectBin = cursorBin ?? selected.bin;
  const point = renderedSpectrum.find(p => p.bin === inspectBin || (p.binStart !== undefined && inspectBin >= p.binStart && inspectBin <= p.binEnd));
  const phasePoint = angle[0]?.points.find(p => p.bin === (point?.bin ?? inspectBin));
  const binLabel = point && point.binStart !== undefined && point.binEnd !== point.binStart && !(inspectBin >= point.binStart && inspectBin <= point.binEnd)
    ? `bin ${point.binStart}–${point.binEnd}`
    : `bin ${inspectBin}`;
  put('cursor', point ? `${binLabel} · ${point.y?.toPrecision(4) ?? '—'} ${amplitudeUnit()} · ${phasePoint?.y?.toFixed(3) ?? '—'} ${phaseUnit()}` : '—');
}

function sciencePlot(science) {
  readout(science);
  matrixPaint(science);
  switch (choices.science) {
    case 'spectrum':
      spectrum(science);
      break;
    case 'trend': {
      const factor = timeFactor();
      const unwrapped = $('unwrap').checked;
      const trendSeries = targetIds().map(t => ({
        key: String(t),
        label: `T${t}`,
        color: colors[t % colors.length],
        points: trend(histories.science.rows, selected.reference, t, selected.bin, unwrapped).map(p => ({ ...p, x: p.x * factor, y: phaseValue(p.y) }))
      }));
      renderedSeries.trend = trendSeries;
      updateSeriesLegend('trendLegend', trendSeries, hiddenSeries.trend, 'trend');
      const geom = line($('trend'), trendSeries, {
        ...(unwrapped ? {} : { min: -phaseLimit(), max: phaseLimit(), phaseAxis: true, phaseUnitRad: $('phaseUnit').value === 'rad' }),
        fixedX: [-300 * factor, 0],
        viewX: zoom.trend,
        viewY: zoomY.trend,
        yAxisHover: yAxisHover.trend,
        hoverX: hoverX.trend,
        dragBox: dragBox.trend,
        hiddenSet: hiddenSeries.trend,
        highlightKey: highlightSeries.trend,
        xlabel: '距最新数据 / ' + $('timeUnit').value,
        ylabel: phaseUnit()
      });
      plotGeoms.trend = geom;
      const primary = trendSeries.find(s => s.key === String(selected.spectrum_target)) || trendSeries[0];
      const stats = phaseStats(primary?.points, unwrapped, $('phaseUnit').value === 'rad');
      const statsEl = $('trendStats');
      if (statsEl) {
        if (stats.count > 0) {
          const u = phaseUnit();
          statsEl.hidden = false;
          statsEl.innerHTML = `<span>样本 <b>${stats.count}</b></span><span>均值 <b>${stats.mean.toFixed(2)}${u}</b></span><span>σ <b>${stats.std.toFixed(2)}${u}</b></span><span>极差 <b>${stats.span.toFixed(2)}${u}</b></span>`;
        } else {
          statsEl.hidden = true;
        }
      }
      break;
    }
    case 'waterfall': {
      const isPhase = $('fallMode').value === 'phase';
      const id = isPhase ? 'phaseWaterfall' : 'amplitudeWaterfall';
      const wf = falls[id];
      wf.draw();
      const [lo, hi] = wf.effectiveLevels();
      put('fallScaleMin', isPhase ? phaseText(-180) : (wf.width ? formatCompact(lo, 3) + (fallDb ? ' dB' : '') : '—'));
      put('fallScaleMax', isPhase ? phaseText(180) : (wf.width ? formatCompact(hi, 3) + (fallDb ? ' dB' : '') : '—'));
      syncColorbar('fallColorbar', isPhase ? '' : $('fallColormap').value);
      const bins = waterfallBins.science.length ? waterfallBins.science : (science.bins || []);
      drawWaterfallOverlay($('scienceFallOverlay'), {
        bins,
        formatX: b => formatXTick(freqValue(b), b),
        xUnit: freqUnit(),
        focusIndex: bins.indexOf(selected.bin),
        hoverNorm: waterfallHover.science
      });
      break;
    }
  }
}

function table(fast, science) {
  const key = selected.targets;
  if (key !== phaseRowKey) {
    phaseRowKey = key;
    phaseRows = new Map();
    $('phaseRows').replaceChildren(...targetIds().map(t => {
      const tr = document.createElement('tr');
      tr.title = `点击切换频谱目标至 ${t}`;
      tr.onclick = () => {
        if (paused) return;
        $('spectrumTarget').value = String(t);
        choose();
      };
      const cells = Array.from({ length: 5 }, () => tr.appendChild(document.createElement('td')));
      cells[0].textContent = String(t);
      cells[0].style.color = colors[t % colors.length];
      phaseRows.set(t, cells);
      return tr;
    }));
  }
  for (const [target, cells] of phaseRows) {
    cells[0].parentElement.classList.toggle('active-row', target === selected.spectrum_target);
    const f = fast?.phases?.find(p => p.target === target), s = cellFor(target);
    const values = [phaseText(f?.mean ? phase(...f.mean) : null), coherenceText(f?.coherence), f ? `${f.count} / ${fast.window_spectra}` : '—', s ? `${s.count} / ${science?.expected_spectra ?? '—'}` : '—'];
    values.forEach((v, i) => { if (cells[i + 1].textContent !== v) cells[i + 1].textContent = v; });
  }
}

function fPlot(science, fast) {
  if (fast) {
    put('fastWindow', `bin ${fast.focus_bin} · sample0 [${fast.start_sample0}, ${fast.end_sample0})`);
    const count = fast.phases?.find(p => p.target === selected.spectrum_target)?.count;
    put('fastPhaseInfo', `共同有效谱 ${count ?? '—'} / ${fast.window_spectra ?? '—'} · 目标 − 参考`);
    if ($('models').open) put('fastContexts', fast.contexts ? JSON.stringify(fast.contexts, null, 2) : '等待模型详情 · 低带宽档仅送聚焦数据');
  }
  const chart = choices.fengine;
  const legendBar = $('fLegendBar');
  const autoFilterEl = $('autoFilter');
  if (legendBar) legendBar.hidden = chart === 'fastWaterfall';
  if (autoFilterEl) autoFilterEl.hidden = chart !== 'autos';

  switch (chart) {
    case 'fastSpectrum': {
      const sList = (fast?.power || []).map(p => series(fast.bins, k => powerValue(p.db[k]), p.input, p.input, `输入 ${p.input}`));
      renderedFastSpectrum = sList[0]?.points || [];
      renderedSeries.fastSpectrum = sList;
      updateSeriesLegend('fLegend', sList, hiddenSeries.fastSpectrum, 'fastSpectrum');

      if (peakHoldEnabled.fast) {
        for (const p of renderedFastSpectrum) {
          if (!finite(p.y)) continue;
          const prev = peakHoldMap.fast.get(p.bin);
          if (prev === undefined || p.y > prev) peakHoldMap.fast.set(p.bin, p.y);
        }
      }
      const peakHoldPoints = peakHoldEnabled.fast
        ? renderedFastSpectrum.map(p => ({ bin: p.bin, x: p.x, y: peakHoldMap.fast.get(p.bin) ?? p.y, break: p.break }))
        : null;
      const geom = line($('fastSpectrum'), sList, {
        ylabel: powerUnit(),
        xlabel: freqUnit(),
        viewX: zoom.fastSpectrum,
        viewY: zoomY.fastSpectrum,
        yAxisHover: yAxisHover.fastSpectrum,
        focusX: finite(selected.bin) ? freqValue(selected.bin) : null,
        hoverX: hoverX.fastSpectrum,
        dragBox: dragBox.fastSpectrum,
        hiddenSet: hiddenSeries.fastSpectrum,
        highlightKey: highlightSeries.fastSpectrum,
        peakHoldPoints,
        peakPoint: findPeak(renderedFastSpectrum)
      });
      plotGeoms.fastSpectrum = geom;
      break;
    }
    case 'fastWaterfall': {
      falls.fastWaterfall.draw();
      const [lo, hi] = falls.fastWaterfall.effectiveLevels();
      put('fastFallScaleMin', falls.fastWaterfall.width ? formatCompact(lo, 3) + ' dB' : '—');
      put('fastFallScaleMax', falls.fastWaterfall.width ? formatCompact(hi, 3) + ' dB' : '—');
      const bins = waterfallBins.fast.length ? waterfallBins.fast : (fast?.bins || []);
      drawWaterfallOverlay($('fastFallOverlay'), {
        bins,
        formatX: b => formatXTick(freqValue(b), b),
        xUnit: freqUnit(),
        focusIndex: bins.indexOf(selected.bin),
        hoverNorm: waterfallHover.fast
      });
      break;
    }
    case 'fastTrend': {
      const end = histories.fast.rows.at(-1)?.end_sample0, factor = timeFactor();
      const sList = targetIds().map(t => ({
        key: String(t),
        label: `T${t}`,
        color: colors[t % colors.length],
        points: histories.fast.rows.map((r, i) => {
          const p = r.phases.find(p => p.target === t), previous = histories.fast.rows[i - 1];
          return { x: relativeSeconds(r.end_sample0, end) * factor, y: p?.mean ? phaseValue(phase(...p.mean)) : null, break: !p?.count || Boolean(previous && relativeSeconds(r.start_sample0, previous.start_sample0) > 0.05) };
        })
      }));
      renderedSeries.fastTrend = sList;
      updateSeriesLegend('fLegend', sList, hiddenSeries.fastTrend, 'fastTrend');
      const geom = line($('fastTrend'), sList, {
        min: -phaseLimit(),
        max: phaseLimit(),
        phaseAxis: true,
        phaseUnitRad: $('phaseUnit').value === 'rad',
        fixedX: [-60 * factor, 0],
        viewX: zoom.fastTrend,
        viewY: zoomY.fastTrend,
        yAxisHover: yAxisHover.fastTrend,
        hoverX: hoverX.fastTrend,
        dragBox: dragBox.fastTrend,
        hiddenSet: hiddenSeries.fastTrend,
        highlightKey: highlightSeries.fastTrend,
        xlabel: '距最新数据 / ' + $('timeUnit').value,
        ylabel: phaseUnit()
      });
      plotGeoms.fastTrend = geom;
      break;
    }
    case 'autos': {
      const activeSet = new Set([selected.reference, ...targetIds()]);
      const allAuto = (science?.auto_db || []).map((values, i) => series(science.bins, k => powerValue(values[k]), i, i, `输入 ${i}`));
      const visibleList = autoFilterMode === 'selected' ? allAuto.filter(s => activeSet.has(Number(s.key))) : allAuto;
      renderedFastSpectrum = visibleList[0]?.points || [];
      renderedSeries.autos = visibleList;
      updateSeriesLegend('fLegend', visibleList, hiddenSeries.autos, 'autos');
      const geom = line($('autos'), visibleList, {
        ylabel: powerUnit(),
        xlabel: freqUnit(),
        viewX: zoom.autos,
        viewY: zoomY.autos,
        yAxisHover: yAxisHover.autos,
        focusX: finite(selected.bin) ? freqValue(selected.bin) : null,
        hoverX: hoverX.autos,
        dragBox: dragBox.autos,
        hiddenSet: hiddenSeries.autos,
        highlightKey: highlightSeries.autos
      });
      plotGeoms.autos = geom;
      break;
    }
  }

  // Always update fastPhasor dataset.arrows regardless of <details> open state
  phasor($('fastPhasor'), fast?.phases || []);
  table(fast, science);

  const coverage = science?.board_coverage || [], key = JSON.stringify([coverage, science?.expected_spectra]);
  if (key !== coverageKey) {
    coverageKey = key;
    const expected = BigInt(science?.expected_spectra ?? 0);
    let okCount = 0;
    $('coverage').replaceChildren(...coverage.map(([board, block, count]) => {
      const span = document.createElement('span');
      const cnt = BigInt(count);
      const isBad = cnt < expected;
      if (!isBad) okCount++;
      const pct = expected > 0n ? Math.min(100, Math.round(Number((cnt * 100n) / expected))) : 0;
      span.textContent = `B${board} · ${block} · ${count}/${science?.expected_spectra ?? 0}`;
      span.title = `板卡 ${board} · 频块 ${block} · ${pct}% (${count}/${science?.expected_spectra ?? 0})`;
      span.style.setProperty('--pct', pct + '%');
      span.classList.toggle('bad', isBad);
      return span;
    }));
    put('coverageSummary', coverage.length ? `${okCount}/${coverage.length} 完整` : '');
  }
}

function draw() {
  if (tab === 'overview') return false;
  if (tab === 'science' && frame?.science) { sciencePlot(frame.science); return true; }
  if (tab === 'fengine' && (frame?.fast || frame?.science)) { fPlot(frame.science, frame.fast); return true; }
  if (tab === 'science') {
    matrix.draw([[null]], 'phase');
    $('matrixSelection').hidden = true;
    if ($('matrixTargets')) $('matrixTargets').replaceChildren();
  }
  for (const id of ['amplitude', 'spectrumPhase', 'trend', 'autos', 'fastSpectrum', 'fastTrend']) {
    if ($(id).offsetParent) line($(id), []);
  }
  return false;
}

let lastPaint = 0;
function animate(now) {
  requestAnimationFrame(animate);
  if (document.hidden || now - lastPaint < 1000 / 30) return;
  lastPaint = now;
  const age = tab === 'overview' ? now - lastStatus : tab === 'fengine' && choices.fengine !== 'autos' ? now - lastFast : now - lastScience;
  const hasAge = tab === 'overview' ? lastStatus : tab === 'fengine' && choices.fengine !== 'autos' ? lastFast : lastScience;
  const stale = Boolean(hasAge && age > (tab === 'overview' ? 2500 : tab === 'fengine' && choices.fengine !== 'autos' ? 1700 : scienceBudget()));
  const disconnected = !socket || socket.readyState !== WebSocket.OPEN;
  document.querySelectorAll('.chart').forEach(chart => chart.classList.toggle('stale', stale || disconnected || pendingSelection));
  if (stale && !paused && !disconnected && !invalidated && !pendingSelection && tab !== 'overview') {
    connection('数据滞后', true);
    notice('数据滞后 · 保留最后一帧', true);
  }
  put('ageLabel', tab === 'overview' ? '状态年龄' : '数据年龄');
  put('age', paused && tab !== 'overview' ? '已冻结' : hasAge ? (age < 1000 ? Math.round(Math.max(0, age)) + ' ms' : (age / 1000).toFixed(1) + ' s') : '—');
  if (dirty) { if (draw()) meters.render++; dirty = false; }
  if (now - meters.at >= 1000) {
    const seconds = (now - meters.at) / 1000;
    for (const [id, key] of [['productHz', 'science'], ['fastHz', 'fast'], ['fps', 'render']]) {
      put(id, (meters[key] / seconds).toFixed(1) + (id === 'fps' ? ' / 30 Hz' : ' Hz'));
    }
    const kibPerSec = meters.bytes / seconds / 1024;
    put('bandwidth', kibPerSec.toFixed(1) + ' KiB/s');
    bwHistory.push(kibPerSec);
    if (bwHistory.length > 60) bwHistory.shift();
    if (tab === 'overview') sparkline($('linkSparkline'), bwHistory);
    Object.assign(meters, { at: now, render: 0, science: 0, fast: 0, bytes: 0 });
  }
}

function choose() {
  if (!catalog) return;
  const targets = $('targets').value.split(',').map(v => v.trim()).filter(Boolean);
  if (!targets.length || targets.some(v => !/^\d+$/.test(v) || Number(v) >= catalog.inputs.length) || new Set(targets.map(Number)).size !== targets.length) {
    notice('请输入当前输入轴上的不同目标编号', true);
    return;
  }
  const range = $('range').value.trim();
  $('clearRange').hidden = !range;
  let bounds = {};
  if (range) {
    const match = range.match(/^(\d+)\s*[-:,]\s*(\d+)$/);
    if (!match || +match[2] > 0xffffffff || +match[1] > +match[2] || !catalog.raw_bins.some(bin => bin >= +match[1] && bin <= +match[2])) {
      notice('范围需包含节点分配的 bin，格式为 起始bin-结束bin', true);
      return;
    }
    bounds = { from: +match[1], to: +match[2] };
  }
  const ids = targets.map(Number), candidate = Number($('spectrumTarget').value);
  selected = { reference: Number($('reference').value), targets: ids.join(','), bin: Number($('bin').value), spectrum_target: ids.includes(candidate) ? candidate : ids[0], ...bounds };
  populateTargets(ids, selected.spectrum_target);
  renderTargetChips();
  if (!paused) clearData();
  updateFrequency();
  updateSubscription(!paused);
}

$('apply').onclick = choose;
for (const id of ['reference', 'spectrumTarget', 'bin']) $(id).onchange = choose;
$('targets').onchange = () => {
  const values = $('targets').value.split(',').map(t => t.trim()).filter(Boolean);
  if (values.length && values.every(v => /^\d+$/.test(v) && Number(v) < (catalog?.inputs.length || 0))) populateTargets(values.map(Number), selected.spectrum_target);
};
$('range').oninput = () => { $('clearRange').hidden = !$('range').value.trim(); };
$('clearRange').onclick = () => {
  if (paused) return;
  $('range').value = '';
  $('clearRange').hidden = true;
  zoom.spectrum = null; zoom.fastSpectrum = null; zoom.autos = null;
  updateZoomButtons();
  choose();
};

function stepBin(delta) {
  if (!catalog?.raw_bins?.length || paused) return;
  const idx = catalog.raw_bins.indexOf(selected.bin);
  const nextIdx = Math.min(catalog.raw_bins.length - 1, Math.max(0, (idx === -1 ? 0 : idx) + delta));
  if (catalog.raw_bins[nextIdx] !== selected.bin) {
    $('bin').value = String(catalog.raw_bins[nextIdx]);
    choose();
  }
}
$('binPrev').onclick = e => stepBin(e.shiftKey ? -16 : -1);
$('binNext').onclick = e => stepBin(e.shiftKey ? 16 : 1);

function startBinRefine(binStart, binEnd, fallbackBin) {
  if (!catalog || paused || binEnd <= binStart || $('profile').value === 'low' || frame?.limited) {
    $('bin').value = String(fallbackBin);
    choose();
    return;
  }
  const peakKey = `${identity}|${selected.reference}|${selected.spectrum_target}|${binStart}-${binEnd}`;
  const cached = refinedPeaks.get(peakKey);
  if (cached !== undefined && ownedBins.has(cached)) {
    $('bin').value = String(cached);
    choose();
    return;
  }
  cancelBinRefine();
  const b0 = Math.floor(binStart / 256) * 256;
  const b1 = b0 + 255;
  let probeFrom = Math.max(b0, binStart - 2);
  let probeTo = Math.min(b1, binEnd + 2);
  while (probeFrom < binStart && !ownedBins.has(probeFrom)) probeFrom++;
  while (probeTo > binEnd && !ownedBins.has(probeTo)) probeTo--;
  if (probeTo <= probeFrom) {
    $('bin').value = String(fallbackBin);
    choose();
    return;
  }
  const restoreFrom = selected.from;
  const restoreTo = selected.to;
  refineState = {
    targetStart: binStart,
    targetEnd: binEnd,
    probeFrom,
    probeTo,
    restoreFrom,
    restoreTo,
    fallbackBin,
    timer: setTimeout(() => {
      if (!refineState) return;
      const fb = refineState.fallbackBin;
      cancelBinRefine();
      if (ownedBins.has(fb)) {
        $('bin').value = String(fb);
        choose();
      }
    }, 1500)
  };
  selected = { ...selected, from: probeFrom, to: probeTo };
  updateSubscription(false);
}

function jumpToPeak() {
  if (paused) return;
  const pts = tab === 'fengine' ? renderedFastSpectrum : renderedSpectrum;
  const peak = findPeak(pts);
  if (!peak || !ownedBins.has(peak.bin)) {
    notice('当前图表暂无可跳转的有效峰值', true);
    return;
  }
  if ((tab === 'science' && choices.science === 'spectrum') || (tab === 'fengine' && choices.fengine === 'autos')) {
    const pt = pts.find(p => p.bin === peak.bin);
    const { totalWidth } = scienceBinGrouping(frame?.science);
    const bounds = pt?.binStart !== undefined ? { start: pt.binStart, end: pt.binEnd } : binGroupBounds(peak.bin, totalWidth, ownedBins);
    if (bounds.end > bounds.start) {
      startBinRefine(bounds.start, bounds.end, peak.bin);
      return;
    }
  }
  $('bin').value = String(peak.bin);
  choose();
}
$('jumpPeak').onclick = jumpToPeak;

$('targetPickerBtn').onclick = e => {
  e.stopPropagation();
  const picker = $('targetPicker');
  const open = picker.hidden;
  picker.hidden = !open;
  $('targetPickerBtn').setAttribute('aria-expanded', String(open));
  if (open) renderTargetPicker();
};
document.addEventListener('click', e => {
  const picker = $('targetPicker');
  if (picker && !picker.hidden && !picker.contains(e.target) && e.target !== $('targetPickerBtn')) {
    picker.hidden = true;
    $('targetPickerBtn').setAttribute('aria-expanded', 'false');
  }
});
document.querySelectorAll('[data-preset]').forEach(btn => {
  btn.onclick = () => {
    if (!catalog?.inputs?.length || paused) return;
    const refBoard = catalog.inputs[selected.reference]?.board_id;
    const allIds = catalog.inputs.map((_, idx) => idx).filter(idx => idx !== selected.reference);
    let next = [];
    switch (btn.dataset.preset) {
      case 'same-board':
        next = allIds.filter(i => catalog.inputs[i].board_id === refBoard);
        break;
      case 'cross-board':
        next = allIds.filter(i => catalog.inputs[i].board_id !== refBoard);
        break;
      case 'all':
        next = allIds;
        break;
      case 'single':
        next = [selected.spectrum_target ?? allIds[0] ?? 0];
        break;
    }
    if (!next.length) next = [allIds[0] ?? 0];
    $('targets').value = next.join(',');
    populateTargets(next, next.includes(selected.spectrum_target) ? selected.spectrum_target : next[0]);
    choose();
  };
});

function togglePause() {
  cancelBinRefine();
  paused = !paused;
  $('pause').textContent = paused ? '恢复视图' : '暂停视图';
  $('pause').setAttribute('aria-pressed', String(paused));
  for (const control of document.querySelectorAll('#selection input,#selection select,#selection button,[data-chart]')) {
    control.disabled = paused;
  }
  updateSubscription(!paused && tab !== 'overview');
  if (paused) connection('已冻结视图', false);
}
$('pause').onclick = togglePause;

function switchTab(nextTab) {
  if (tab === nextTab) return;
  cancelBinRefine();
  tab = nextTab;
  hideTooltip();
  for (const area of document.querySelectorAll('.workspace')) area.hidden = area.id !== tab;
  for (const other of document.querySelectorAll('[data-tab]')) {
    other.classList.toggle('active', other.dataset.tab === tab);
    other.setAttribute('aria-pressed', String(other.dataset.tab === tab));
  }
  $('selection').hidden = tab === 'overview';
  if (tab === 'overview') {
    readDetails();
    sparkline($('linkSparkline'), bwHistory);
  }
  updateSubscription(!paused && tab !== 'overview');
  dirty = true;
}
for (const button of document.querySelectorAll('[data-tab]')) {
  button.onclick = () => switchTab(button.dataset.tab);
}

for (const button of document.querySelectorAll('[data-chart]')) {
  button.onclick = () => {
    const chart = button.dataset.chart;
    if (chart === choices[tab]) return;
    choices[tab] = chart;
    hideTooltip();
    for (const sibling of button.parentElement.querySelectorAll('button')) {
      sibling.classList.toggle('active', sibling === button);
      sibling.setAttribute('aria-pressed', String(sibling === button));
    }
    if (tab === 'science') {
      for (const kind of ['spectrum', 'trend', 'waterfall']) $(kind + 'View').hidden = chart !== kind;
    } else {
      $('fastSpectrum').hidden = chart !== 'fastSpectrum';
      $('fastWaterfallWrap').hidden = chart !== 'fastWaterfall';
      $('fastFallBar').hidden = chart !== 'fastWaterfall';
      $('fastTrend').hidden = chart !== 'fastTrend';
      $('autos').hidden = chart !== 'autos';
    }
    if (chart === 'waterfall') { falls.amplitudeWaterfall.clear(); falls.phaseWaterfall.clear(); scienceSequence = ''; }
    if (chart === 'fastWaterfall') { falls.fastWaterfall.clear(); fastSequence = ''; }
    cursorBin = null;
    updateZoomButtons();
    dirty = true;
    updateSubscription(!paused);
  };
}

// Floating tooltip
function showTooltip(clientX, clientY, html) {
  const tip = $('plotTooltip');
  if (!tip || !html) { hideTooltip(); return; }
  tip.innerHTML = html;
  tip.hidden = false;
  const pad = 12;
  const rect = tip.getBoundingClientRect();
  let left = clientX + pad;
  let top = clientY + pad;
  if (left + rect.width > window.innerWidth - 8) left = clientX - rect.width - pad;
  if (top + rect.height > window.innerHeight - 8) top = clientY - rect.height - pad;
  tip.style.left = Math.max(8, left) + 'px';
  tip.style.top = Math.max(8, top) + 'px';
}
function hideTooltip() {
  const tip = $('plotTooltip');
  if (tip) tip.hidden = true;
}

function updateZoomButtons() {
  $('resetZoom').hidden = !(zoom.spectrum || zoomY.amplitude || zoomY.spectrumPhase);
  $('applyZoomRange').hidden = !zoom.spectrum;
  $('resetTrendZoom').hidden = !(zoom.trend || zoomY.trend);
  const fChart = choices.fengine;
  $('resetFastZoom').hidden = !(zoom[fChart] || zoomY[fChart]);
}

$('resetZoom').onclick = () => {
  zoom.spectrum = null;
  zoomY.amplitude = null;
  zoomY.spectrumPhase = null;
  updateZoomButtons();
  dirty = true;
};
$('resetTrendZoom').onclick = () => {
  zoom.trend = null;
  zoomY.trend = null;
  updateZoomButtons();
  dirty = true;
};
$('resetFastZoom').onclick = () => {
  const fChart = choices.fengine;
  zoom[fChart] = null;
  zoomY[fChart] = null;
  updateZoomButtons();
  dirty = true;
};

$('applyZoomRange').onclick = () => {
  if (!zoom.spectrum || !renderedSpectrum.length || paused) return;
  const [x0, x1] = zoom.spectrum;
  const inRange = renderedSpectrum.filter(p => p.x >= x0 && p.x <= x1).map(p => p.bin);
  if (!inRange.length) return;
  const lo = Math.min(...inRange), hi = Math.max(...inRange);
  $('range').value = `${lo}-${hi}`;
  $('clearRange').hidden = false;
  zoom.spectrum = null;
  updateZoomButtons();
  choose();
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
  try { localStorage.setItem('xengine-monitor-fallDb', fallDb ? '1' : '0'); } catch {}
  $('fallDb').setAttribute('aria-pressed', String(fallDb));
  $('fallDb').textContent = fallDb ? 'dB 标度' : '线性标度';
  falls.amplitudeWaterfall.clear();
  scienceSequence = '';
  dirty = true;
};

document.querySelectorAll('[data-autofilter]').forEach(btn => {
  btn.onclick = () => {
    autoFilterMode = btn.dataset.autofilter;
    document.querySelectorAll('[data-autofilter]').forEach(b => b.classList.toggle('active', b === btn));
    dirty = true;
  };
});

// Unified Zoom/Pan/Hover/Click interaction for line plots (both X and Y axes)
function attachLineInteraction(canvasId, { zoomKey, geomKey, seriesKey, isSpectrum = false, onHoverInfo }) {
  const el = $(canvasId);
  if (!el) return;
  let drag = null;

  const isClampZero = () => {
    if (canvasId === 'amplitude') return $('amplitudeUnit').value === 'linear';
    if (canvasId === 'fastSpectrum' || canvasId === 'autos') return $('powerUnit').value === 'linear';
    return false;
  };

  const clientToPlot = (clientX, clientY, geom) => {
    const rect = el.getBoundingClientRect();
    const px = clientX - rect.left;
    const py = clientY - rect.top;
    const { left, right, top, bottom } = geom.plot;
    const ratioX = Math.max(0, Math.min(1, (px - left) / Math.max(1, right - left)));
    const dataX = geom.xmin + ratioX * (geom.xmax - geom.xmin);
    const inPlot = px >= left && px <= right && py >= top && py <= bottom;
    const inYGutter = px < left && py >= top - 8 && py <= bottom + 8;
    return { px, py, dataX, inPlot, inYGutter };
  };

  el.onpointerdown = e => {
    if (e.button !== 0) return;
    const geom = plotGeoms[geomKey];
    if (!geom) return;
    const { px, py, inYGutter } = clientToPlot(e.clientX, e.clientY, geom);
    el.setPointerCapture?.(e.pointerId);
    if (inYGutter) {
      drag = {
        mode: 'y-pan',
        startPy: py,
        startClientY: e.clientY,
        moved: false,
        origY: [geom.min, geom.max]
      };
    } else {
      drag = {
        mode: 'x',
        startPx: px,
        startClientX: e.clientX,
        shift: e.shiftKey,
        moved: false,
        origZoom: zoom[zoomKey] ? [...zoom[zoomKey]] : null
      };
    }
  };

  el.onpointermove = e => {
    const geom = plotGeoms[geomKey];
    if (!geom) return;
    const { px, py, dataX, inYGutter } = clientToPlot(e.clientX, e.clientY, geom);

    if (drag) {
      if (drag.mode === 'y-pan') {
        if (Math.abs(e.clientY - drag.startClientY) > 3) drag.moved = true;
        if (drag.moved) {
          const span = drag.origY[1] - drag.origY[0];
          const ph = Math.max(1, geom.plot.bottom - geom.plot.top);
          const dyData = ((py - drag.startPy) / ph) * span;
          let newLo = drag.origY[0] + dyData;
          let newHi = drag.origY[1] + dyData;
          if (isClampZero() && newLo < 0) {
            newLo = 0;
            newHi = span;
          }
          zoomY[canvasId] = [newLo, newHi];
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
          const dxPx = px - drag.startPx;
          const dxData = (dxPx / Math.max(1, geom.plot.right - geom.plot.left)) * span;
          zoom[zoomKey] = [drag.origZoom[0] - dxData, drag.origZoom[1] - dxData];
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

    const sList = renderedSeries[seriesKey] || [];
    const primary = sList[0]?.points || [];
    let snapX = dataX;
    let bin = null;
    if (primary.length) {
      const nearest = primary.reduce((best, p) => Math.abs(p.x - dataX) < Math.abs(best.x - dataX) ? p : best);
      snapX = nearest.x;
      bin = nearest.bin ?? null;
    }
    hoverX[zoomKey] = snapX;
    if (isSpectrum && bin !== null) cursorBin = bin;
    if (onHoverInfo) showTooltip(e.clientX, e.clientY, onHoverInfo(snapX, bin, sList));
    dirty = true;
  };

  el.onpointerup = e => {
    if (!drag) return;
    const activeDrag = drag;
    drag = null;
    dragBox[zoomKey] = null;
    const geom = plotGeoms[geomKey];
    if (activeDrag.mode === 'y-pan') {
      dirty = true;
      return;
    }
    if (activeDrag.moved && !activeDrag.shift && geom) {
      const { px: endPx } = clientToPlot(e.clientX, e.clientY, geom);
      const { left, right } = geom.plot;
      const wPlot = Math.max(1, right - left);
      const r0 = Math.max(0, Math.min(1, (Math.min(activeDrag.startPx, endPx) - left) / wPlot));
      const r1 = Math.max(0, Math.min(1, (Math.max(activeDrag.startPx, endPx) - left) / wPlot));
      if (r1 - r0 > 0.01) {
        zoom[zoomKey] = [geom.xmin + r0 * (geom.xmax - geom.xmin), geom.xmin + r1 * (geom.xmax - geom.xmin)];
        updateZoomButtons();
      }
      dirty = true;
      return;
    }
    if (!activeDrag.moved && isSpectrum && !paused && cursorBin !== null && ownedBins.has(cursorBin)) {
      if (canvasId === 'amplitude' || canvasId === 'spectrumPhase') {
        const pt = renderedSpectrum.find(p => p.bin === cursorBin);
        if (pt && pt.binEnd > pt.binStart) {
          startBinRefine(pt.binStart, pt.binEnd, cursorBin);
          return;
        }
      }
      $('bin').value = String(cursorBin);
      choose();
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
    if (geom) {
      const { inYGutter } = clientToPlot(e.clientX, e.clientY, geom);
      if (inYGutter) {
        zoomY[canvasId] = null;
        updateZoomButtons();
        dirty = true;
        return;
      }
    }
    zoom[zoomKey] = null;
    if (zoomKey === 'spectrum') {
      zoomY.amplitude = null;
      zoomY.spectrumPhase = null;
    } else {
      zoomY[canvasId] = null;
    }
    updateZoomButtons();
    dirty = true;
  };

  el.addEventListener('wheel', e => {
    const geom = plotGeoms[geomKey];
    if (!geom) return;
    const { py, dataX, inPlot, inYGutter } = clientToPlot(e.clientX, e.clientY, geom);

    if (inYGutter) {
      e.preventDefault();
      const { top, bottom } = geom.plot;
      const ph = Math.max(1, bottom - top);
      const ratioY = Math.max(0, Math.min(1, (bottom - py) / ph));
      const span = Math.max(1e-9, geom.max - geom.min);
      if (e.shiftKey) {
        const delta = (e.deltaY > 0 ? -0.15 : 0.15) * span;
        let newLo = geom.min + delta;
        let newHi = geom.max + delta;
        if (isClampZero() && newLo < 0) {
          newLo = 0;
          newHi = span;
        }
        zoomY[canvasId] = [newLo, newHi];
      } else {
        const anchorY = geom.min + ratioY * span;
        const factor = e.deltaY > 0 ? 1.25 : 0.8;
        let newLo = anchorY - (anchorY - geom.min) * factor;
        let newHi = anchorY + (geom.max - anchorY) * factor;
        if (isClampZero() && newLo < 0) newLo = 0;
        if (newHi <= newLo + 1e-9) newHi = newLo + 1e-6;
        zoomY[canvasId] = [newLo, newHi];
      }
      updateZoomButtons();
      dirty = true;
      return;
    }

    if (!inPlot) return;
    e.preventDefault();
    const sList = renderedSeries[seriesKey] || [];
    const xs = sList.flatMap(s => s.points.filter(p => finite(p.x)).map(p => p.x));
    const fullMin = zoomKey === 'trend' ? -300 * timeFactor() : zoomKey === 'fastTrend' ? -60 * timeFactor() : (xs.length ? Math.min(...xs) : geom.xmin);
    const fullMax = (zoomKey === 'trend' || zoomKey === 'fastTrend') ? 0 : (xs.length ? Math.max(...xs) : geom.xmax);
    const fullSpan = Math.max(1e-6, fullMax - fullMin);
    const scale = e.deltaY > 0 ? 1.25 : 0.78;
    const newLo = dataX - (dataX - geom.xmin) * scale;
    const newHi = dataX + (geom.xmax - dataX) * scale;
    const clampedLo = Math.max(fullMin, newLo);
    const clampedHi = Math.min(fullMax, newHi);
    if (clampedHi - clampedLo >= fullSpan * 0.98) {
      zoom[zoomKey] = null;
    } else if (clampedHi > clampedLo) {
      zoom[zoomKey] = [clampedLo, clampedHi];
    }
    updateZoomButtons();
    dirty = true;
  }, { passive: false });

  el.onkeydown = event => {
    if (!isSpectrum || !renderedSpectrum.length || paused || !['ArrowLeft', 'ArrowRight', 'Enter'].includes(event.key)) return;
    event.preventDefault();
    if (event.key === 'Enter') {
      if (cursorBin !== null && ownedBins.has(cursorBin)) {
        $('bin').value = String(cursorBin);
        choose();
      }
      return;
    }
    const at = renderedSpectrum.findIndex(p => p.bin === (cursorBin ?? selected.bin));
    cursorBin = renderedSpectrum[Math.min(renderedSpectrum.length - 1, Math.max(0, at + (event.key === 'ArrowLeft' ? -1 : 1)))].bin;
    dirty = true;
  };
}

function spectrumTooltipHtml(snapX, bin) {
  if (bin === null) return '';
  const ampPt = (renderedSeries.spectrumAmp?.[0]?.points || []).find(p => p.bin === bin);
  const phPt = (renderedSeries.spectrumPhase?.[0]?.points || []).find(p => p.bin === bin);
  const bStart = ampPt?.binStart ?? bin;
  const bEnd = ampPt?.binEnd ?? bin;
  const isMerged = bEnd > bStart;
  const peakKey = `${identity}|${selected.reference}|${selected.spectrum_target}|${bStart}-${bEnd}`;
  const refined = isMerged ? refinedPeaks.get(peakKey) : undefined;
  const displayBin = refined ?? (isMerged ? `${bStart}–${bEnd}` : String(bin));
  const fBin = refined ?? bin;
  const fMhz = catalog ? (frequency(fBin, catalog, selected.reference) / 1e6).toFixed(4) + ' MHz' : '—';
  const ampStr = finite(ampPt?.y) ? `${ampPt.y.toPrecision(4)} ${amplitudeUnit()}` : '—';
  const phStr = finite(phPt?.y) ? `${phPt.y.toFixed(3)} ${phaseUnit()}` : '—';
  const noteRow = isMerged
    ? `<div class="tt-row"><span>合并区间</span><b>${bStart}–${bEnd}${refined !== undefined ? ` (精确 ${refined})` : ''}</b></div>`
    : '';
  return `<div class="tt-title">bin ${displayBin} · ${fMhz}</div>
    <div class="tt-row"><span>幅度</span><b>${ampStr}</b></div>
    <div class="tt-row"><span>相位</span><b>${phStr}</b></div>${noteRow}`;
}

function multiSeriesTooltipHtml(snapX, bin, sList, titlePrefix, unitStr, hiddenSet) {
  const rows = [];
  for (const s of sList) {
    if (hiddenSet?.has(s.key)) continue;
    const pt = bin !== null ? s.points.find(p => p.bin === bin) : s.points.reduce((a, b) => Math.abs(b.x - snapX) < Math.abs(a.x - snapX) ? b : a, s.points[0]);
    if (!pt) continue;
    const val = finite(pt.y) ? (Math.abs(pt.y) >= 1000 ? formatCompact(pt.y, 4) : pt.y.toFixed(3)) + ' ' + unitStr : '—';
    rows.push(`<div class="tt-row"><span><i class="tt-dot" style="background:${s.color}"></i>${s.label}</span><b>${val}</b></div>`);
    if (rows.length >= 8) break;
  }
  if (!rows.length) return '';
  const hdr = bin !== null ? `bin ${bin}${catalog ? ' · ' + (frequency(bin, catalog, selected.reference) / 1e6).toFixed(3) + ' MHz' : ''}` : `${titlePrefix} ${snapX.toFixed(2)} ${$('timeUnit').value}`;
  return `<div class="tt-title">${hdr}</div>${rows.join('')}`;
}

attachLineInteraction('amplitude', {
  zoomKey: 'spectrum', geomKey: 'amplitude', seriesKey: 'spectrumAmp', isSpectrum: true,
  onHoverInfo: (snapX, bin) => spectrumTooltipHtml(snapX, bin)
});
attachLineInteraction('spectrumPhase', {
  zoomKey: 'spectrum', geomKey: 'spectrumPhase', seriesKey: 'spectrumPhase', isSpectrum: true,
  onHoverInfo: (snapX, bin) => spectrumTooltipHtml(snapX, bin)
});
attachLineInteraction('trend', {
  zoomKey: 'trend', geomKey: 'trend', seriesKey: 'trend',
  onHoverInfo: (snapX, _bin, sList) => multiSeriesTooltipHtml(snapX, null, sList, 'Δt', phaseUnit(), hiddenSeries.trend)
});
attachLineInteraction('fastSpectrum', {
  zoomKey: 'fastSpectrum', geomKey: 'fastSpectrum', seriesKey: 'fastSpectrum', isSpectrum: true,
  onHoverInfo: (snapX, bin, sList) => multiSeriesTooltipHtml(snapX, bin, sList, '', powerUnit(), hiddenSeries.fastSpectrum)
});
attachLineInteraction('fastTrend', {
  zoomKey: 'fastTrend', geomKey: 'fastTrend', seriesKey: 'fastTrend',
  onHoverInfo: (snapX, _bin, sList) => multiSeriesTooltipHtml(snapX, null, sList, 'Δt', phaseUnit(), hiddenSeries.fastTrend)
});
attachLineInteraction('autos', {
  zoomKey: 'autos', geomKey: 'autos', seriesKey: 'autos', isSpectrum: true,
  onHoverInfo: (snapX, bin, sList) => multiSeriesTooltipHtml(snapX, bin, sList, '', powerUnit(), hiddenSeries.autos)
});

// Waterfall interactions (hover readout + click to focus bin)
function bindWaterfallInteraction(canvasId, kind) {
  const el = $(canvasId);
  if (!el) return;
  el.onpointermove = e => {
    const bins = waterfallBins[kind];
    if (!bins?.length) return;
    const rect = el.getBoundingClientRect();
    const nx = Math.max(0, Math.min(0.9999, (e.clientX - rect.left) / Math.max(1, rect.width)));
    const ny = Math.max(0, Math.min(0.9999, (e.clientY - rect.top) / Math.max(1, rect.height)));
    waterfallHover[kind] = { x: nx, y: ny };
    const idx = Math.min(bins.length - 1, Math.max(0, Math.floor(nx * bins.length)));
    const bin = bins[idx];
    const wf = kind === 'fast' ? falls.fastWaterfall : ($('fallMode').value === 'phase' ? falls.phaseWaterfall : falls.amplitudeWaterfall);
    const val = wf.sampleAt(nx, ny);
    const unit = kind === 'fast' ? 'dB(SPEC²)' : ($('fallMode').value === 'phase' ? phaseUnit() : (fallDb ? 'dB(SPEC²)' : 'SPEC²'));
    const valText = finite(val) ? (kind === 'science' && $('fallMode').value === 'phase' ? phaseText(val) : `${formatCompact(val, 4)} ${unit}`) : '缺测 / 空帧';
    const fMhz = catalog ? (frequency(bin, catalog, selected.reference) / 1e6).toFixed(4) + ' MHz' : '';
    showTooltip(e.clientX, e.clientY, `<div class="tt-title">bin ${bin}${fMhz ? ' · ' + fMhz : ''}</div><div class="tt-row"><span>瀑布读数</span><b>${valText}</b></div>`);
    dirty = true;
  };
  el.onpointerleave = () => {
    waterfallHover[kind] = null;
    hideTooltip();
    dirty = true;
  };
  el.onclick = e => {
    const bins = waterfallBins[kind];
    if (!bins?.length || paused) return;
    const rect = el.getBoundingClientRect();
    const nx = Math.max(0, Math.min(0.9999, (e.clientX - rect.left) / Math.max(1, rect.width)));
    const bin = bins[Math.min(bins.length - 1, Math.max(0, Math.floor(nx * bins.length)))];
    if (ownedBins.has(bin)) {
      $('bin').value = String(bin);
      choose();
    }
  };
}
bindWaterfallInteraction('amplitudeWaterfall', 'science');
bindWaterfallInteraction('phaseWaterfall', 'science');
bindWaterfallInteraction('fastWaterfall', 'fast');

// Matrix interactions
function matrixPosition(event) {
  const rect = $('matrix').getBoundingClientRect(), n = catalog.inputs.length;
  return [
    Math.min(n - 1, Math.max(0, Math.floor((event.clientY - rect.top) / rect.height * n))),
    Math.min(n - 1, Math.max(0, Math.floor((event.clientX - rect.left) / rect.width * n)))
  ];
}
$('matrix').onpointermove = event => {
  if (!catalog || !frame?.science) return;
  const [r, t] = matrixPosition(event), cell = cellFor(t, r), n = catalog.inputs.length;
  const hover = $('matrixHover');
  if (hover) {
    hover.hidden = false;
    hover.style.cssText = `left:${100 * t / n}%;top:${100 * r / n}%;width:${100 / n}%;height:${100 / n}%`;
  }
  const ph = phaseText(oriented(cell, r, t));
  const coh = coherenceText(cell?.coherence);
  const cnt = cell ? `${cell.count} / ${frame.science.expected_spectra ?? '—'}` : '—';
  put('matrixLegend', `参考 ${r} → 目标 ${t} · ${ph} · ${cell?.count ?? '—'} 谱`);
  showTooltip(event.clientX, event.clientY, `
    <div class="tt-title">参考 ${r} → 目标 ${t}</div>
    <div class="tt-row"><span>输入</span><b>${catalog.inputs[r]?.antenna ?? r} × ${catalog.inputs[t]?.antenna ?? t}</b></div>
    <div class="tt-row"><span>相对相位</span><b>${ph}</b></div>
    <div class="tt-row"><span>相干幅度</span><b>${coh}</b></div>
    <div class="tt-row"><span>有效谱数</span><b>${cnt}</b></div>
  `);
};
$('matrix').onpointerleave = () => {
  if ($('matrixHover')) $('matrixHover').hidden = true;
  hideTooltip();
  put('matrixLegend', '纵轴参考 · 横轴目标 · 点击切换 / Shift+点击增减目标');
};
$('matrix').onclick = event => {
  if (!catalog || paused) return;
  const [r, t] = matrixPosition(event);
  if (event.shiftKey) {
    $('reference').value = r;
    const cur = new Set(targetIds());
    if (cur.has(t) && cur.size > 1) cur.delete(t);
    else cur.add(t);
    const next = [...cur].sort((a, b) => a - b);
    $('targets').value = next.join(',');
    populateTargets(next, t);
    choose();
    return;
  }
  $('reference').value = r;
  $('targets').value = t;
  populateTargets([t], t);
  choose();
};

$('scale').onclick = () => {
  lockAmplitude = !lockAmplitude; amplitudeRange = null;
  $('scale').textContent = lockAmplitude ? '解锁量程' : '锁定量程';
  $('scale').setAttribute('aria-pressed', String(lockAmplitude)); dirty = true;
};
$('matrixMode').onchange = $('unwrap').onchange = () => { zoom.trend = null; updateZoomButtons(); dirty = true; };
$('fallMode').onchange = () => {
  $('phaseWaterfall').hidden = $('fallMode').value !== 'phase';
  $('amplitudeWaterfall').hidden = !$('phaseWaterfall').hidden;
  $('fallDb').hidden = $('fallMode').value === 'phase';
  $('fallColormap').hidden = $('fallMode').value === 'phase';
  Object.values(falls).forEach(f => { f.changed = true; });
  dirty = true;
};

// Export PNG & CSV
$('exportPng').onclick = () => {
  const chart = choices.science;
  const srcList = chart === 'spectrum' ? [$('amplitude'), $('spectrumPhase')] :
    chart === 'trend' ? [$('trend')] :
    [$('fallMode').value === 'phase' ? $('phaseWaterfall') : $('amplitudeWaterfall')];
  const valid = srcList.filter(c => c && c.width > 0 && c.height > 0);
  if (!valid.length) return;
  const totalH = valid.reduce((s, c) => s + c.height, 0);
  const maxW = Math.max(...valid.map(c => c.width));
  const out = document.createElement('canvas');
  out.width = maxW; out.height = totalH;
  const ctx = out.getContext('2d');
  ctx.fillStyle = '#070c12';
  ctx.fillRect(0, 0, maxW, totalH);
  let y = 0;
  for (const c of valid) {
    ctx.drawImage(c, 0, y);
    y += c.height;
  }
  const a = document.createElement('a');
  a.download = `xengine-${chart}-bin${selected.bin}.png`;
  a.href = out.toDataURL('image/png');
  a.click();
};

$('exportCsv').onclick = () => {
  let rows = [];
  if (choices.science === 'spectrum' && renderedSpectrum.length) {
    rows.push('bin,x_value,amplitude,phase');
    const phPts = renderedSeries.spectrumPhase?.[0]?.points || [];
    for (let i = 0; i < renderedSpectrum.length; i++) {
      const p = renderedSpectrum[i];
      const ph = phPts.find(q => q.bin === p.bin)?.y ?? '';
      rows.push(`${p.bin},${p.x},${p.y ?? ''},${ph}`);
    }
  } else if (choices.science === 'trend' && renderedSeries.trend?.length) {
    rows.push('target,rel_time,phase');
    for (const s of renderedSeries.trend) {
      for (const p of s.points) rows.push(`${s.key},${p.x},${p.y ?? ''}`);
    }
  } else if (frame?.science?.matrix?.length) {
    rows.push('i,j,phase_deg,coherence,count,flags');
    for (const c of frame.science.matrix) {
      rows.push(`${c.i},${c.j},${oriented(c, c.i, c.j) ?? ''},${c.coherence ?? ''},${c.count},${c.flags}`);
    }
  }
  if (!rows.length) return;
  const blob = new Blob([rows.join('\n') + '\n'], { type: 'text/csv;charset=utf-8' });
  const url = URL.createObjectURL(blob);
  const a = document.createElement('a');
  a.download = `xengine-${choices.science}-bin${selected.bin}.csv`;
  a.href = url;
  a.click();
  setTimeout(() => URL.revokeObjectURL(url), 1000);
};

// Copy JSON buttons
document.querySelectorAll('[data-copy]').forEach(btn => {
  btn.onclick = async () => {
    const src = $(btn.dataset.copy);
    if (!src) return;
    try {
      await navigator.clipboard.writeText(src.textContent);
      const old = btn.textContent;
      btn.textContent = '已复制';
      setTimeout(() => { btn.textContent = old; }, 1200);
    } catch {}
  };
});

// Input mapping filter
if ($('inputFilter')) $('inputFilter').oninput = renderInputTable;

// Help dialog
$('helpBtn').onclick = () => $('helpDialog').showModal();
$('closeHelp').onclick = () => $('helpDialog').close();
$('helpDialog').onclick = e => { if (e.target === $('helpDialog')) $('helpDialog').close(); };

// Keyboard shortcuts
document.addEventListener('keydown', e => {
  if (e.target && ['INPUT', 'SELECT', 'TEXTAREA'].includes(e.target.tagName)) return;
  if (e.metaKey || e.ctrlKey || e.altKey) return;
  if (e.key === ' ') { e.preventDefault(); togglePause(); }
  else if (e.key === 'p' || e.key === 'P') { e.preventDefault(); jumpToPeak(); }
  else if (e.key === 'r' || e.key === 'R') {
    e.preventDefault();
    if (tab === 'science') {
      zoom.spectrum = null; zoom.trend = null;
      zoomY.amplitude = null; zoomY.spectrumPhase = null; zoomY.trend = null;
    } else if (tab === 'fengine') {
      zoom.fastSpectrum = null; zoom.fastTrend = null; zoom.autos = null;
      zoomY.fastSpectrum = null; zoomY.fastTrend = null; zoomY.autos = null;
    }
    updateZoomButtons();
    dirty = true;
  }
  else if (e.key === '1') switchTab('science');
  else if (e.key === '2') switchTab('fengine');
  else if (e.key === '3') switchTab('overview');
  else if (e.key === '?') {
    e.preventDefault();
    if ($('helpDialog').open) $('helpDialog').close();
    else $('helpDialog').showModal();
  }
  else if (e.key === 'ArrowLeft' && document.activeElement?.tagName !== 'CANVAS') {
    e.preventDefault();
    stepBin(e.shiftKey ? -16 : -1);
  }
  else if (e.key === 'ArrowRight' && document.activeElement?.tagName !== 'CANVAS') {
    e.preventDefault();
    stepBin(e.shiftKey ? 16 : 1);
  }
});

for (const el of document.querySelectorAll('details')) {
  el.ontoggle = () => {
    if (el.open && ['boardDetails', 'nodeDetails', 'networkDetails'].includes(el.id)) readDetails();
    if (el.id === 'models' && tab === 'fengine') updateSubscription();
    dirty = true;
  };
}

window.addEventListener('resize', () => {
  dirty = true;
  Object.values(falls).forEach(f => { f.changed = true; });
});
document.addEventListener('visibilitychange', () => updateSubscription(!document.hidden && !paused && tab !== 'overview'));
window.addEventListener('pagehide', () => {
  clearTimeout(reconnect);
  if (socket) { socket.onclose = null; socket.close(); }
  parser.terminate();
  for (const f of Object.values(falls)) f.dispose();
});

connect();
requestAnimationFrame(animate);
