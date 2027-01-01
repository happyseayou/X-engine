import {
  finite, phase, oriented, quality, History, trend, relativeSeconds,
  frequency, receiveCounters, formatCompact, findPeak, phaseStats, spectrumGroups, computeZoomRawRange
} from './model.js';
import { line, Heatmap, Waterfall, phasor, drawWaterfallOverlay, sparkline, colors } from './plots.js';
import {
  C_MPS, SIDEREAL_DAY_S, PREVIEW_PRESETS, sample0ToUtcMs, snapshotAnchorUtcMs, utcMsToJd, lstDeg, wrap180,
  normalizeObservationMode, modeMeta, resolveDirectionSpec, resolveDelayCenter,
  angularSeparationDeg, computePerAntennaDelays, sampleTrajectory,
  predictTransitRiseSet, computeUvwData, computeFringePrediction, alignMeasuredFringeSamples, mappedSourceBaseline
} from './astro.js';
import { Observation3DScene, drawUvwPlane, drawWDelayProfile, drawFringeComparison, FRINGE_PHASE_LIMIT_DEG } from './obs3d.js';

import { diagnostics, copyValue, writerStatus } from './diagnostics.js';
import { nodePerformance } from './performance.js';

const $ = id => document.getElementById(id);

function put(id, value) {
  const el = $(id);
  if (!el) return;
  const text = String(value);
  if (el.textContent === text) return;
  el.textContent = text;
  if (el.closest('.status-strip')) el.parentElement.title = text;
  if (id === 'scienceSourceStatus') {
    el.title = text;
    el.classList.toggle('bad', /候选|未覆盖|不可用/.test(text));
  }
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

// X, F and geometry get different projections of the same window. A raw
// matrix projected for F must never be presented as a bgcal science frame.
const latestByView = new Map();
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
let catalogGeneration = 0;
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
const fallIdentity = { science: null, fast: null };
function checkFallAxis(kind, bins, key) {
  const prev = waterfallBins[kind];
  if (fallIdentity[kind] !== key || prev.length !== bins.length || bins.some((bin, i) => prev[i] !== bin)) {
    clearFall(kind);
    fallIdentity[kind] = key;
    waterfallBins[kind] = bins;
  }
}
// Page at the subscription boundary so a large target list does not multiply
// full-spectrum traffic. Keep the F reference on every page for comparison.
const fallPanels = {};
function makeGrid(kind, main, phaseMap, overlay) {
  const stage = main.canvas.parentElement;
  const grid = document.createElement('div');
  grid.className = 'fall-grid';
  grid.id = kind + 'Grid';
  const bar = document.createElement('div');
  bar.className = 'fall-nav';
  bar.innerHTML = '<button type="button" aria-pressed="true">多路</button><button type="button" aria-pressed="false">单路</button><span></span><button type="button" aria-label="上一组">‹</button><button type="button" aria-label="下一组">›</button>';
  const [multi, single, status, prev, next] = bar.children;
  stage.before(bar, grid);
  const state = fallPanels[kind] = { grid, bar, tiles: [], page: 0, multi: true, status, prev, next };
  function add(power, phase, axes) {
    const box = document.createElement('section');
    const label = document.createElement('div');
    label.className = 'fall-label';
    box.append(label, power.canvas.parentElement);
    grid.append(box);
    const index = state.tiles.length;
    state.tiles.push({ box, label, power, phase, axes });
    for (const wf of [power, phase].filter(Boolean)) bindWaterfallInteraction(wf.canvas, kind, index);
  }
  add(main, phaseMap, overlay);
  state.grow = () => {
    const box = document.createElement('div');
    box.className = 'waterfall-stage';
    function layer(mode) {
      const canvas = document.createElement('canvas');
      box.append(canvas);
      const wf = new Waterfall(canvas, main.capacity, mode);
      falls[kind + mode + state.tiles.length] = wf;
      return wf;
    }
    const power = layer('power'), phase = phaseMap ? layer('phase') : null;
    const axes = document.createElement('canvas');
    axes.className = 'waterfall-overlay';
    axes.setAttribute('aria-hidden', 'true');
    box.append(axes);
    add(power, phase, axes);
  };
  function change(multiple, page) {
    if (paused || (multiple === state.multi && page === state.page)) return;
    state.page = multiple ? page : 0;
    state.multi = multiple;
    multi.setAttribute('aria-pressed', String(multiple));
    single.setAttribute('aria-pressed', String(!multiple));
    clearFall(kind);
    hideTooltip();
    if (kind === 'science') scienceSequence = '';
    else fastSequence = '';
    layoutFalls(kind);
    updateSubscription(true);
    dirty = true;
  }
  multi.onclick = () => change(true, 0);
  single.onclick = () => change(false, 0);
  prev.onclick = () => change(true, state.page - 1);
  next.onclick = () => change(true, state.page + 1);
}
function fallSelection(kind) {
  const state = fallPanels[kind], fast = kind === 'fast';
  const ids = fast ? targetIds().filter(id => id !== selected.reference) : baselines;
  const size = fast ? 3 : 4;
  const pages = Math.max(1, Math.ceil(ids.length / size));
  state.page = Math.min(pages - 1, Math.max(0, state.page));
  const visible = state.multi ? ids.slice(state.page * size, (state.page + 1) * size) : [fast ? selected.spectrum_target : focusKey()];
  return { pages, ids: fast ? [selected.reference, ...(state.multi ? visible : [])] : visible };
}
function plotSelection() {
  const kind = tab === 'science' && choices.science === 'waterfall' ? 'science' :
    tab === 'fengine' && choices.fengine === 'fastWaterfall' ? 'fast' : null;
  if (!kind) return selected;
  const {ids} = fallSelection(kind);
  if (kind === 'science') return {...selected, baselines:ids.map(endpoints)};
  const targets = kind === 'fast' && ids.length > 1 ? ids.slice(1) : ids;
  return {...selected, targets:targets.join(','), spectrum_target:targets.includes(selected.spectrum_target) ? selected.spectrum_target : targets[0]};
}
function layoutFalls(kind) {
  const state = fallPanels[kind], {ids, pages} = fallSelection(kind);
  while (state.tiles.length < ids.length) state.grow();
  const fast = kind === 'fast', phase = !fast && $('fallMode').value === 'phase';
  state.grid.dataset.count = ids.length;
  state.prev.hidden = state.next.hidden = !state.multi || pages === 1;
  state.prev.disabled = paused || !state.page;
  state.next.disabled = paused || state.page + 1 >= pages;
  const page = !state.prev.hidden ? ' · 第 ' + (state.page+1) + '/' + pages + ' 组' : '';
  const text = ids.length + (fast ? ' 路输入' : ' 条基线') + page + (ids.length > 1 ? ' · 共用色阶' : (fast ? ' · 顶部可多选目标' : ' · 顶部可多选基线'));
  if (state.status.textContent !== text) state.status.textContent = text;
  state.tiles.forEach((tile,i) => {
    tile.box.hidden = i >= ids.length;
    if (tile.box.hidden) return;
    tile.id = ids[i];
    const input = fast ? catalog?.inputs?.[tile.id] : null;
    const name = fast ? '输入 ' + tile.id + (i === 0 ? ' · 参考' : '') : pairLabel(...endpoints(tile.id));
    const title = name + (input ? '　' + input.antenna + '/' + input.polarization : '');
    if (tile.label.textContent !== title) tile.label.textContent = title;
    tile.power.canvas.hidden = phase;
    if (tile.phase) tile.phase.canvas.hidden = !phase;
    tile.wf = phase ? tile.phase : tile.power;
    tile.wf.canvas.setAttribute('aria-label', name + (phase ? ' 相位' : fast ? ' 功率' : ' 幅度') + '瀑布');
  });
  return state.tiles.slice(0,ids.length);
}
function clearFall(kind) {
  for (const t of fallPanels[kind].tiles) {
    t.power.clear(); t.phase?.clear(); t.axis = null;
    t.axes.getContext('2d').clearRect(0,0,t.axes.width,t.axes.height);
  }
  waterfallBins[kind] = [];
}
// Product arrays stay in wire order. Share one permutation between all
// raster rows and the corresponding axis, hover and selection operations.
function fallAxis(kind, tile) {
  const source = waterfallBins[kind];
  const input = kind === 'fast' ? tile.id : selected.reference;
  const unit = $('frequencyUnit').value;
  const sense = catalog?.instrument?.[input]?.analytic_sense;
  const prev = tile.axis;
  if (prev && prev.source === source && prev.unit === unit && prev.sense === sense) return prev;
  const order = Array.from(source.keys()).sort((a,b) => freqValue(source[a],input) - freqValue(source[b],input));
  if (prev?.source === source && order.some((v,k) => v !== prev.order[k])) {
    const oldIndex = new Map(prev.order.map((v,k) => [v,k]));
    const columns = order.map(v => oldIndex.get(v));
    tile.power.reorderColumns(columns);
    tile.phase?.reorderColumns(columns);
  }
  return tile.axis = {source, unit, sense, input, order, bins: order.map(k => source[k])};
}
function feedFalls(kind, product, key) {
  const tiles = layoutFalls(kind), bins = product.bins || [];
  checkFallAxis(kind, bins, key + '|' + tiles.map(t => t.id).join(','));
  if (!bins.length) return;
  for (const tile of tiles) {
    const {order} = fallAxis(kind, tile);
    const [r,t] = kind==='science' ? endpoints(tile.id) : [];
    const trace = product.traces?.find(x => (x.reference ?? product.reference)===r && x.target===t);
    const power = product.power?.find(p => p.input === tile.id)?.db;
    if (kind === 'fast') {
      tile.power.push(product.sequence, power?.length === bins.length ? order.map(k => power[k]) : order.map(() => null), product);
    } else {
      const values = order.map(k => {
        const x = trace?.real?.[k], y = trace?.imag?.[k];
        if (!finite(x) || !finite(y)) return null;
        const amp = Math.hypot(x,y);
        return fallDb ? (amp > 0 ? 10 * Math.log10(amp) : null) : amp;
      });
      tile.power.push(product.sequence, values, product);
      tile.phase.push(product.sequence, order.map(k => phase(trace?.real?.[k], trace?.imag?.[k])), product);
    }
  }
}
function drawFalls(kind, science) {
  const fast = kind === 'fast', prefix = fast ? 'fastFall' : 'fall';
  const tiles = layoutFalls(kind);
  const phaseMode = !fast && $('fallMode').value === 'phase';
  const map = $(prefix+'Colormap').value;
  const active = tiles.map(t => t.wf).filter(w => w.initialized);
  const first = tiles[0].wf;
  let levels = phaseMode ? [-180,180] : first.rangeOverride || (active.length ?
    [Math.min(...active.map(w=>w.low)), Math.max(...active.map(w=>w.high))] : [0,1]);
  // Avoid recoloring the full history on every small drift with Canvas2D.
  if (!phaseMode && !first.rangeOverride && first.sharedLevels && tiles.some(t => !t.wf.gl)) {
    const tolerance = (levels[1]-levels[0])*0.025;
    if (levels.every((v,i) => Math.abs(v-first.sharedLevels[i]) < tolerance)) levels = first.sharedLevels;
  }
  const groups = !fast && scienceBinGrouping(science).groups;
  for (const tile of tiles) {
    const {bins, input} = fallAxis(kind, tile);
    const focusIndex = bins.findIndex(b => {
      const bounds = groups && groups.get(b);
      return b === selected.bin || (bounds && selected.bin >= bounds.start && selected.bin <= bounds.end);
    });
    const wf = tile.wf;
    const limit = Number($(prefix+'Depth').value);
    if (wf.limit !== limit) { wf.limit = limit; wf.changed = true; }
    if (!phaseMode) wf.setColormap(map);
    wf.sharedLevels = levels;
    wf.draw();
    drawWaterfallOverlay(tile.axes, { bins, focusIndex, waterfall:wf, hoverNorm:waterfallHover[kind],
      formatX:b=>formatXTick(freqValue(b,input),b), xUnit:freqUnit() });
  }
  updateFallInfo(prefix, first);
  if (!phaseMode) $(prefix+'Lock').disabled = !active.length && !first.rangeOverride;
  fallTooltip(kind);
  const label = v => phaseMode ? phaseText(v) : active.length ? formatCompact(v,3) + (fast || fallDb ? ' dB' : '') : '—';
  put(prefix+'ScaleMin',label(levels[0]));
  put(prefix+'ScaleMax',label(levels[1]));
  syncColorbar(prefix+'Colorbar', phaseMode ? '' : map);
}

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
let autoZoomRange = null;
let zoomSyncTimer = null;
// Pair keys use matrix row:column. Display phase is column minus row.
const pairKey = (r,t) => r + ':' + t;
const endpoints = key => key.split(':').map(Number);
const focusKey = () => pairKey(selected.reference, selected.spectrum_target);
let baselines = [], fastSelection, scienceFocus;
function pairType(r,t) {
  const a=catalog?.inputs[r]?.board_id, b=catalog?.inputs[t]?.board_id;
  if (r===t) return '自相关';
  if (a==null || b==null || a==='' || b==='') return '板卡未知';
  return String(a)===String(b) ? '板内' : '跨板';
}
function pairLabel(r,t) {
  const type = pairType(r,t);
  const board = type === '板内' ? ' · B' + catalog.inputs[r].board_id : '';
  return t + ' − ' + r + ' · ' + type + board;
}
function pairDetail(r,t) {
  return [t,r].map(inputLabel).join(' − ');
}
function setEndpoints(r,ids,t) {
  $('reference').value=r;
  $('targets').value=ids.join(',');
  populateTargets(ids,t);
}
function applyPairs(keys,focus) {
  if (!catalog || paused || !keys.length) return;
  const key=keys.includes(focus)?focus:keys[0], [r,t]=endpoints(key);
  setEndpoints(r,[t],t);
  choose({pairs:keys});
}
function renderPairs(wrap) {
  const focus=focusKey();
  if (!baselines.includes(focus)) baselines=[focus];
  $('pairFocus').replaceChildren(...baselines.map(key=>new Option(pairLabel(...endpoints(key)),key)));
  $('pairFocus').value=focus;
  $('pairFocus').title=pairDetail(...endpoints(focus));
  put('pickPairs','选择基线 · '+baselines.length);
  wrap.hidden=baselines.length<2;
  wrap.replaceChildren(...baselines.map((key,i)=>{
    const btn=document.createElement('button');
    btn.type='button';
    btn.className='target-chip'+(key===focus?' active':'');
    btn.textContent=pairLabel(...endpoints(key));
    btn.title=pairDetail(...endpoints(key));
    btn.style.borderLeft='3px solid '+colors[i%colors.length];
    btn.onclick=()=>applyPairs(baselines,key);
    return btn;
  }));
}
$('pairFocus').onchange=e=>applyPairs(baselines,e.target.value);
$('pickPairs').onclick=()=>{
  if (!catalog || paused) return;
  const draft=new Set(baselines), grid=$('pairGrid');
  const n=catalog.inputs.length;
  const hint='点击格子多选 · 新选基线的相位为列减行';
  const refresh=()=>{
    put('pairCount','已选 '+draft.size+' 条');
    $('pairApply').disabled=!draft.size;
    $('pairAll').disabled=!grid.querySelector('button');
    for (const b of grid.querySelectorAll('button')) b.setAttribute('aria-pressed',draft.has(b.value));
  };
  const draw=()=>{
    const mode=$('pairFilter').value;
    grid.replaceChildren();
    grid.style.setProperty('--axis',n);
    put('pairHint',hint);
    function place(el,row,col) {
      el.style.gridArea=(row+2)+' / '+(col+2);
      grid.append(el);
      return el;
    }
    function axis(label,row,col,cls) {
      const el=place(document.createElement('span'),row,col);
      el.textContent=label;
      el.className=cls;
      return el;
    }
    const rows=[], cols=[];
    axis('板卡 / 输入',-1,-1,'corner');
    for (let i=0;i<n;i++) {
      const board=catalog.inputs[i].board_id;
      const row=axis(i,i,-1,'pair-row');
      row.dataset.board=board==null || board==='' ? '?' : 'B'+board;
      const col=axis(i,-1,i,'pair-col');
      row.title=col.title=inputLabel(i);
      rows.push(row);
      cols.push(col);
    }
    for(let i=0;i<n;i++) for(let j=i;j<n;j++){
      const [r,t]=draft.has(pairKey(j,i))?[j,i]:[i,j];
      const key=pairKey(r,t), type=pairType(r,t);
      if (mode==='已选' ? !draft.has(key) : mode ? type!==mode : i===j) continue;
      const b=place(document.createElement('button'),i,j);
      b.value=key;
      b.dataset.type=type;
      b.title=pairDetail(r,t);
      b.setAttribute('aria-label',pairLabel(r,t));
      const highlight=on=>{
        rows[i].classList.toggle('lit',on);
        cols[j].classList.toggle('lit',on);
        put('pairHint',on ? pairLabel(r,t)+'　'+b.title : hint);
      };
      b.onpointerenter=b.onfocus=()=>highlight(true);
      b.onpointerleave=b.onblur=()=>highlight(false);
      b.onclick=()=>{
        if(!draft.delete(key)) draft.add(key);
        if(mode==='已选') draw();
        else refresh();
      };
    }
    refresh();
  };
  $('pairFilter').onchange=draw;
  $('pairFilter').value='';
  $('pairClear').onclick=()=>{draft.clear();draw();};
  $('pairAll').onclick=()=>{for(const b of grid.querySelectorAll('button')) draft.add(b.value);refresh();};
  $('pairCancel').onclick=()=>$('pairsDialog').close();
  $('pairApply').onclick=()=>{$('pairsDialog').close();applyPairs([...draft],focusKey());};
  draw();
  $('pairsDialog').showModal();
};


let liveGeometry = null;
let sourceModelContext = null;
let sourceModelKey = '';
let sourceModelReadPending = false;
let recordingContext = null, recordingReadPending = false;
const recordingLabels = {PREPARING:'准备中',PREPARED:'已准备',SCHEDULED:'已预约，等待数据',
  RECORDING:'录制中',DRAINING:'封存中',STOPPING:'封存中',SEALED:'已封存',INCOMPLETE:'录制不完整',RECONCILE_REQUIRED:'待对账'};
function renderRecordingStatus() {
  const context = recordingContext;
  $('recording').classList.remove('bad', 'healthy');
  const details = $('recordingDetails');
  if (context?.receiver_session_id !== status?.observation_id) details.context = null;
  if (!context || context.availability === 'unavailable' || context.receiver_session_id !== status?.observation_id) {
    $('recording').classList.toggle('bad', !!context);
    put('recording', context ? '状态不可用' : '读取中');
    if (details) details.textContent = context ? '独立 mswriter 状态读取失败，等待刷新' : '正在读取独立 mswriter 状态';
    return;
  }
  const recording = context.recording;
  if (!recording) {
    put('recording', '尚未录制');
    if (details) details.textContent = '当前观测尚未发起录制';
    return;
  }
  const nodes = Object.entries(recording.node_results || {});
  const writing = nodes.some(([, value]) => value.state === 'RECORDING' && /^[1-9]\d*$/.test(String(value.rows_written)));
  const draining = nodes.some(([, value]) => ['DRAINING','STOPPING'].includes(value.state));
  const state = draining ? 'DRAINING' : writing ? 'RECORDING' : recording.state;
  $('recording').classList.toggle('healthy', state === 'RECORDING' || state === 'SEALED');
  $('recording').classList.toggle('bad', state === 'INCOMPLETE' || state === 'RECONCILE_REQUIRED');
  put('recording', recordingLabels[state] || state || '状态未确认');
  if (details && details.context !== context) {
    details.context = context;
    writerStatus(details, context, recordingLabels);
  }
}
const hideSpurs=$('hideSpurs');
hideSpurs.checked=localStorage.getItem('hideSpurs')==='1';
let spurKey='';
function fixedSpurs(){
  return catalog?.receiver_session_id && recordingContext?.receiver_session_id===catalog.receiver_session_id ? recordingContext.fixed_spurs||[] : [];
}
function masked(bin,i,j){
  return hideSpurs.checked && fixedSpurs().some(x=>x.bin===bin && (x.all||x.input===i||x.input===j||(x.pair?.[0]===Math.min(i,j)&&x.pair?.[1]===Math.max(i,j))));
}
function refreshMask(){
  const items=fixedSpurs(), key=JSON.stringify([hideSpurs.checked,items]);
  put('spurCount',items.length ? '杂散 '+items.length+' 项'+(items.some(x=>x.bin===selected.bin)?' · 当前频点有标记':''):'');
  $('spurCount').title=items.map(x=>'bin '+x.bin+' · '+(x.all?'全阵列':x.pair?.join('−')??'输入 '+x.input)).join('\n');
  if(key===spurKey)return;
  spurKey=key;peakHoldMap.science.clear();peakHoldMap.fast.clear();
  if(catalog){clearData();updateSubscription(true);}
}
hideSpurs.onchange=()=>{localStorage.setItem('hideSpurs',hideSpurs.checked?'1':'0');refreshMask();};
function filterSpurs(product){
  if(!product||!hideSpurs.checked||!fixedSpurs().length)return;
  for(const cell of product.matrix||[])if(masked(product.focus_bin,cell.i,cell.j)){cell.mean=null;cell.coherence=null;}
  for(const [k,bin] of (product.bins||[]).entries()){
    for(const t of product.traces||[])if(masked(bin,t.reference??product.reference,t.target)){
      for(const name of ['real','imag','phase','coherence','db'])if(Array.isArray(t[name]))t[name][k]=null;
    }
    for(const [i,values] of (product.auto_db||[]).entries())if(masked(bin,i,i))values[k]=null;
    for(const v of product.power||[])if(masked(bin,v.input,v.input))v.db[k]=null;
  }
}
async function refreshRecording() {
  if (recordingReadPending || document.hidden) return;
  recordingReadPending = true;
  try {
    const response = await fetch('/api/monitor/v1/recording', {cache:'no-store'});
    if (!response.ok) throw new Error('recording status unavailable');
    recordingContext = await response.json();refreshMask();
  } catch { recordingContext = {availability:'unavailable'}; }
  finally { recordingReadPending = false; renderRecordingStatus(); }
}
setInterval(() => { void refreshRecording(); }, 2500);
void refreshRecording();
async function refreshSourceModel() {
  if (sourceModelReadPending) return;
  sourceModelReadPending = true;
  try {
    const response = await fetch('/api/monitor/v1/source-model', { cache: 'no-store' });
    if (!response.ok) throw new Error('source model unavailable');
    const value = await response.json();
    const key = JSON.stringify([value.receiver_session_id, value.source_run_id, value.source_epoch, value.model?.revision_id, value.availability, value.source_state]);
    if (key !== sourceModelKey) {
      sourceModelKey = key; fringeSamples = []; fringeKey = ''; fringeAnchorIndex = 0;
    }
    sourceModelContext = value;
  } catch { sourceModelContext = null; sourceModelKey = ''; fringeSamples = []; fringeKey = ''; }
  finally { sourceModelReadPending = false; dirty = true; }
}
setInterval(() => { if (tab === 'observation' && !obsPreviewMode) void refreshSourceModel(); }, 3000);
let obsPreviewMode = false;
let obsPlaying = false;
let obsLastPlayTick = 0;
let obsTimeOffsetMin = 0;
let uvwSubTab = 'uv';
let lastObsState = null;
let obsSnapshotAnchorMs = null;
let fringeSamples = [];
let fringeKey = '';
let fringeAnchorIndex = 0;
let fringeZoomX = null;
const fringeZoomY = { signed: null, amp: null, phase: null };
let fringeDrag = null;
let fringeHoverTs = null;
const obsScene = new Observation3DScene($('obs3dCanvas'), () => { if (tab === 'observation') dirty = true; });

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
    if (id === 'profile') updateSubscription(!paused);
    if (id === 'frequencyUnit') {
      $('frequencyUnitF').value = $('frequencyUnit').value;
      zoom.spectrum = null; zoom.fastSpectrum = null; zoom.autos = null;
      applyAutoZoomRange(null);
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
    drawComparison();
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
  if (!el || el.dataset.palette === cmap) return;
  el.dataset.palette = cmap;
  el.classList.remove('inferno', 'viridis', 'teal', 'gray', 'coverage');
  if (cmap) el.classList.add(cmap);
}

const targetIds = () => selected.targets.split(',').map(Number).filter(n => Number.isInteger(n) && n >= 0);
let backgroundBusy = false;
let comparison = null;
const comparisonHidden = new Set();
const comparisonKeys = ['raw', 'background', 'corrected'];
const comparisonLabels = ['原始', '背景', '扣除后'];
let comparisonHover = null;

function drawComparison() {
  if (!comparison || !$('backgroundComparison').open || tab !== 'science') return;
  const { value, target } = comparison;
  const sign = selected.reference <= target ? -1 : 1;
  const span = Number($('comparisonSpan').value);
  let cells = value.cells;
  if (span && cells.length > span) {
    const index = cells.findIndex(c => c.bin === selected.bin);
    const start = Math.max(0, Math.min(index - span / 2, cells.length - span));
    cells = cells.slice(start,start + span);
  }
  const bins = cells.map(cell => cell.bin);
  const traces = metric => comparisonKeys.map((key, i) => ({
    ...series(bins, k => {
      if(masked(cells[k].bin,selected.reference,target))return null;
      const v = cells[k][key];
      return Array.isArray(v) && v.length === 2 && v.every(finite) ? metric(v) : null;
    }, i),
    key, color: ['#acbcd3', '#f8bf66', '#42d8d0'][i]
  }));
  const axes = { xlabel: freqUnit(), focusX: freqValue(selected.bin), hiddenSet: comparisonHidden };
  const amp = traces(v => amplitudeValue(Math.hypot(...v)));
  const angles = traces(v => phaseValue(phase(v[0], sign * v[1])));
  comparison.amp = amp;
  comparison.angles = angles;
  for (const [id, lines] of [['backgroundAmplitude', amp], ['backgroundPhase', angles]]) {
    const phaseAxis = id === 'backgroundPhase';
    plotGeoms[id] = line($(id), lines, {
      ...axes, hoverX: comparisonHover, phaseAxis, scatter: phaseAxis,
      ylabel: phaseAxis ? phaseUnit() : amplitudeUnit(),
      ...(phaseAxis ? {min: -phaseLimit(), max: phaseLimit(), phaseUnitRad: $('phaseUnit').value === 'rad'} : {})
    });
  }
}

$('comparisonSpan').onchange = () => {
  comparisonHover = null;
  drawComparison();
};
for (const button of document.querySelectorAll('[data-trace]')) {
  button.onclick = () => {
    const key = button.dataset.trace;
    if (comparisonHidden.has(key)) comparisonHidden.delete(key);
    else if (comparisonHidden.size < comparisonKeys.length - 1) comparisonHidden.add(key);
    button.setAttribute('aria-pressed', String(!comparisonHidden.has(key)));
    drawComparison();
  };
}
for (const id of ['backgroundAmplitude', 'backgroundPhase']) {
  const canvas = $(id);
  function closest(e) {
    const g = plotGeoms[id];
    if (!comparison?.amp || !g) return null;
    const {left, right, top, bottom} = g.plot;
    if (e.offsetX < left || e.offsetX > right || e.offsetY < top || e.offsetY > bottom) return null;
    const x = g.xmin + (e.offsetX - left) / (right - left) * (g.xmax - g.xmin);
    return comparison.amp[0].points.reduce((best, point) =>
      !best || Math.abs(point.x - x) < Math.abs(best.x - x) ? point : best, null);
  }
  canvas.onpointerleave = () => {
    comparisonHover = null;
    hideTooltip();
    drawComparison();
  };
  canvas.onpointermove = e => {
    const point = closest(e);
    if (!point) return canvas.onpointerleave();
    const index = comparison.amp[0].points.indexOf(point);
    const rows = comparisonKeys.map((key, i) => {
      if (comparisonHidden.has(key)) return '';
      const amp = comparison.amp[i].points[index].y;
      const angle = comparison.angles[i].points[index].y;
      const a = finite(amp) ? formatCompact(amp, 4) : '—';
      const p = finite(angle) ? angle.toFixed(3) + phaseUnit() : '—';
      return '<div class="tt-row"><span>' + comparisonLabels[i] + '</span><b>' + a + ' · ' + p + '</b></div>';
    });
    showTooltip(e.clientX, e.clientY, '<div class="tt-title">bin ' + Number(point.bin) + ' · ' + amplitudeUnit() + '</div>' + rows.join(''));
    if (comparisonHover !== point.x) {
      comparisonHover = point.x;
      requestAnimationFrame(drawComparison);
    }
  };
  canvas.onclick = e => {
    const point = closest(e);
    if (!point || paused || !ownedBins.has(point.bin)) return;
    $('bin').value = point.bin;
    choose();
  };
}

function resetComparison(message) {
  comparison = null;
  comparisonHover = null;
  put('backgroundStatus', message);
  if ($('backgroundComparison').open && tab === 'science') {
    line($('backgroundAmplitude'), []);
    line($('backgroundPhase'), []);
  }
}
async function refreshBackground() {
  if (backgroundBusy || paused || tab !== 'science' || !$('backgroundComparison').open || document.hidden || !catalog) return;
  const request = revision;
  backgroundBusy = true;
  try {
    const target = selected.spectrum_target ?? targetIds()[0];
    if (!Number.isInteger(target)) throw Error('请先选择频谱目标');
    const pair=[selected.reference,target].sort((a,b)=>a-b);
    const response=await fetch(`/api/monitor/v1/background?i=${pair[0]}&j=${pair[1]}&bin=${selected.bin}`,{cache:'no-store',signal:AbortSignal.timeout(2500)});
    const value=await response.json();
    if (request !== revision || paused || document.hidden) return;
    if (!response.ok || value.state==='UNAVAILABLE' || value.observation_id!==catalog?.observation_id || value.receiver_session_id!==catalog?.receiver_session_id) throw Error(value.error || '背景观测身份不符');
    if (value.pair?.[0]!==pair[0] || value.pair?.[1]!==pair[1]) throw Error('背景基线身份不符');
    const seen = new Set(value.cells?.map(c => c.bin));
    if (!seen.size || seen.size !== value.cells.length || seen.size !== catalog.raw_bins.length ||
        !catalog.raw_bins.every(bin => seen.has(bin))) {
      throw Error('背景快照频点不完整，无法逐点对照');
    }
    value.cells.sort((a,b) => freqValue(a.bin) - freqValue(b.bin));
    comparison = { value, target };
    const state = document.createElement('strong');
    state.textContent = (value.applied ? '已应用' : '候选 / 未启用') + ' · ' + value.state;
    state.className = value.applied ? 'healthy' : 'bad';
    const age = finite(value.age_seconds) ? value.age_seconds.toFixed(1) + ' s' : '—';
    const meta = document.createElement('span');
    meta.textContent = seen.size + ' 点 · 1× 原始分辨率 · 模板 ' + (value.template_id || '—') + ' · 年龄 ' + age;
    const window = document.createElement('span');
    window.textContent = 'sample0 [' + value.start_sample0 + ', ' + value.end_sample0 + ')';
    const model=recordingContext?.receiver_session_id===catalog.receiver_session_id && recordingContext.components?.find(c=>c.pair[0]===pair[0]&&c.pair[1]===pair[1]);
    const summary=model?model.modes.map(m=>m.delay_ns.toFixed(2)+' ns × '+m.weight.toFixed(3)+(m.passed?' 通过':' 未通过')).join(' / ')||'无可靠背景':'';
    $('backgroundStatus').replaceChildren(state, meta, window, summary);
    drawComparison();
  } catch (e) {
    if (request === revision && !paused) resetComparison(e.message);
  } finally { backgroundBusy = false; }
}
$('backgroundComparison').addEventListener('toggle', () => {
  if ($('backgroundComparison').open && choices.science !== 'comparison') {
    document.querySelector('[data-chart="comparison"]').click();
  }
  void refreshBackground();
});
setInterval(()=>{void refreshBackground();},1000);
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

function clearHistory(keepFalls) {
  Object.values(histories).forEach(h => h.clear());
  if (!keepFalls) {
    for (const kind of Object.keys(fallPanels)) clearFall(kind);
    waterfallBins.science = []; waterfallBins.fast = [];
    for (const name of ['fall', 'fastFall']) updateFallInfo(name, name === 'fall' ? falls.amplitudeWaterfall : falls.fastWaterfall);
  }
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

function clearData(keepFalls = false) {
  resetComparison('等待同窗快照');
  put('integrationTime', '');
  put('fastFocus', '—');
  put('fastPhaseInfo', '等待短窗产品');
  diagnostics($('fastContexts'), null, '—');
  lastContextPaint = 0;
  cancelBinRefine();
  refinedPeaks.clear();
  clearHistory(keepFalls);
  latestByView.clear();
  for (const id of ['phasor', 'fastPhasor', 'scienceFallOverlay', 'fastFallOverlay']) {
    const canvas = $(id);
    canvas.getContext('2d').clearRect(0, 0, canvas.width, canvas.height);
  }
  frame = null; lastScience = 0; lastFast = 0; renderedSpectrum = []; renderedFastSpectrum = [];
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
    ...(picking ? plotSelection() : { reference: 0, targets: '0' }),
    view: tab,
    chart: choices[tab] === 'comparison' ? 'trend' : choices[tab],
    revision,
    profile: $('profile').value,
    flow_control: true,
    paused: paused || document.hidden,
    details: $('models').open,
    split_bins: hideSpurs.checked ? [...new Set(fixedSpurs().map(x=>x.bin))] : undefined,
    data_source: $('scienceSource').value
  }));
}

function updateSubscription(wait = false) {
  revision++;
  pending = null;
  pendingSelection = wait;
  if (wait) notice('等待当前选择的产品');
  send();
}

$('scienceSource').addEventListener('change', () => {
  clearData();
  fringeSamples = []; fringeKey = '';
  put('scienceSourceStatus', $('scienceSource').value === 'bgcal_candidate' ? 'bgcal · 等待候选扣除（人工查看）' : $('scienceSource').value === 'bgcal' ? 'bgcal · 等待已验证扣除预览' : 'X 原始输出');
  updateSubscription(true);
});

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
  if (tab==='science') return renderPairs(wrap);
  const ids = targetIds();
  wrap.hidden = ids.length <= 1 || !['science','fengine'].includes(tab);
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
  if (cachedInputs.length === inputs?.length && inputs.every((v,i) =>
    ['id','board_id','board_input','antenna','polarization'].every(key => cachedInputs[i][key] === v[key]))) return;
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

function defaultMatrixLegend() {
  return '点击选择基线 · Shift+点击增减 · 相位为列减行';
}

function mergeObservationGeometry(incoming) {
  if (!incoming || typeof incoming !== 'object') return;
  liveGeometry = {
    ...(liveGeometry || {}),
    ...incoming,
    array: incoming.array || liveGeometry?.array || null,
    band_hz: incoming.band_hz || liveGeometry?.band_hz || null,
    time: incoming.time || liveGeometry?.time || null,
    receiver: incoming.receiver || liveGeometry?.receiver || null,
    source: incoming.source || liveGeometry?.source || null
  };
  if (tab === 'observation') dirty = true;
}

function syncObsBaselineSelectors(inputs) {
  const refSel = $('obsRefSelect'), tgtSel = $('obsTargetSelect');
  if (!refSel || !tgtSel) return;
  const list = inputs?.length ? inputs : (PREVIEW_PRESETS[$('prevPreset')?.value || 'ring8'].array.antennas.map((a, id) => ({ id, antenna: a.id, polarization: 'X' })));
  const opts = list.map((inp, idx) => new Option(`${idx}·${inp.antenna}${inp.polarization ? '/' + inp.polarization : ''}`, String(idx)));
  refSel.replaceChildren(...opts);
  tgtSel.replaceChildren(...list.map((inp, idx) => new Option(`${idx}·${inp.antenna}${inp.polarization ? '/' + inp.polarization : ''}`, String(idx))));
  const rVal = selected.reference < list.length ? selected.reference : 0;
  const tVal = selected.spectrum_target < list.length ? selected.spectrum_target : (list.length > 1 ? 1 : 0);
  refSel.value = String(rVal);
  tgtSel.value = String(tVal);
}

function configure(c) {
  if (!c?.inputs?.length || !c.raw_bins?.length) return;
  const key = JSON.stringify([c.observation_id, c.receiver_session_id, c.source_session_id, c.context_hash, c.sky_time?.mapping_id, c.raw_sample0_offsets, c.inputs, c.raw_bins]);
  catalog = c;
  const clusterLink = document.getElementById('clusterLink');
  clusterLink.hidden = true;
  if (c.hub_base_url && c.observation_id) {
    const url = new URL('/', c.hub_base_url);
    if (url.protocol === 'http:' || url.protocol === 'https:') {
      url.port = '8081';
      url.searchParams.set('run', c.observation_id);
      clusterLink.href = url.href;
      clusterLink.hidden = false;
    }
  }
  if (c.observation_geometry || c.array) {
    mergeObservationGeometry({
      ...(c.observation_geometry || {}),
      array: c.observation_geometry?.array || c.array,
      band_hz: c.observation_geometry?.band_hz || c.band_hz
    });
  }
  if (key === identity) return;
  identity = key; catalogGeneration++; invalidated = false; localCoalesced = 0;
  autoZoomRange = null;
  $('pairsDialog').close();
  baselines=baselines.filter(k=>endpoints(k).every(i=>i<c.inputs.length));
  fastSelection=null; scienceFocus=null;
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
  syncObsBaselineSelectors(c.inputs);
  matrixAxes(c.inputs.length);

  renderTargetChips();
  updateFrequency();
  put('skyTime', c.sky_time?.mapping_id ? `UTC · 系统授时 + PPS · ${c.sky_time.mapping_id}` : c.time_kind === 'relative' ? '仅相对采样时间 · 无 UTC 映射' : '无实测 UTC 映射');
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

function fringeIdentity(reference, target, bin, mode, receiverRevision, science) {
  return JSON.stringify([catalogGeneration, obsPreviewMode, reference, target, bin, mode, receiverRevision ?? '',
    sourceModelKey, science?.data_source || 'raw', science?.template_id || '', !!science?.calibration_preview]);
}

function accept(value) {
  if (paused || document.hidden || tab === 'overview' || !catalog || value.revision !== revision) return;
  const s = value.science, f = value.fast;
  filterSpurs(s);filterSpurs(f);
  if (s && tab !== 'fengine') {
    const incoming = s.data_source === 'bgcal' ? (s.calibration_preview ? 'bgcal_candidate' : 'bgcal') : 'raw';
    if (incoming !== $('scienceSource').value) return;
  }
  if (s && (s.reference !== selected.reference || s.focus_bin !== selected.bin || (s.targets && s.targets.join(',') !== plotSelection().targets))) return;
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
      const peakKey = `${catalogGeneration}|${selected.reference}|${selected.spectrum_target}|${refineState.targetStart}-${refineState.targetEnd}`;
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
  latestByView.set(tab, {frame, lastScience, lastFast});
  const productIdentity = [catalogGeneration, baselines.join(), selected.reference, selected.targets, selected.spectrum_target,
    selected.from, selected.to, s?.data_source || 'raw', s?.template_id || '', s?.duration_ms].join('|');
  const key = productIdentity + '|' + selected.bin;

  if (scienceFresh && s.sequence !== scienceSequence) {
    if (tab === 'science' && scienceSequence && $('profile').value === 'high' && BigInt(s.sequence) > BigInt(scienceSequence) + 1n) {
      localCoalesced += Number(BigInt(s.sequence) - BigInt(scienceSequence) - 1n);
    }
    scienceSequence = s.sequence;
    meters.science++;
    if (!obsPreviewMode && s.matrix?.length) {
      const refIdx = selected.reference ?? 0;
      const tgtIdx = selected.spectrum_target ?? targetIds()[0] ?? (refIdx === 0 ? 1 : 0);
      const cell = s.matrix.find(p => matching(p, refIdx, tgtIdx));
      if (cell?.mean && finite(cell.mean[0]) && finite(cell.mean[1])) {
        const re = cell.mean[0];
        const im = cell.mean[1] * (tgtIdx > refIdx ? -1 : 1);
        const ph = phase(re, im);
        const amp = Math.hypot(re, im);
        if (finite(ph) && finite(amp)) {
          const modeNow = liveGeometry?.receiver ? normalizeObservationMode(liveGeometry.receiver) : 'tracking';
          const fKey = fringeIdentity(refIdx, tgtIdx, s.focus_bin, modeNow, liveGeometry?.receiver?.revision_id, s);
          if (fKey !== fringeKey) {
            fringeSamples = [];
            fringeKey = fKey;
            fringeAnchorIndex = 0;
            fringeZoomX = null;
          }
          if (fringeSamples.at(-1)?.sequence !== s.sequence) {
            let midSample0 = s.end_sample0 || s.start_sample0;
            if (s.start_sample0 && s.end_sample0) {
              try {
                midSample0 = String((BigInt(s.start_sample0) + BigInt(s.end_sample0)) / 2n);
              } catch {}
            }
            const tInfo = midSample0 ? sample0ToUtcMs(midSample0, catalog, liveGeometry) : null;
            if (tInfo) fringeSamples.push({
              sequence: s.sequence,
              utcMs: tInfo.utcMs,
              re,
              im,
              amp,
              phaseDeg: ph,
              coherence: cell.coherence
            });
            if (fringeSamples.length > 3600) {
              fringeSamples.shift();
              if (fringeAnchorIndex > 0) fringeAnchorIndex--;
            }
          }
        }
      }
    }
    if (tab === 'science') {
      const cells = baselines.map(k=>{const [r,t]=endpoints(k);return cellFor(t,r);}).filter(Boolean);
      histories.science.push({ start_sample0: s.start_sample0, end_sample0: s.end_sample0,
        model_key: s.model_key, contexts: s.contexts, matrix: cells }, key);
      if (choices.science === 'waterfall') feedFalls('science',s,productIdentity);
    }
  }
  if (fastFresh && f.sequence !== fastSequence) {
    fastSequence = f.sequence;
    meters.fast++;
    histories.fast.push({ start_sample0: f.start_sample0, end_sample0: f.end_sample0, phases: f.phases }, key);
    if (tab === 'fengine' && choices.fengine === 'fastWaterfall') {
      feedFalls('fast',f,catalogGeneration + '|' + selected.reference);
    }
  }
  const profile = value.profile || $('profile').value;
  put('displayMode', profile === 'low' ? ($('profile').value === 'auto' ? '自动 · 低带宽' : '低带宽') : profile === 'high' ? '高刷' : '自动');
  if (tab === 'observation') {
    const obsHz = profile === 'high' ? 5 : profile === 'low' ? 1 : 2;
    connection(liveGeometry?.array ? '实时观测几何' : '实时显示');
    notice(`${obsHz} Hz 状态与矩阵驱动 · 3D、UVW 与条纹预测对比实时计算`);
  } else {
    connection('实时显示');
    notice(tab === 'fengine' && choices.fengine === 'autos' ? 'X 科学积分 · 输入自功率' : s?.calibration_preview ? '人工查看 · 候选模板未应用' : value.limited ? '带宽受限 · 聚焦读数优先' : profile === 'low' ? '低带宽 · 图表抽样更新' : s?.data_source === 'bgcal' ? '已验证扣除预览 · 同窗复均值' : 'F 输出 SPEC · ' + (tab === 'fengine' ? '短窗抽样' : 'X 科学积分'));
  }
  dirty = true;
}

function compactBoards(boards) {
  const key = boards?.length ? Math.floor(Date.now() / 1000) : $('profile').value;
  if (key === boardsKey) return;
  boardsKey = key;
  const items = (boards || []).map(board => {
    const cache = board.cache?.result || board.cache || {};
    const age = cache.watchdog_updated_at_unix_ms ? Math.max(0, Date.now() - Number(cache.watchdog_updated_at_unix_ms)) / 1000 : null;
    const row = document.createElement('div');
    row.className = 'board';
    row.title = '查看板卡缓存明细';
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

function counters(id, rows) {
  const box = $(id);
  if (box.childElementCount !== rows.length * 2) {
    box.replaceChildren();
    for (const [label] of rows) {
      const name = document.createElement('span');
      name.textContent = label;
      box.append(name, document.createElement('b'));
    }
  }
  rows.forEach(([label, value, alarm], i) => {
    if (box.children[2*i].textContent !== label) box.children[2*i].textContent = label;
    const field = box.children[2*i+1];
    const text = String(value ?? '—');
    if (field.textContent !== text) field.textContent = text;
    field.classList.toggle('bad', !!alarm && Number(value) > 0);
  });
}

function health(value) {
  const prior = status?.observation_id;
  status = value.backend;
  lastStatus = performance.now();
  publishIdentity(status);
  if (status?.observation_geometry) mergeObservationGeometry(status.observation_geometry);
  const state = status?.state || '—';
  const labels = { MATCHED: '模型匹配', WAITING: '待首包', STALE: '数据过期', INVALID: '补偿标志异常', FAULT: '接收故障', IDLE: '未接收' };
  const models = {};
  for (const [board, model] of Object.entries(status?.model_status || {})) {
    models['板卡 ' + board + ' · ' + (labels[model.state] || model.state)] = {
      'X 已批至': model.approved?.receiver?.valid_until_sample0, 'F 已加载至': model.loaded?.valid_until_sample0,
      segment_id: model.actual?.segment_id, revision_id: model.actual?.revision_id,
      correction_flags: model.actual?.correction_flags, age_ms: model.age_ms
    };
  }
  diagnostics($('modelStatus'), models);
  if (prior && catalog?.observation_id === prior && status?.observation_id && status.observation_id !== prior) {
    catalog = null;
    liveGeometry = status?.observation_geometry || null;
    obsSnapshotAnchorMs = null;
    identity = '';
    clearData();
    updateSubscription(!paused && tab !== 'overview' && tab !== 'observation');
    if (tab === 'overview') readDetails();
    if (tab === 'observation') refreshObservationDetails();
  }
  put('state', state);
  $('state').classList.toggle('healthy', state === 'RECEIVING' && !!status.valid_data);
  put('receiveState', state === 'RECEIVING' ? '接收中' : state);
  renderRecordingStatus();
  put('blocks', status?.owned_blocks?.join(', ') || (finite(status?.block_count) ? status.block_count + ' 频块' : '—'));
  const counts = receiveCounters(status);
  const integrity = status?.receive_integrity;
  const verbs = integrity?.rx_backend === 'verbs_raw' || status?.receive_startup?.some(r => r.rx_backend === 'verbs_raw');
  const minimum = integrity?.rolling_minimum;
  const lossLabel = verbs ? '滚动最低覆盖率' : '内核丢弃';
  const lossValue = verbs ? (finite(minimum) ? (minimum*100).toFixed(5)+'%' : '—') : counts.kernel;
  put('kernelLabel', lossLabel);
  put('kernel', lossValue ?? '—');
  put('ring', counts.ring ?? '—');
  $('kernel').classList.toggle('bad', verbs ? finite(minimum) && minimum < 1 : Number(counts.kernel)>0);
  $('ring').classList.toggle('bad', Number(counts.ring)>0);
  $('receiveState').classList.toggle('healthy', state === 'RECEIVING' && !!status.valid_data);
  counters('receiveLoss', [['接收包数', counts.received], [lossLabel, lossValue, !verbs], ['用户环丢弃', counts.ring, true], ['异常包隔离', integrity?.anomalies?.total, true]]);
  const flaggedBoards = Object.keys(integrity?.first_numeric_exclusion ?? {});
  put('pfbHistory', flaggedBoards.length
    ? `F${flaggedBoards.join('、F')} 检测到数值饱和，已逐谱剔除受影响的输入`
    : '');
  put('integrity', `重复 / 迟到 ${counts.duplicates ?? '—'} · 隔离 ${counts.quarantined ?? '—'} · 预声明预滚动 ${counts.preroll ?? '—'}`);
  const display = status?.display;
  counters('displayLoss', [['产品丢弃', display?.dropped_products, true], ['预览包丢弃', display?.dropped_packets, true]]);
  put('drops', `浏览器合并 ${localCoalesced} · 传输失败 ${value.transport_failures ?? 0}`);
  if (!status?.valid_data || state !== 'RECEIVING') {
    if (!paused && !invalidated) { clearData(); invalidated = true; }
    connection(state, true);
    notice('当前无实时产品', true);
  } else if (tab === 'overview') {
    connection('状态已连接');
    notice('节点状态每秒更新');
  } else if (tab === 'observation') {
    connection(liveGeometry?.array ? '实时观测几何' : '状态已连接');
    notice(liveGeometry?.array ? '1 Hz 状态驱动 · 3D 与 UVW 实时计算' : '后端未上报几何 · 可使用演练预览');
  }
  if (tab === 'fengine') {
    compactBoards(value.boards);
    if ($('boardDetails').open) {
      if (value.boards?.length) diagnostics($('boardDetailsData'), value.boards);
      else void readDetails();
    }
  }
  if (tab === 'overview') {
    nodePerformance.observe(status?.observation_id);
    renderRawQueues(status);
    if ($('nodeDetails').open || $('networkDetails').open || $('inputDetails').open) void readDetails();
  }
  if (tab === 'observation') dirty = true;
}

async function refreshObservationDetails() {
  void refreshSourceModel();
  try {
    const [stRes, catRes] = await Promise.all([
      fetch('/api/monitor/v1/status', { cache: 'no-store' }),
      fetch('/api/monitor/v1/catalog', { cache: 'no-store' })
    ]);
    if (stRes.ok) {
      const stVal = await stRes.json();
      if (stVal.backend) {
        status = stVal.backend;
        lastStatus = performance.now();
        publishIdentity(status);
        if (status.observation_geometry) mergeObservationGeometry(status.observation_geometry);
      }
    }
    if (catRes.ok) {
      const catVal = await catRes.json();
      if (catVal.observation_geometry || catVal.array) {
        mergeObservationGeometry({
          ...(catVal.observation_geometry || {}),
          array: catVal.observation_geometry?.array || catVal.array,
          band_hz: catVal.observation_geometry?.band_hz || catVal.band_hz
        });
      }
      if (catVal.inputs?.length) {
        if (!catalog) catalog = catVal;
        syncObsBaselineSelectors(catVal.inputs);
      }
    }
  } catch {}
  if (!catalog?.inputs?.length) syncObsBaselineSelectors(null);
  dirty = true;
}

let readingDetails = false;
async function readDetails() {
  if (readingDetails || document.hidden) return;
  readingDetails = true;
  try {
    const response = await fetch('/api/monitor/v1/status', { cache: 'no-store' });
    if (!response.ok) throw Error();
    const value = await response.json();
    if (value.backend?.observation_id && status?.observation_id && value.backend.observation_id !== status.observation_id) return;
    if ($('boardDetails').open) diagnostics($('boardDetailsData'), value.boards);
    if (tab !== 'overview') return;
    if (value.backend?.inputs?.length) populateInputs(value.backend.inputs);
    if (value.backend?.owned_blocks?.length) put('blocks', value.backend.owned_blocks.join(', '));
    if ($('nodeDetails').open) diagnostics($('details'), value);
    if ($('networkDetails').open) diagnostics($('networkSummary'), value.network, '暂无网口统计');
  } catch {
    for (const id of ['boardDetailsData', 'details', 'networkSummary']) diagnostics($(id), null, '诊断详情暂不可用');
    notice('诊断详情暂不可用', true);
  }
  finally { readingDetails = false; }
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
      else if (value.type === 'unavailable') {
        if (value.data_source?.startsWith('bgcal') && value.data_source === $('scienceSource').value) {
          clearData();
          put('scienceSourceStatus', 'bgcal · 不可用');
        }
        notice(value.message, true);
      }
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
  put('flags', science.data_source === 'bgcal' && !cell?.mean ? cell?.quality || '本基线未覆盖' : cell?.flags ?? '—');
  if (science.data_source === 'bgcal') {
    $('sourceField').title = science.template_id || '无模板';
    put('scienceSourceStatus', `bgcal · ${science.calibration_preview ? `候选扣除 / 人工查看 · ${science.calibration_state} · ` : ''}${cell?.mean ? cell.quality === 'AUTO_POWER' ? '自功率（未扣除）' : cell.quality==='MANUAL_KEEP'?'人工保留 · 原始值':cell.quality==='FIXED_SPUR'?'已确认杂散 · 原始值':cell.quality==='NO_RELIABLE_BACKGROUND'?'无可靠背景 · 原始值':science.calibration_preview ? '候选信号' : '扣除预览' : '本基线未覆盖'}`);
  } else if (tab === 'science') put('scienceSourceStatus', 'X 原始输出');
  const endTime = sample0ToUtcMs(science.end_sample0, catalog, null);
  const stamp = endTime?.source === 'sky_time' ? ' · UTC ' + new Date(endTime.utcMs).toISOString() : '';
  put('window', `[${science.start_sample0}, ${science.end_sample0})${stamp}`);
  put('integration', `${science.duration_ms?.toFixed(6) ?? '—'} ms · ${science.integration_spectra ?? science.expected_spectra ?? '—'} 谱`);
  put('integrationTime', finite(science.duration_ms) ? ' · 积分 ' + Number(science.duration_ms.toFixed(6)) + ' ms' : '');
  put('legend', pairLabel(...endpoints(focusKey())));
  put('readoutPair', pairLabel(...endpoints(focusKey())));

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
  let cohLo = Infinity, cohHi = -Infinity;
  for (const p of science.matrix) {
    if (p.i === p.j) continue;
    if (mode === 'coherence' && finite(p.coherence)) {
      if (p.coherence < cohLo) cohLo = p.coherence;
      if (p.coherence > cohHi) cohHi = p.coherence;
    }
    for (const [reference, target] of [[p.i, p.j], [p.j, p.i]]) {
      if (reference < 0 || reference >= n || target < 0 || target >= n) continue;
      cells[reference][target] = mode === 'phase' ? oriented(p, reference, target) : mode === 'coherence' ? p.coherence : quality(p, science.expected_spectra);
    }
  }
  const range = mode === 'phase'
    ? null
    : mode === 'coherence'
      ? (finite(cohLo) && finite(cohHi) && cohHi - cohLo > 1e-9 ? [cohLo, cohHi] : [0, 1])
      : [0, 1];
  const drawn = matrix.draw(cells, mode === 'phase' ? 'phase' : 'coverage', range);
  $('matrix')._matrixState = {
    mode,
    n,
    diagonalIgnored: true,
    diagNull: Array.from({ length: n }, (_, idx) => cells[idx][idx] === null).every(Boolean),
    range: mode === 'phase' ? [-180, 180] : [drawn.min, drawn.max]
  };
  $('matrixColor').classList.toggle('coverage', mode !== 'phase');
  put('matrixScaleMin', mode === 'phase' ? phaseText(-180) : coherenceText(drawn.min));
  put('matrixScaleMax', mode === 'phase' ? phaseText(180) : coherenceText(drawn.max));
  const outline = $('matrixSelection');
  outline.hidden = false;
  outline.style.cssText = `left:${100 * selected.spectrum_target / n}%;top:${100 * selected.reference / n}%;width:${100 / n}%;height:${100 / n}%`;


  const marksWrap = $('matrixTargets');
  const marksKey = [baselines.join(), selected.reference, selected.targets, selected.spectrum_target, n].join('|');
  if (marksWrap && marksWrap.dataset.key !== marksKey) {
    marksWrap.dataset.key = marksKey;
    const others = baselines.filter(k => k!==focusKey());
    marksWrap.replaceChildren(...others.map(key => {
      const [r,t]=endpoints(key);
      const m = document.createElement('span');
      m.className = 'matrix-target-mark';
      m.style.cssText = `left:${100 * t / n}%;top:${100 * r / n}%;width:${100 / n}%;height:${100 / n}%`;
      return m;
    }));
  }

  const means = baselines.map((key,i) => {
    const [r,t]=endpoints(key), cell=cellFor(t,r);
    return cell?.mean ? { ...cell, target:i, label:t+'−'+r, mean:[cell.mean[0],cell.mean[1]*(t>r?-1:1)] } : null;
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
  const key = keyName + '|' + items.map(s => s.key + ':' + s.label).join('|');
  if (wrap.dataset.key === key) return;
  wrap.dataset.key = key;
  if (!items.length) { wrap.replaceChildren(); return; }
  if (items.every(item => hiddenSet.has(item.key))) hiddenSet.delete(items[0].key);
  // The event handlers only need the names, never the complete point arrays.
  items = items.map(({ key, label, color }) => ({ key, label, color }));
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
      btn.classList.toggle('hidden-series', hiddenSet.has(item.key));
      dirty = true;
    };
    btn.onpointerenter = () => { highlightSeries[keyName] = item.key; dirty = true; };
    btn.onpointerleave = () => { highlightSeries[keyName] = null; dirty = true; };
    return btn;
  }));
}

let groupCache;
function scienceBinGrouping(science) {
  if (science?.data_source === 'bgcal' || !catalog?.raw_bins?.length) {
    return { baseWidth: 1, rawCount: science?.bins?.length || 0 };
  }
  const key = [catalogGeneration, selected.from, selected.to].join('|');
  if (key !== groupCache?.key) {
    groupCache = { key, ...spectrumGroups(catalog.raw_bins, selected.from, selected.to) };
  }
  if ((science?.bins?.length || 0) >= groupCache.rawCount) {
    return { baseWidth: 1, rawCount: groupCache.rawCount };
  }
  return groupCache;
}

function spectrum(science) {
  const traces = science.traces || [], bins = science.bins || [];
  const { baseWidth, rawCount, groups } = scienceBinGrouping(science);
  const badge = $('downsampleBadge');
  if (badge) {
    badge.hidden = false;
    if (science.data_source === 'bgcal') {
      badge.className = 'downsample-badge';
      badge.textContent = `${science.spectrum_stride || 1}× 抽样 · bgcal${science.calibration_preview ? ' 候选' : ''}`;
      badge.title = '逐 bin 校正结果按频点抽样显示；放大到局部范围可查看 1× 分辨率';
    } else if (baseWidth > 1) {
      badge.className = 'downsample-badge';
      badge.textContent = `${baseWidth}× 合并`;
      badge.title = `当前订阅范围共 ${rawCount} 个原始 bin，后端每 ${baseWidth} 个相邻 bin 合并显示；拖拽框选或滚轮放大自动切换 1× 源分辨率`;
    } else if (autoZoomRange || selected.from !== undefined) {
      badge.className = 'downsample-badge native';
      badge.textContent = `1× 源分辨率 · ${rawCount} bin`;
      badge.title = `已锁定局部区间 ${rawCount} 个原始 bin 的 1× 源分辨率显示（无带宽开销）`;
    } else {
      badge.className = 'downsample-badge native';
      badge.textContent = `1× 源分辨率`;
      badge.title = `当前全部 ${rawCount} 个原始 bin 均以 1× 源分辨率显示`;
    }
    if (science.transport_stride > 1) badge.textContent += ' · 传输抽样 ×' + science.transport_stride;
  }

  const amp = traces.map((trace, tIdx) => {
    const s = series(bins, k => finite(trace.real[k]) && finite(trace.imag[k]) ? amplitudeValue(Math.hypot(trace.real[k], trace.imag[k])) : null, trace.target);
    if (tIdx === 0) {
      const binToIndex = new Map(bins.map((b, idx) => [b, idx]));
      for (const p of s.points) {
        const bounds = groups?.get(p.bin) || { start: p.bin, end: p.bin };
        p.binStart = bounds.start;
        p.binEnd = bounds.end;
        const k = binToIndex.get(p.bin);
        p.linAmp = k !== undefined && finite(trace.real[k]) && finite(trace.imag[k]) ? Math.hypot(trace.real[k], trace.imag[k]) : null;
      }
    }
    return s;
  });
  const angle = traces.map(trace => series(bins, k => phaseValue(phase(trace.real[k], trace.imag[k])), trace.target));
  if (amp.length === 1) {
    amp[0].color = '#48ddc8';
    angle[0].color = '#8da9ff';
  }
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
  if (rawPeak && baseWidth > 1) {
    const peakBucketPt = renderedSpectrum.find(p => p.bin === rawPeak.bin);
    const bStart = peakBucketPt?.binStart ?? rawPeak.bin;
    const bEnd = peakBucketPt?.binEnd ?? rawPeak.bin;
    const peakKey = `${catalogGeneration}|${selected.reference}|${selected.spectrum_target}|${bStart}-${bEnd}`;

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
    scatter: true,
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
  const binLabel = point && point.binStart !== undefined && point.binEnd !== point.binStart
    ? `合并 bin ${point.binStart}–${point.binEnd}`
    : `bin ${inspectBin}`;
  put('cursor', point ? `${binLabel} · ${point.y?.toPrecision(4) ?? '—'} ${amplitudeUnit()} · ${phasePoint?.y?.toFixed(3) ?? '—'} ${phaseUnit()}` : '—');
}

function sciencePlot(science) {
  const key = [$('matrixMode').value, $('phaseUnit').value, $('coherenceUnit').value,
    $('frequencyUnit').value, $('phasorPanel').open, $('matrix').clientWidth].join('|');
  if (sciencePlot.previous !== science || sciencePlot.key !== key) {
    readout(science);
    matrixPaint(science);
    sciencePlot.previous = science;
    sciencePlot.key = key;
  }
  switch (choices.science) {
    case 'spectrum':
      spectrum(science);
      break;
    case 'trend': {
      const factor = timeFactor();
      const unwrapped = $('unwrap').checked;
      const trendSeries = baselines.map((key,i) => {
        const [r,t]=endpoints(key);
        return {key,label:pairLabel(r,t),color:colors[i%colors.length],
          points:trend(histories.science.rows,r,t,selected.bin,unwrapped).map(p=>({...p,x:p.x*factor,y:phaseValue(p.y)}))};
      });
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
      const primary = trendSeries.find(s => s.key === focusKey()) || trendSeries[0];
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
    case 'waterfall':
      drawFalls('science', science);
      break;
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

let lastContextPaint = 0;
function fPlot(science, fast) {
  if (fast) {
    put('fastFocus', (frequency(fast.focus_bin, catalog, fast.reference) / 1e6).toFixed(5) + ' MHz · bin ' + fast.focus_bin);
    put('fastWindow', `sample0 [${fast.start_sample0}, ${fast.end_sample0})`);
    const count = fast.phases?.find(p => p.target === selected.spectrum_target)?.count;
    put('fastPhaseInfo', `共同有效谱 ${count ?? '—'} / ${fast.window_spectra ?? '—'} · 目标 − 参考`);
    if ($('models').open && (!lastContextPaint || performance.now() - lastContextPaint >= 950)) {
      diagnostics($('fastContexts'), fast.contexts, '等待模型详情 · 低带宽档仅送聚焦数据');
      lastContextPaint = fast.contexts ? performance.now() : 0;
    }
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
    case 'fastWaterfall':
      drawFalls('fast');
      break;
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

  if ($('fastPhasor').offsetParent) phasor($('fastPhasor'), fast?.phases || []);
  table(fast, science);

  if (fPlot.coverageProduct === science && coverageKey) return;
  fPlot.coverageProduct = science;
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

function resolveObservationContext() {
  const hasLiveArray = Boolean(liveGeometry?.array?.antennas?.length);
  if (obsPreviewMode) {
    const presetKey = $('prevPreset')?.value || 'ring8';
    const preset = PREVIEW_PRESETS[presetKey] || PREVIEW_PRESETS.ring8;
    const array = structuredClone(preset.array);
    const lon = Number($('prevSiteLon')?.value);
    const lat = Number($('prevSiteLat')?.value);
    if (Number.isFinite(lon)) array.origin.longitude_deg = lon;
    if (Number.isFinite(lat)) array.origin.latitude_deg = lat;
    const mode = $('prevMode')?.value || 'tracking';
    const srcRa = Number($('prevSrcRa')?.value ?? 180);
    const srcDec = Number($('prevSrcDec')?.value ?? 30);
    const dcRa = Number($('prevDcRa')?.value ?? 180);
    const dcDec = Number($('prevDcDec')?.value ?? 30);
    const azVal = Number($('prevAz')?.value ?? 15);
    const elVal = Number($('prevEl')?.value ?? 10);
    const nowMs = Date.now();
    const sourceSpec = mode === 'ephemeris'
      ? { frame: 'icrs', ra_deg: srcRa, dec_deg: srcDec, ra_rate_deg_per_hour: 4.5, dec_rate_deg_per_hour: -1.8, epoch_utc_ms: nowMs }
      : { frame: 'icrs', ra_deg: srcRa, dec_deg: srcDec };
    let delayCenterSpec = { frame: 'icrs', ra_deg: dcRa, dec_deg: dcDec };
    if (mode === 'fixed_azel') delayCenterSpec = { frame: 'altaz', az_deg: azVal, el_deg: elVal };
    else if (mode === 'ephemeris') delayCenterSpec = sourceSpec;
    if (obsSnapshotAnchorMs === null) obsSnapshotAnchorMs = nowMs;
    const manualChannels = mode === 'manual'
      ? array.antennas.map((a, idx) => ({ antenna: a.id, delay_ns: Math.round((idx - array.antennas.length / 2) * 14 * 10) / 10 }))
      : null;
    const inputs = array.antennas.map((a, id) => ({ id, board_id: id < 8 ? 1 : 2, board_input: id % 8, antenna: a.id, polarization: 'X' }));
    return {
      isLive: false,
      sourceLabel: '本地演练预览 (非实时)',
      array,
      inputs,
      site: array.origin,
      bandHz: preset.band_hz,
      centerHz: catalog?.center_hz || status?.center_hz || 200e6,
      mode,
      sourceSpec,
      receiverSpec: delayCenterSpec,
      delayCenterSpec,
      anchorUtcMs: obsSnapshotAnchorMs,
      manualChannels,
      offsetAzDeg: mode === 'offset_tracking' ? azVal : 0,
      offsetElDeg: mode === 'offset_tracking' ? elVal : 0,
      baseUtcMs: nowMs,
      clockLabel: '墙钟演练时间'
    };
  }

  if (!hasLiveArray || !catalog?.observation_id || catalog.observation_id !== status?.observation_id)
    return { unavailable: '等待当前观测的阵列几何和接收状态' };
  const array = liveGeometry.array;
  const receiver = liveGeometry.receiver || {};
  const modelContext = sourceModelContext?.receiver_session_id === catalog?.receiver_session_id ? sourceModelContext : null;
  const source = modelContext?.model || {};
  const sourceUsable = modelContext?.array_revision_matches !== false && modelContext?.availability !== 'unavailable';
  const modelMessage = !modelContext?.source_run_id ? '未关联预期源模型' : !sourceUsable ? '预期源模型不可用于当前阵列' :
    `预期源模型 · ${modelContext.source_state || '状态待确认'}${modelContext.availability === 'retired' ? ' · 已停用' : ''}${modelContext.pending_revision || (modelContext.revision_status?.revision_id && modelContext.revision_status.revision_id !== source.revision_id) ? ' · 修改待生效' : ''}`;
  const mode = normalizeObservationMode(receiver);
  const sample0 = status?.latest_sample0 || frame?.science?.end_sample0 || null;
  const timeInfo = sample0ToUtcMs(sample0, catalog, liveGeometry);
  if (!timeInfo) return { unavailable: '缺少当前观测的 UTC 映射，暂停天空轨迹和条纹预测。原始可见度仍可在科学视图查看。' };
  const baseUtcMs = timeInfo.utcMs;
  const anchorCatalog = catalog?.observation_id === status?.observation_id ? catalog : null;
  const anchorUtcMs = mode === 'snapshot' ? snapshotAnchorUtcMs(anchorCatalog, liveGeometry) : null;
  const sourceSpec = sourceUsable ? source.target || null : null;
  let sourceTimeOffsetMs = 0;
  if (source.sky_utc_unix_ns && source.sampled_at) {
    const skySampleMs = Number(BigInt(source.sky_utc_unix_ns) / 1000000n);
    sourceTimeOffsetMs = skySampleMs - (modelContext?.source_state === 'SOURCE_RUNNING' ? Date.parse(source.sampled_at) : baseUtcMs);
  }
  const receiverSpec = receiver.target || null;
  const delayCenterSpec = receiver.delay_center || null;
  const manualChannels = receiver.qualification_step?.channels || null;
  const inputs = catalog?.inputs?.length ? catalog.inputs : (status?.inputs || []);
  const liveActive = status?.state === 'RECEIVING' || Boolean(status?.valid_data);
  const clockLabel = timeInfo.qualified ? '硬件已标定 UTC' : timeInfo.source === 'sky_time' ? 'UTC · 系统授时 + PPS，未独立标定 TAI' : timeInfo.source === 'tai_anchor' ? 'TAI 参考' : '仿真时间';

  return {
    isLive: liveActive,
    sourceLabel: `${liveActive ? '实时遥测' : '合同几何'} · ${modelMessage}`,
    sourceTimeOffsetMs,
    sourceModel: modelContext,
    sourceModelRunning: modelContext?.source_state === 'SOURCE_RUNNING',
    array,
    inputs,
    site: array.origin,
    bandHz: liveGeometry.band_hz || catalog?.band_hz || null,
    centerHz: catalog?.center_hz || status?.center_hz || 200e6,
    mode,
    sourceSpec,
    receiverSpec,
    delayCenterSpec,
    receiverRevision: receiver.revision_id,
    anchorUtcMs,
    manualChannels,
    offsetAzDeg: Number(receiver.delay_center?.offset_az_deg ?? 0),
    offsetElDeg: Number(receiver.delay_center?.offset_el_deg ?? 0),
    baseUtcMs,
    clockLabel
  };
}

function fmtUtcShort(ms) {
  if (!finite(ms)) return '—';
  return new Date(ms).toISOString().replace('T', ' ').slice(0, 19) + 'Z';
}

function fmtDeg(v, digits = 2) {
  return finite(v) ? v.toFixed(digits) + '°' : '—';
}

function observationPlot() {
  if (!$('obs3dCanvas') || !$('uvwCanvas')) return false;
  const ctxInfo = resolveObservationContext();
  const grid = document.querySelector('.obs-grid');
  if (grid) grid.style.display = ctxInfo.unavailable ? 'none' : '';
  if (ctxInfo.unavailable) {
    put('obsSourceBadge', '等待观测数据');
    $('obsSourceBadge')?.classList.remove('live', 'preview');
    put('obsModeBadge', '—');
    put('obsNoticeBanner', ctxInfo.unavailable);
    $('obsNoticeBanner').hidden = false;
    return false;
  }
  const spanHours = Number($('obsSpan')?.value || 6);
  const halfHours = spanHours / 2;
  const slider = $('obsTimeSlider');
  if (slider) {
    const maxMin = Math.round(halfHours * 60);
    if (Number(slider.max) !== maxMin) {
      slider.min = String(-maxMin);
      slider.max = String(maxMin);
      obsTimeOffsetMin = clampOffset(obsTimeOffsetMin, -maxMin, maxMin);
      slider.value = String(obsTimeOffsetMin);
    }
  }
  const evalUtcMs = ctxInfo.baseUtcMs + obsTimeOffsetMin * 60000;
  const snapshotPending = ctxInfo.mode === 'snapshot' && ctxInfo.anchorUtcMs === null;
  const stepMin = spanHours <= 2 ? 5 : spanHours <= 6 ? 10 : 15;

  const modeInfo = modeMeta(ctxInfo.mode);
  const srcBadge = $('obsSourceBadge');
  if (srcBadge) {
    srcBadge.textContent = ctxInfo.sourceLabel;
    srcBadge.classList.toggle('live', ctxInfo.isLive);
    srcBadge.classList.toggle('preview', !ctxInfo.isLive);
  }
  const modeBadge = $('obsModeBadge');
  if (modeBadge) {
    modeBadge.textContent = modeInfo.label;
    modeBadge.className = `badge obs-mode-badge ${modeInfo.tone}`;
  }
  const banner = $('obsNoticeBanner');
  if (banner) {
    if (obsPreviewMode) {
      banner.hidden = false;
      banner.textContent = '演练预览模式（非实时遥测）：当前展示本地设定的观测参数，点击「演练预览」按钮可切回真实节点几何。';
    } else if (snapshotPending) {
      banner.hidden = false;
      banner.textContent = '等待冻结模型锚点的 UTC 映射。';
    } else {
      banner.hidden = true;
    }
  }

  put('obsClockKind', ctxInfo.clockLabel);
  put('obsModeDesc', modeInfo.desc);
  put('obsTimeOffset', obsTimeOffsetMin === 0 ? '实时' : `${obsTimeOffsetMin > 0 ? '+' : ''}${(obsTimeOffsetMin / 60).toFixed(2)} h`);

  const stateObj = {
    site: ctxInfo.site,
    array: ctxInfo.array,
    sourceSpec: ctxInfo.sourceSpec,
    sourceTimeOffsetMs: ctxInfo.sourceTimeOffsetMs || 0,
    receiverSpec: ctxInfo.receiverSpec,
    delayCenterSpec: ctxInfo.delayCenterSpec,
    anchorUtcMs: ctxInfo.anchorUtcMs,
    manualChannels: ctxInfo.manualChannels,
    offsetAzDeg: ctxInfo.offsetAzDeg,
    offsetElDeg: ctxInfo.offsetElDeg
  };

  const sourceDir = ctxInfo.sourceSpec ? resolveDirectionSpec(ctxInfo.sourceSpec, ctxInfo.site, evalUtcMs + (ctxInfo.sourceTimeOffsetMs || 0)) : null;
  const delayCenter = resolveDelayCenter(ctxInfo.mode, stateObj, evalUtcMs);
  const nextDc = delayCenter?.enu ? resolveDelayCenter(ctxInfo.mode, stateObj, evalUtcMs + 10000) : null;
  const sepDeg = sourceDir?.enu && delayCenter?.enu ? angularSeparationDeg(sourceDir.enu, delayCenter.enu) : null;
  const antennaDelays = computePerAntennaDelays(ctxInfo.array, delayCenter, nextDc, 10, ctxInfo.centerHz, ctxInfo.mode, ctxInfo.manualChannels);
  const sourceTrack = ctxInfo.sourceSpec ? sampleTrajectory(t => resolveDirectionSpec(ctxInfo.sourceSpec, ctxInfo.site, t + (ctxInfo.sourceTimeOffsetMs || 0)), evalUtcMs, halfHours, halfHours, stepMin) : [];
  const delayTrack = ctxInfo.mode === 'manual' ? [] : sampleTrajectory(t => resolveDelayCenter(ctxInfo.mode, stateObj, t), evalUtcMs, halfHours, halfHours, stepMin);

  const boardOrder = new Map();
  ctxInfo.inputs.forEach(i => { if (!boardOrder.has(i.board_id)) boardOrder.set(i.board_id, boardOrder.size); });

  const refInputIdx = Number($('obsRefSelect')?.value ?? selected.reference ?? 0);
  const targetInputIdx = Number($('obsTargetSelect')?.value ?? selected.spectrum_target ?? (ctxInfo.inputs.length > 1 ? 1 : 0));

  obsScene.render({
    array: ctxInfo.array,
    inputs: ctxInfo.inputs,
    boardOrder,
    mode: ctxInfo.mode,
    sourceDir,
    delayCenter,
    separationDeg: sepDeg ?? 0,
    antennaDelays,
    sourceTrack,
    delayTrack,
    focusRefInput: refInputIdx,
    focusTargetInput: targetInputIdx,
    showWavefront: $('obsLayerWavefront')?.checked ?? true,
    showBelowHorizon: $('obsLayerBelow')?.checked ?? true,
    showLabels: $('obsLayerLabels')?.checked ?? true
  });

  const uvwRefDir = ($('uvwRef')?.value === 'source' && sourceDir?.enu) ? sourceDir : (delayCenter?.enu ? delayCenter : sourceDir);
  const uvwData = computeUvwData(ctxInfo.array, ctxInfo.inputs, uvwRefDir, ctxInfo.site, evalUtcMs, ctxInfo.centerHz, ctxInfo.bandHz, spanHours, refInputIdx, targetInputIdx);

  // Map live coherence from science matrix onto antenna pairs if available
  const coherenceMap = new Map();
  if (!obsPreviewMode && frame?.science?.matrix?.length && ctxInfo.inputs.length) {
    for (const cell of frame.science.matrix) {
      const a = ctxInfo.inputs[cell.i]?.antenna, b = ctxInfo.inputs[cell.j]?.antenna;
      if (a && b && a !== b && finite(cell.coherence)) {
        coherenceMap.set(`${a}-${b}`, cell.coherence);
        coherenceMap.set(`${b}-${a}`, cell.coherence);
      }
    }
  }

  if (uvwSubTab === 'wdelay') {
    const focusTrack = uvwData.tracks.find(t => t.isFocus) || uvwData.tracks[0];
    const focusAntA = ctxInfo.inputs[refInputIdx]?.antenna || ctxInfo.array.reference_antenna;
    const focusAntB = ctxInfo.inputs[targetInputIdx]?.antenna;
    drawWDelayProfile($('uvwCanvas'), antennaDelays, focusTrack, { focusRefAnt: focusAntA, focusTargetAnt: focusAntB });
    put('uvwLegend', '上方：各阵元相对参考时延 (ns) · 下方：聚焦基线 W/c 预测曲线');
  } else {
    drawUvwPlane($('uvwCanvas'), uvwData, {
      unit: $('uvwUnit')?.value === 'm' ? 'm' : 'λ',
      colorBy: $('uvwColor')?.value || 'w',
      showMfs: $('uvwMfs')?.checked ?? true,
      coherenceMap
    });
    put('uvwLegend', `参考方向：${$('uvwRef')?.value === 'source' ? '源方向' : 'Delay Center'} · 共轭对称 UV 轨迹`);
  }

  // Update inspector & footers
  const jd = utcMsToJd(evalUtcMs);
  const lst = lstDeg(jd, ctxInfo.site.longitude_deg);
  put('obsUtc', fmtUtcShort(evalUtcMs));
  put('obsLst', `${(lst / 15).toFixed(2)}h (${lst.toFixed(1)}°)`);
  put('obsSourceEq', sourceDir ? `${fmtDeg(sourceDir.raDeg)} / ${sourceDir.decDeg >= 0 ? '+' : ''}${fmtDeg(sourceDir.decDeg)}` : '无绑定源');
  put('obsSourceHz', sourceDir ? `Az ${fmtDeg(sourceDir.azDeg, 1)} · El ${fmtDeg(sourceDir.elDeg, 1)} · HA ${fmtDeg(sourceDir.haDeg, 1)}` : '—');
  put('obsDelayEq', delayCenter?.nonPlanar ? '非平面波 (手动)' : delayCenter ? `${fmtDeg(delayCenter.raDeg)} / ${delayCenter.decDeg >= 0 ? '+' : ''}${fmtDeg(delayCenter.decDeg)}` : '—');
  put('obsDelayHz', delayCenter?.nonPlanar ? (delayCenter.note || '逐路手动') : delayCenter ? `Az ${fmtDeg(delayCenter.azDeg, 1)} · El ${fmtDeg(delayCenter.elDeg, 1)}` : '—');
  put('obsSeparation', finite(sepDeg) ? `${sepDeg.toFixed(2)}°` : '—');
  put('obs3dSepBadge', finite(sepDeg) ? `Δθ ${sepDeg.toFixed(2)}°` : 'Δθ —');

  const tr = sourceDir && !sourceDir.fixedInEnu
    ? predictTransitRiseSet(sourceDir.apparentRaDeg ?? sourceDir.raDeg, sourceDir.apparentDecDeg ?? sourceDir.decDeg,
      ctxInfo.site.latitude_deg, ctxInfo.site.longitude_deg, evalUtcMs)
    : null;
  if (tr) {
    const transitTxt = `中天 ${fmtUtcShort(tr.nextTransitMs).slice(11, 16)}Z (El ${tr.maxElDeg.toFixed(0)}°)`;
    const rsTxt = tr.circumpolar ? ' · 拱极恒显' : tr.neverRises ? ' · 永不升起' : ` · 升 ${fmtUtcShort(tr.nextRiseMs).slice(11, 16)}Z / 落 ${fmtUtcShort(tr.nextSetMs).slice(11, 16)}Z`;
    put('obsTransit', transitTxt + rsTxt);
  } else {
    put('obsTransit', delayCenter?.note || '固定地平参考');
  }

  const fb = uvwData.focusBaseline;
  if (fb) {
    put('obsBaselineEnu', `(${fb.dE.toFixed(1)}, ${fb.dN.toFixed(1)}, ${fb.dU.toFixed(1)})`);
    put('obsBaselineLen', `${fb.lenM.toFixed(2)} m (${(fb.lenM / uvwData.lambdaM).toFixed(1)} λ)`);
    put('obsUvwVal', `(${fb.u.toFixed(1)}, ${fb.v.toFixed(1)}, ${fb.w.toFixed(1)}) m`);
    const targetAntDelay = antennaDelays.find(d => d.id === fb.antB);
    const refAntDelay = antennaDelays.find(d => d.id === fb.antA);
    const pairRatePs = targetAntDelay && refAntDelay ? (targetAntDelay.delayRatePsPerS - refAntDelay.delayRatePsPerS) : 0;
    const pairFringeHz = ctxInfo.centerHz * pairRatePs * 1e-12;
    put('obsGeomDelay', `${fb.delayNs.toFixed(3)} ns`);
    put('obsDelayRate', `${pairRatePs.toFixed(2)} ps/s · ${pairFringeHz.toFixed(4)} Hz`);
  } else {
    for (const id of ['obsBaselineEnu', 'obsBaselineLen', 'obsUvwVal', 'obsGeomDelay', 'obsDelayRate']) put(id, '—');
  }

  if (!obsPreviewMode && frame?.science) {
    const cell = cellFor(targetInputIdx, refInputIdx);
    const ph = oriented(cell, refInputIdx, targetInputIdx);
    put('obsLivePhase', cell ? `${phaseText(ph)} · 相干 ${coherenceText(cell.coherence)}` : '更新基线中…');
  } else {
    put('obsLivePhase', obsPreviewMode ? '演练模式 (无实测)' : '等待科学帧');
  }

  put('obsSiteCoord', `${ctxInfo.site.longitude_deg.toFixed(4)}°E, ${ctxInfo.site.latitude_deg.toFixed(4)}°N, ${ctxInfo.site.height_m ?? 0}m`);
  put('obsRefAnt', ctxInfo.array.reference_antenna || '—');
  put('obsAntCount', `${ctxInfo.array.antennas?.length ?? 0} 天线 / ${ctxInfo.inputs.length} 输入`);
  put('obsMaxBaseline', `${uvwData.maxBaselineM.toFixed(2)} m`);
  const bandTxt = Array.isArray(ctxInfo.bandHz) && ctxInfo.bandHz.length === 2 ? `${(ctxInfo.bandHz[0] / 1e6).toFixed(1)}–${(ctxInfo.bandHz[1] / 1e6).toFixed(1)} MHz` : '—';
  put('obsRfBand', `${(ctxInfo.centerHz / 1e6).toFixed(2)} MHz · 带宽 ${bandTxt}`);
  put('uvwResSummary', `λ=${uvwData.lambdaM.toFixed(3)}m · 最长 ${uvwData.maxBaselineM.toFixed(1)}m`);

  // --- Fringe prediction vs live measured comparison ---
  const fringeCanvas = $('fringeCanvas');
  const sourceBaseline = obsPreviewMode ? undefined : mappedSourceBaseline(ctxInfo.sourceModel, ctxInfo.inputs[refInputIdx], ctxInfo.inputs[targetInputIdx], ctxInfo.array);
  if (fringeCanvas && !obsPreviewMode && (!ctxInfo.sourceSpec || !ctxInfo.sourceModelRunning || sourceBaseline === null)) {
    drawFringeComparison(fringeCanvas, null);
    put('fringeRateInfo', !ctxInfo.sourceSpec ? '未提供可用预期源模型' : !ctxInfo.sourceModelRunning ? '源未运行 · 当前仅展示配置模型' : '所选 ADC 没有对应的 DAC 模型接线');
    put('fringeCountBadge', '预期模型不可比较'); put('fringeResidualBadge', 'ΔΦ —');
  } else if (fringeCanvas && snapshotPending) {
    drawFringeComparison(fringeCanvas, null);
    put('fringeRateInfo', '等待冻结模型锚点');
    put('fringeCountBadge', '—');
    put('fringeResidualBadge', 'ΔΦ —');
  } else if (fringeCanvas) {
    const fBin = frame?.science?.focus_bin ?? selected.bin ?? 3840;
    const fKeyNow = fringeIdentity(refInputIdx, targetInputIdx, fBin, ctxInfo.mode, ctxInfo.receiverRevision, frame?.science);
    if (fKeyNow !== fringeKey) {
      fringeSamples = [];
      fringeKey = fKeyNow;
      fringeAnchorIndex = 0;
      fringeZoomX = null;
    }
    const samplesNow = obsPreviewMode ? [] : fringeSamples;
    const refAntId = ctxInfo.inputs[refInputIdx]?.antenna || ctxInfo.array.reference_antenna || 'A0';
    const tgtAntId = ctxInfo.inputs[targetInputIdx]?.antenna || 'A1';
    const refAntObj = ctxInfo.array.antennas?.find(a => a.id === refAntId);
    const tgtAntObj = ctxInfo.array.antennas?.find(a => a.id === tgtAntId);
    const bEnu = refAntObj && tgtAntObj
      ? [tgtAntObj.enu_m[0] - refAntObj.enu_m[0], tgtAntObj.enu_m[1] - refAntObj.enu_m[1], tgtAntObj.enu_m[2] - refAntObj.enu_m[2]]
      : fb ? [fb.dE, fb.dN, fb.dU] : [0, 0, 0];

    const timeAxis = $('fringeTimeAxis')?.value || 'anchor';
    const spanSec = Math.max(60, Number($('fringeSpan')?.value || 600));
    const ampMode = $('fringeAmpMode')?.value || 'norm';

    let t0UtcMs = samplesNow.length ? samplesNow[0].utcMs : evalUtcMs;
    if (timeAxis === 'transit' && tr) {
      const prevTr = tr.nextTransitMs - SIDEREAL_DAY_S * 1000;
      t0UtcMs = Math.abs(prevTr - evalUtcMs) < Math.abs(tr.nextTransitMs - evalUtcMs) ? prevTr : tr.nextTransitMs;
    }

    let tMinS = -spanSec * 0.5;
    let tMaxS = spanSec * 0.5;
    if (timeAxis === 'anchor' && samplesNow.length) {
      tMinS = -spanSec * 0.15;
      tMaxS = spanSec * 0.85;
      const maxSampleS = Math.max(...samplesNow.map(pt => (pt.utcMs - t0UtcMs) / 1000));
      if (maxSampleS > tMaxS * 0.88) tMaxS = Math.ceil(maxSampleS * 1.15);
    }

    const rfHz = (!obsPreviewMode && catalog) ? frequency(fBin, catalog, refInputIdx) : ctxInfo.centerHz;
    const sourceFreqHz = (!obsPreviewMode && finite(ctxInfo.sourceModel?.model?.tone_hz)) ? ctxInfo.sourceModel.model.tone_hz : rfHz;
    const sense = catalog?.instrument?.[refInputIdx]?.analytic_sense ?? catalog?.instrument?.[0]?.analytic_sense ?? 1;
    let intSec = 0.1048576;
    if (finite(frame?.science?.duration_ms) && frame.science.duration_ms > 0) {
      intSec = frame.science.duration_ms / 1000;
    } else if (frame?.science?.start_sample0 && frame?.science?.end_sample0) {
      try {
        const dtS = Number(BigInt(frame.science.end_sample0) - BigInt(frame.science.start_sample0)) / 320000000;
        if (finite(dtS) && dtS > 0) intSec = dtS;
      } catch {}
    }

    const pred = computeFringePrediction({
      baselineEnu: bEnu,
      sourceBaselineEnu: sourceBaseline ?? bEnu,
      refId: refAntId,
      targetId: tgtAntId,
      freqHz: rfHz,
      sourceFreqHz,
      centerHz: ctxInfo.centerHz,
      analyticSense: sense,
      integrationSec: intSec,
      site: ctxInfo.site,
      mode: ctxInfo.mode,
      state: stateObj,
      t0UtcMs,
      tMinS: fringeZoomX ? Math.min(tMinS, fringeZoomX[0]) : tMinS,
      tMaxS: fringeZoomX ? Math.max(tMaxS, fringeZoomX[1]) : tMaxS,
      numPoints: 361
    });

    const aligned = alignMeasuredFringeSamples(samplesNow, pred, {
      anchorIndex: Math.min(fringeAnchorIndex, Math.max(0, samplesNow.length - 1)),
      ampMode: samplesNow.length ? ampMode : 'coherence'
    });

    drawFringeComparison(fringeCanvas, {
      t0UtcMs,
      alignedPrediction: aligned.alignedPrediction,
      alignedSamples: aligned.alignedSamples
    }, {
      xRange: fringeZoomX,
      yRanges: fringeZoomY,
      ampMode: samplesNow.length ? ampMode : 'coherence',
      showResidual: $('fringeShowResidual').checked,
      timeAxis,
      hoverTs: fringeHoverTs,
      dragBox: fringeDrag?.kind === 'xbox' ? fringeDrag : null
    });

    put('fringeCountBadge', obsPreviewMode ? '演练理论曲线' : `${aligned.alignedSamples.length} 点`);
    const rateTxt = `速率 ${pred.centerRateDegPerS.toFixed(3)} °/s`;
    const periodTxt = pred.periodSec ? `周期 ${pred.periodSec.toFixed(1)} s` : '无条纹周期';
    const smearTxt = `拖尾 ${(pred.maxSmearingLoss * 100).toFixed(4)}%`;
    put('fringeRateInfo', `${rateTxt} · ${periodTxt} · ${smearTxt} · ${(rfHz / 1e6).toFixed(2)} MHz${!obsPreviewMode && sourceBaseline === undefined ? " · 未记录接线，按接收阵列几何预测" : ""}`);
    put('fringeResidualBadge', aligned.alignedSamples.length
      ? `RMS ${aligned.rmsResidualDeg.toFixed(2)}° · Max ${aligned.maxResidualDeg.toFixed(2)}°`
      : 'ΔΦ —');
    updateFringeZoomUi();
  }

  lastObsState = { ctxInfo, sourceDir, delayCenter, uvwData, antennaDelays, sepDeg };
  return true;
}

function clampOffset(v, lo, hi) {
  return Math.max(lo, Math.min(hi, v));
}

function draw() {
  if (tab === 'overview') return false;
  if (tab === 'observation') return observationPlot();
  if (tab === 'science' && frame?.science) { sciencePlot(frame.science); return true; }
  if (tab === 'fengine' && (frame?.fast || frame?.science)) { fPlot(frame.science, frame.fast); return true; }
  if (tab === 'science') {
    matrix.draw([[null]], 'phase');
    $('matrix')._matrixState = null;
    $('matrixSelection').hidden = true;
    $('matrixTargets').replaceChildren();
    delete $('matrixTargets').dataset.key;
  }
  for (const id of ['amplitude', 'spectrumPhase', 'trend', 'autos', 'fastSpectrum', 'fastTrend']) {
    if ($(id).offsetParent) line($(id), []);
  }
  return false;
}

let nextPaint = 0, nextAge = 0;
const charts = document.querySelectorAll('.chart');
function animate(now) {
  requestAnimationFrame(animate);
  if (document.hidden || now + 0.5 < nextPaint) return;
  const period = 1000 / 30;
  nextPaint = now - nextPaint >= period ? now + period : nextPaint + period;
  if (tab === 'observation' && obsPlaying && !paused) {
    if (!obsLastPlayTick || now - obsLastPlayTick >= 120) {
      obsLastPlayTick = now;
      const slider = $('obsTimeSlider');
      const min = Number(slider?.min ?? -180), max = Number(slider?.max ?? 180);
      obsTimeOffsetMin += 5;
      if (obsTimeOffsetMin > max) obsTimeOffsetMin = min;
      if (slider) slider.value = String(obsTimeOffsetMin);
      dirty = true;
    }
  }
  if (dirty || now >= nextAge) {
    nextAge = now + 100;
    const statusOnly = tab === 'overview' || tab === 'observation';
    const fast = tab === 'fengine' && choices.fengine !== 'autos';
    const stamp = statusOnly ? lastStatus : fast ? lastFast : lastScience;
    const age = Math.max(0, now - stamp);
    const stale = Boolean(stamp && age > (statusOnly ? 2500 : fast ? 1700 : scienceBudget()));
    const disconnected = !socket || socket.readyState !== WebSocket.OPEN;
    charts.forEach(chart => chart.classList.toggle('stale', !paused && (stale || disconnected || pendingSelection)));
    if (stale && !paused && !disconnected && !invalidated && !pendingSelection && !statusOnly) {
      connection('数据滞后', true);
      notice('数据滞后 · 保留最后一帧', true);
    }
    put('ageLabel', statusOnly ? '状态年龄' : '数据年龄');
    put('age', paused && !statusOnly ? '已冻结' : stamp ? (age < 1000 ? Math.round(age) + ' ms' : (age / 1000).toFixed(1) + ' s') : '—');
  }
  if (dirty) { if (draw()) meters.render++; dirty = false; }
  if (now - meters.at >= 1000) {
    const seconds = (now - meters.at) / 1000;
    for (const [id, key] of [['productHz', 'science'], ['fastHz', choices.fengine === 'autos' ? 'science' : 'fast'], ['fps', 'render']]) {
      put(id, (meters[key] / seconds).toFixed(1) + (id === 'fps' ? ' / 30 Hz' : ' Hz'));
    }
    put('activeCadence', '绘图 ' + (meters.render / seconds).toFixed(1) + ' Hz');
    const kibPerSec = meters.bytes / seconds / 1024;
    put('bandwidth', kibPerSec.toFixed(1) + ' KiB/s');
    bwHistory.push(kibPerSec);
    if (bwHistory.length > 60) bwHistory.shift();
    if (tab === 'overview') sparkline($('linkSparkline'), bwHistory);
    Object.assign(meters, { at: now, render: 0, science: 0, fast: 0, bytes: 0 });
  }
}

function parseManualRange() {
  const range = $('range')?.value.trim();
  if (!range || !catalog?.raw_bins?.length) return null;
  const match = range.match(/^(\d+)\s*[-:,]\s*(\d+)$/);
  if (!match || +match[2] > 0xffffffff || +match[1] > +match[2] || !catalog.raw_bins.some(bin => bin >= +match[1] && bin <= +match[2])) {
    return null;
  }
  return { from: +match[1], to: +match[2] };
}

function applyAutoZoomRange(nextRange) {
  clearTimeout(zoomSyncTimer);
  zoomSyncTimer = null;
  const effective = nextRange || parseManualRange();
  const curFrom = selected.from;
  const curTo = selected.to;
  autoZoomRange = nextRange ? { from: nextRange.from, to: nextRange.to } : null;
  if ((effective?.from ?? undefined) === curFrom && (effective?.to ?? undefined) === curTo) return;
  cancelBinRefine();
  const next = { ...selected };
  if (effective) {
    next.from = effective.from;
    next.to = effective.to;
  } else {
    delete next.from;
    delete next.to;
  }
  selected = next;
  if (!paused && catalog) updateSubscription(false);
}

function syncZoomResolution(zoomKey, immediate = false) {
  if (!['spectrum', 'fastSpectrum', 'autos'].includes(zoomKey) || !catalog?.raw_bins?.length) return;
  clearTimeout(zoomSyncTimer);
  const run = () => {
    zoomSyncTimer = null;
    const z = zoom[zoomKey];
    if (!z || !catalog?.raw_bins?.length) {
      applyAutoZoomRange(null);
      return;
    }
    const target = computeZoomRawRange(catalog.raw_bins, b => freqValue(b, selected.reference), z[0], z[1], parseManualRange());
    applyAutoZoomRange(target ? { from: target.from, to: target.to } : null);
  };
  if (immediate) run();
  else zoomSyncTimer = setTimeout(run, 180);
}

function choose(options = {}) {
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
    autoZoomRange = null;
    bounds = { from: +match[1], to: +match[2] };
  } else if (autoZoomRange) {
    bounds = { ...autoZoomRange };
  }
  const old = selected;
  const ids = targets.map(Number), candidate = Number($('spectrumTarget').value);
  selected = { reference: Number($('reference').value), targets: ids.join(','), bin: Number($('bin').value), spectrum_target: ids.includes(candidate) ? candidate : ids[0], ...bounds };
  populateTargets(ids, selected.spectrum_target);
  if ($('obsRefSelect')) $('obsRefSelect').value = String(selected.reference);
  if ($('obsTargetSelect')) $('obsTargetSelect').value = String(selected.spectrum_target);
  if (options.pairs) {
    baselines=options.pairs;
    fallPanels.science.page=Math.floor(baselines.indexOf(focusKey())/4);
    clearFall('science');
  } else if (old.targets !== selected.targets || old.reference !== selected.reference) {
    fallPanels[tab==='fengine' ? 'fast' : 'science'].page=0;
  }
  renderTargetChips();
  if (!paused) clearData(['reference','targets','spectrum_target','from','to'].every(k => old[k] === selected[k]));
  updateFrequency();
  updateSubscription(!paused);
}

function locateMatch() {
  const text = $('locateValue').value.trim();
  const value = Number(text);
  const mhz = $('locateUnit').value === 'mhz';
  let match = null;
  if (text && finite(value) && catalog) {
    if (mhz) {
      let distance = Infinity;
      for (const bin of catalog.raw_bins) {
        const delta = Math.abs(frequency(bin, catalog, selected.reference) - value * 1e6);
        if (delta < distance) { match = bin; distance = delta; }
      }
      if (distance > catalog.sample_rate_hz / 8192 + 0.001) match = null;
    } else if (ownedBins.has(value)) match = value;
  }
  const usable = match !== null && !paused;
  $('locateGo').disabled = !usable;
  put('locateMatch', usable ? 'bin ' + match + ' · ' +
    (frequency(match, catalog, selected.reference) / 1e6).toFixed(5) + ' MHz' : '请输入本节点覆盖的频点');
  return usable ? match : null;
}

$('locate').onclick = () => {
  if (!catalog || paused) return;
  $('locateUnit').value = 'bin';
  $('locateValue').value = selected.bin;
  locateMatch();
  $('locateDialog').showModal();
  $('locateValue').select();
};
$('locateValue').oninput = locateMatch;
$('locateUnit').onchange = () => {
  $('locateValue').value = $('locateUnit').value === 'bin' ? selected.bin :
    (frequency(selected.bin, catalog, selected.reference) / 1e6).toFixed(5);
  locateMatch();
  $('locateValue').select();
};
$('locateCancel').onclick = () => $('locateDialog').close();
$('locateForm').onsubmit = e => {
  e.preventDefault();
  const match = locateMatch();
  if (match === null) return;
  $('locateDialog').close();
  $('bin').value = String(match);
  choose();
};
$('apply').onclick = choose;
for (const id of ['targets', 'range']) $(id).onkeydown = e => {
  if (e.key === 'Enter') { e.preventDefault(); choose(); }
};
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
  autoZoomRange = null;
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
  const peakKey = `${catalogGeneration}|${selected.reference}|${selected.spectrum_target}|${binStart}-${binEnd}`;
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
    const { groups } = scienceBinGrouping(frame?.science);
    const bounds = pt?.binStart !== undefined ? { start: pt.binStart, end: pt.binEnd } : groups?.get(peak.bin) || { start: peak.bin, end: peak.bin };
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
  nodePerformance.sync(tab === 'overview', paused);
  for (const state of Object.values(fallPanels)) {
    for (const button of state.bar.querySelectorAll('button')) button.disabled = paused;
  }
  dirty = true;
  $('pause').textContent = paused ? '恢复视图' : '暂停视图';
  $('pause').setAttribute('aria-pressed', String(paused));
  for (const control of document.querySelectorAll('#selection input,#selection select,#selection button,[data-chart]')) {
    control.disabled = paused;
  }
  updateSubscription(!paused && tab !== 'overview' && tab !== 'observation');
  if (paused) connection('已冻结视图', false);
}
$('pause').onclick = togglePause;

function setExpanded(area, on) {
  const button = area.querySelector('.expand');
  if (!button) return;
  area.classList.toggle('expanded', on);
  button.setAttribute('aria-pressed', String(on));
  button.setAttribute('aria-label', on ? '还原布局' : '展开图表');
  button.title = on ? '还原布局 (Esc)' : '展开图表 (F)';
  dirty = true;
  requestAnimationFrame(drawComparison);
}
for (const button of document.querySelectorAll('.expand')) {
  button.onclick = () => {
    const area = button.closest('.workspace');
    setExpanded(area, !area.classList.contains('expanded'));
  };
}

function switchTab(nextTab) {
  if (tab === nextTab) return;
  cancelBinRefine();
  if (catalog && tab==='fengine') fastSelection={...selected};
  if (catalog && tab==='science') scienceFocus=focusKey();
  tab = nextTab;
  if(catalog && (tab==='science' || tab==='fengine')){
    const [r,t]=endpoints(scienceFocus || baselines[0] || focusKey());
    const pick=tab==='fengine' && fastSelection ? fastSelection : {reference:r,targets:String(t),spectrum_target:t};
    selected={...selected, reference:pick.reference,targets:pick.targets,spectrum_target:pick.spectrum_target};
    setEndpoints(selected.reference,targetIds(),selected.spectrum_target);
  }
  const saved = latestByView.get(tab);
  frame = saved?.frame ?? null;
  lastScience = saved?.lastScience ?? 0;
  lastFast = saved?.lastFast ?? 0;
  scienceSequence = frame?.science?.sequence ?? '';
  fastSequence = frame?.fast?.sequence ?? '';
  renderTargetChips();
  hideTooltip();
  for (const area of document.querySelectorAll('.workspace')) area.hidden = (area.dataset.workspace || area.id) !== tab;
  for (const other of document.querySelectorAll('[data-tab]')) {
    other.classList.toggle('active', other.dataset.tab === tab);
    other.setAttribute('aria-pressed', String(other.dataset.tab === tab));
  }
  nodePerformance.sync(tab === 'overview', paused);
  $('sourceField').hidden = tab !== 'science';
  if (tab === 'science' && choices.science === 'comparison') drawComparison();
  if (paused) connection('已冻结视图');
  $('scienceSourceStatus').hidden = tab !== 'science';
  $('selection').querySelector('.selection').classList.toggle('fast', tab === 'fengine');
  $('activeCadence').hidden = !['science', 'fengine'].includes(tab);
  $('selection').hidden = tab === 'overview' || tab === 'observation';
  if (tab === 'overview') {
    if (socket?.readyState === WebSocket.OPEN && lastStatus) {
      connection('状态已连接');
      notice('节点状态每秒更新');
    }
    readDetails();
    sparkline($('linkSparkline'), bwHistory);
  } else if (tab === 'observation') {
    if (!obsPreviewMode && catalog?.inputs?.length) syncObsBaselineSelectors(catalog.inputs);
    refreshObservationDetails();
  }
  updateSubscription(!paused && tab !== 'overview' && tab !== 'observation');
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
      $('backgroundComparison').open = chart === 'comparison';
      $('exportCsv').hidden = ['comparison', 'waterfall'].includes(chart);
      put('cursor', '—');
      for (const kind of ['spectrum', 'trend', 'waterfall']) $(kind + 'View').hidden = chart !== kind;
    } else {
      const isSpectrum = chart === 'fastSpectrum' || chart === 'autos';
      $('fastReadout').hidden = chart === 'autos';
      $('fastPhasor').closest('details').hidden = chart === 'autos';
      $('models').hidden = chart === 'autos';
      put('fastRateLabel', chart === 'autos' ? 'X 更新' : 'F 更新');
      $('powerUnit').hidden = !isSpectrum;
      $('fastPeakHold').hidden = chart !== 'fastSpectrum';
      $('frequencyUnitF').hidden = chart === 'fastTrend';
      put('fastCursor', '—');
      put('fastLegend', chart === 'autos' ? 'X 积分 · 输入自功率' : 'F 输出 SPEC · 8 谱抽样');
      $('fastSpectrum').hidden = chart !== 'fastSpectrum';
      fallPanels.fast.grid.hidden = fallPanels.fast.bar.hidden = chart !== 'fastWaterfall';
      $('fastFallBar').hidden = chart !== 'fastWaterfall';
      $('fastTrend').hidden = chart !== 'fastTrend';
      $('autos').hidden = chart !== 'autos';
      $('saveAutos').hidden = chart !== 'autos';
    }
    if (chart === 'waterfall') scienceSequence = '';
    if (chart === 'fastWaterfall') fastSequence = '';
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
  waterfallHover.fast = waterfallHover.science = null;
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
  applyAutoZoomRange(null);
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
  if (fChart === 'fastSpectrum' || fChart === 'autos') applyAutoZoomRange(null);
  updateZoomButtons();
  dirty = true;
};

$('applyZoomRange').onclick = () => {
  if (!zoom.spectrum || !renderedSpectrum.length || paused) return;
  const manual = parseManualRange();
  const computed = catalog?.raw_bins?.length
    ? computeZoomRawRange(catalog.raw_bins, b => freqValue(b, selected.reference), zoom.spectrum[0], zoom.spectrum[1], manual)
    : null;
  let lo, hi;
  if (computed) {
    lo = computed.from;
    hi = computed.to;
  } else {
    const [x0, x1] = zoom.spectrum;
    const inRange = renderedSpectrum.filter(p => p.x >= x0 && p.x <= x1).map(p => p.bin);
    if (!inRange.length) return;
    lo = Math.min(...inRange);
    hi = Math.max(...inRange);
  }
  $('range').value = `${lo}-${hi}`;
  $('clearRange').hidden = false;
  autoZoomRange = null;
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
  for (const tile of fallPanels.science.tiles) tile.power.clear();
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
        if (isSpectrum) syncZoomResolution(zoomKey, true);
      }
      dirty = true;
      return;
    }
    if (activeDrag.moved && activeDrag.shift && isSpectrum) {
      syncZoomResolution(zoomKey, false);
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
    if (isSpectrum) applyAutoZoomRange(null);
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
    let fullMin, fullMax;
    if (isSpectrum && catalog?.raw_bins?.length) {
      const manual = parseManualRange();
      let fLo = Infinity, fHi = -Infinity;
      for (const b of catalog.raw_bins) {
        if (manual && (b < manual.from || b > manual.to)) continue;
        const xv = freqValue(b, selected.reference);
        if (finite(xv)) {
          if (xv < fLo) fLo = xv;
          if (xv > fHi) fHi = xv;
        }
      }
      fullMin = finite(fLo) ? fLo : geom.xmin;
      fullMax = finite(fHi) ? fHi : geom.xmax;
    } else {
      const sList = renderedSeries[seriesKey] || [];
      const xs = sList.flatMap(s => s.points.filter(p => finite(p.x)).map(p => p.x));
      fullMin = zoomKey === 'trend' ? -300 * timeFactor() : zoomKey === 'fastTrend' ? -60 * timeFactor() : (xs.length ? Math.min(...xs) : geom.xmin);
      fullMax = (zoomKey === 'trend' || zoomKey === 'fastTrend') ? 0 : (xs.length ? Math.max(...xs) : geom.xmax);
    }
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
    if (isSpectrum) syncZoomResolution(zoomKey, false);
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
  const peakKey = `${catalogGeneration}|${selected.reference}|${selected.spectrum_target}|${bStart}-${bEnd}`;
  const refined = isMerged ? refinedPeaks.get(peakKey) : undefined;
  const displayBin = isMerged ? `${bStart}–${bEnd}` : String(bin);
  const fBin = bin;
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

function updateFallInfo(prefix, wf) {
  const first = wf.infoAt(0), last = wf.infoAt(1);
  const span = first?.start != null && last?.end != null ? relativeSeconds(last.end, first.start) : null;
  const elapsed = finite(span) ? ' · ' + span.toFixed(2) + ' s' : '';
  put(prefix + 'Span', wf.visible ? '抽样 ' + wf.visible + ' 行' + elapsed : '等待谱数据');
  const lock = $(prefix + 'Lock');
  if (lock.disabled === wf.initialized) lock.disabled = !wf.initialized;
  const locked = String(!!wf.rangeOverride);
  if (lock.getAttribute('aria-pressed') !== locked) lock.setAttribute('aria-pressed', locked);
  put(prefix + 'Lock', wf.rangeOverride ? '解锁色阶' : '锁定色阶');
}
for (const prefix of ['fall', 'fastFall']) {
  const wf = prefix === 'fall' ? falls.amplitudeWaterfall : falls.fastWaterfall;
  $(prefix + 'Lock').onclick = () => {
    wf.setRangeOverride(wf.rangeOverride ? null : wf.effectiveLevels());
    dirty = true;
  };
  $(prefix + 'Depth').onchange = e => {
    for (const item of fallPanels[prefix === 'fall' ? 'science' : 'fast'].tiles.flatMap(t=>[t.power,t.phase].filter(Boolean))) {
      item.limit = Number(e.target.value);
      item.changed = true;
    }
    dirty = true;
  };
  $(prefix + 'Span').title = '每行对应一份收到的产品，按行等距显示。时间跨度按 sample0 计算，跨序不等于丢包。';
  updateFallInfo(prefix, wf);
}

// Waterfall interactions (hover readout + click to focus bin)
function bindWaterfallInteraction(el, kind, index) {
  if (!el) return;
  el.onpointermove = e => {
    const bins = fallPanels[kind].tiles[index].axis?.bins;
    if (!bins?.length) return;
    const rect = el.getBoundingClientRect();
    const nx = Math.max(0, Math.min(0.9999, (e.clientX - rect.left) / Math.max(1, rect.width)));
    const ny = Math.max(0, Math.min(0.9999, (e.clientY - rect.top) / Math.max(1, rect.height)));
    waterfallHover[kind] = { index, x: nx, y: ny, clientX: e.clientX, clientY: e.clientY };
    dirty = true;
  };
  el.onpointerleave = () => {
    waterfallHover[kind] = null;
    hideTooltip();
    dirty = true;
  };
  el.onclick = e => {
    const bins = fallPanels[kind].tiles[index].axis?.bins;
    if (!bins?.length || paused) return;
    const rect = el.getBoundingClientRect();
    const nx = Math.max(0, Math.min(0.9999, (e.clientX - rect.left) / Math.max(1, rect.width)));
    const bin = bins[Math.floor(nx * bins.length)];
    if (ownedBins.has(bin)) {
      $('bin').value = String(bin);
      choose();
    }
  };
}

// Resolve the current row on paint, including when the pointer is stationary.
function fallTooltip(kind) {
  const e = waterfallHover[kind];
  const axis = e && fallPanels[kind].tiles[e.index]?.axis;
  if (!axis?.bins.length) return;
  const {bins, input} = axis;
  const { x: nx, y: ny } = e;
  const bin = bins[Math.floor(nx * bins.length)];
  const group = kind === 'science' && scienceBinGrouping(frame?.science).groups?.get(bin);
  const label = group && group.end > group.start ? '合并 bin ' + group.start + '–' + group.end : 'bin ' + bin;
  const tile = fallPanels[kind].tiles[e.index];
  if (!tile || tile.box.hidden) return;
  const wf = tile.wf;
  const route = kind === 'fast' ? '输入 ' + tile.id : pairLabel(...endpoints(tile.id));
  const val = wf.sampleAt(nx, ny);
  const row = wf.infoAt(ny);
  if (!row) return;
  const latest = wf.infoAt(1);
  const when = latest.end != null && row.end != null ? relativeSeconds(row.end, latest.end).toFixed(3) + ' s' : '—';
  const skipped = row.skipped ? ' · 跨过 ' + row.skipped + ' 个序号' : '';
  const unit = kind === 'fast' ? 'dB(SPEC²)' : ($('fallMode').value === 'phase' ? phaseUnit() : (fallDb ? 'dB(SPEC²)' : 'SPEC²'));
  const valText = finite(val) ? (kind === 'science' && $('fallMode').value === 'phase' ? phaseText(val) : `${formatCompact(val, 4)} ${unit}`) : '缺测 / 空帧';
  const fMhz = catalog ? (frequency(bin, catalog, input) / 1e6).toFixed(4) + ' MHz' : '';
  showTooltip(e.clientX, e.clientY, `<div class="tt-title">${label}${fMhz ? ' · ' + fMhz : ''}</div><div class="tt-row"><span>${route}</span><b>${valText}</b></div><div class="tt-row"><span>距最新谱</span><b>${when}</b></div><div>序号 ${row.sequence}${skipped}</div>`);
}
makeGrid('science', falls.amplitudeWaterfall, falls.phaseWaterfall, $('scienceFallOverlay'));
makeGrid('fast', falls.fastWaterfall, null, $('fastFallOverlay'));
$('fastWaterfallWrap').hidden = false;
fallPanels.fast.grid.hidden = fallPanels.fast.bar.hidden = true;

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
  const [rawR, rawT] = matrixPosition(event);
  const [r, t] = [rawR, rawT];
  const cell = cellFor(t, r), n = catalog.inputs.length;
  const hover = $('matrixHover');
  if (hover) {
    hover.hidden = false;
    hover.style.cssText = `left:${100 * t / n}%;top:${100 * r / n}%;width:${100 / n}%;height:${100 / n}%`;
  }
  const ph = phaseText(oriented(cell, r, t));
  const coh = coherenceText(cell?.coherence);
  const cnt = cell ? `${cell.count} / ${frame.science.expected_spectra ?? '—'}` : '—';

  const diagSuffix = r === t ? ' · 自相关(对角已忽略)' : '';
  put('matrixLegend', `基线 ${pairLabel(r,t)}${diagSuffix} · ${ph} · ${cell?.count ?? '—'} 谱`);
  showTooltip(event.clientX, event.clientY, `
    <div class="tt-title">基线 ${pairLabel(r,t)}${diagSuffix}</div>
    <div class="tt-row"><span>输入</span><b>${catalog.inputs[r]?.antenna ?? r} × ${catalog.inputs[t]?.antenna ?? t}</b></div>
    <div class="tt-row"><span>相对相位</span><b>${ph}</b></div>
    <div class="tt-row"><span>相干幅度</span><b>${coh}</b></div>
    <div class="tt-row"><span>有效谱数</span><b>${cnt}</b></div>
  `);
};
$('matrix').onpointerleave = () => {
  if ($('matrixHover')) $('matrixHover').hidden = true;
  hideTooltip();
  put('matrixLegend', defaultMatrixLegend());
};
$('matrix').onclick = event => {
  if (!catalog || paused) return;
  const [r,t]=matrixPosition(event), key=pairKey(r,t);
  if (!event.shiftKey) return applyPairs([key],key);
  const next=baselines.filter(k=>k!==key && k!==pairKey(t,r));
  if (!baselines.includes(key)) next.push(key);
  if (next.length) applyPairs(next,key);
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
  $('fallLock').hidden = $('fallMode').value === 'phase';
  $('fallDb').hidden = $('fallMode').value === 'phase';
  $('fallColormap').hidden = $('fallMode').value === 'phase';
  Object.values(falls).forEach(f => { f.changed = true; });
  dirty = true;
};

// Export PNG & CSV
$('exportPng').onclick = () => {
  const chart = choices.science;
  if (chart === 'waterfall') {
    for (const tile of fallPanels.science.tiles) if (tile.wf) tile.wf.changed = true;
    drawFalls('science',frame?.science);
  }
  const srcList = chart === 'comparison' ? [$('backgroundAmplitude'), $('backgroundPhase')] :
    chart === 'spectrum' ? [$('amplitude'), $('spectrumPhase')] :
    chart === 'trend' ? [$('trend')] :
    layoutFalls('science').map(tile => {
      const c = document.createElement('canvas'), image = tile.wf.canvas;
      c.width=image.width; c.height=image.height+50;
      const ctx=c.getContext('2d');
      ctx.fillStyle='#d7eaf5';ctx.font='14px sans-serif';ctx.fillText(tile.label.textContent,8,19);
      ctx.drawImage(image,0,28);
      ctx.drawImage(tile.axes,0,28,c.width,c.height-28);
      return c;
    });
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
      const raw = copyValue(src);
      if (!raw) return notice('尚无可复制的数据', true);
      if (navigator.clipboard) await navigator.clipboard.writeText(raw);
      else {
        const field = document.createElement('textarea');
        field.value = raw;
        document.body.append(field);
        field.select();
        const copied = document.execCommand('copy');
        field.remove();
        if (!copied) throw Error();
      }
      const old = btn.textContent;
      btn.textContent = '已复制';
      setTimeout(() => { btn.textContent = old; }, 1200);
    } catch { notice('浏览器未允许复制', true); }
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
  if ($('pairsDialog').open) return;
  if (e.target && ['INPUT', 'SELECT', 'TEXTAREA'].includes(e.target.tagName)) return;
  if (e.metaKey || e.ctrlKey || e.altKey) return;
  if ($('locateDialog').open || ($('helpDialog').open && e.key !== '?')) return;
  const active = document.querySelector('.workspace:not([hidden])');
  if (e.key === 'Escape' && active.classList.contains('expanded')) setExpanded(active, false);
  else if (e.key.toLowerCase() === 'g' && !$('selection').hidden) { e.preventDefault(); $('locate').click(); }
  else if (e.key.toLowerCase() === 'f' && !$('helpDialog').open) active.querySelector('.expand')?.click();
  else if (e.key === ' ') { e.preventDefault(); togglePause(); }
  else if (e.key === 'p' || e.key === 'P') { e.preventDefault(); jumpToPeak(); }
  else if (e.key === 'r' || e.key === 'R') {
    e.preventDefault();
    if (tab === 'science') {
      zoom.spectrum = null; zoom.trend = null;
      zoomY.amplitude = null; zoomY.spectrumPhase = null; zoomY.trend = null;
      applyAutoZoomRange(null);
    } else if (tab === 'fengine') {
      zoom.fastSpectrum = null; zoom.fastTrend = null; zoom.autos = null;
      zoomY.fastSpectrum = null; zoomY.fastTrend = null; zoomY.autos = null;
      if (choices.fengine === 'fastSpectrum' || choices.fengine === 'autos') applyAutoZoomRange(null);
    } else if (tab === 'observation') {
      obsScene.resetView();
      resetAllFringeZoom();
      document.querySelectorAll('.cam-btn').forEach(b => b.classList.toggle('active', b.dataset.cam === 'iso'));
    }
    updateZoomButtons();
    dirty = true;
  }
  else if (e.key === '1') switchTab('science');
  else if (e.key === '2') switchTab('fengine');
  else if (e.key === '3') switchTab('overview');
  else if (e.key === '4') switchTab('observation');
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
    if (el.open && ['boardDetails', 'nodeDetails', 'networkDetails', 'inputDetails'].includes(el.id)) readDetails();
    if (el.id === 'models' && tab === 'fengine') { lastContextPaint = 0; updateSubscription(); }
    dirty = true;
  };
}

window.addEventListener('resize', () => {
  drawComparison();
  dirty = true;
  Object.values(falls).forEach(f => { f.changed = true; });
});
document.addEventListener('visibilitychange', () => updateSubscription(!document.hidden && !paused && tab !== 'overview' && tab !== 'observation'));
window.addEventListener('pagehide', () => {
  clearTimeout(reconnect);
  if (socket) { socket.onclose = null; socket.close(); }
  parser.terminate();
  for (const f of Object.values(falls)) f.dispose();
});

// 3D Observation & UVW Workspace Interactions
if ($('obsPreviewToggle')) {
  $('obsPreviewToggle').onclick = () => {
    obsPreviewMode = !obsPreviewMode;
    $('obsPreviewToggle').setAttribute('aria-pressed', String(obsPreviewMode));
    if (obsPreviewMode && $('obsPreviewPanel')) $('obsPreviewPanel').open = true;
    syncObsBaselineSelectors(obsPreviewMode ? null : catalog?.inputs);
    dirty = true;
  };
}
for (const id of ['obsSpan', 'obsLayerWavefront', 'obsLayerBelow', 'obsLayerLabels', 'uvwUnit', 'uvwRef', 'uvwColor', 'uvwMfs']) {
  const el = $(id);
  if (el) el.onchange = () => { dirty = true; };
}
for (const id of ['prevPreset', 'prevMode', 'prevSrcRa', 'prevSrcDec', 'prevDcRa', 'prevDcDec', 'prevAz', 'prevEl', 'prevSiteLon', 'prevSiteLat']) {
  const el = $(id);
  if (el) el.oninput = el.onchange = () => {
    if (id === 'prevMode' && el.value === 'snapshot') obsSnapshotAnchorMs = Date.now();
    if (obsPreviewMode && id === 'prevPreset') syncObsBaselineSelectors(null);
    dirty = true;
  };
}
if ($('prevDcSameBtn')) {
  $('prevDcSameBtn').onclick = () => {
    $('prevDcRa').value = $('prevSrcRa').value;
    $('prevDcDec').value = $('prevSrcDec').value;
    dirty = true;
  };
}
if ($('prevDcOffsetBtn')) {
  $('prevDcOffsetBtn').onclick = () => {
    $('prevMode').value = 'offset_tracking';
    $('prevAz').value = '15';
    $('prevEl').value = '10';
    dirty = true;
  };
}
if ($('obsTimeSlider')) {
  $('obsTimeSlider').oninput = () => {
    obsTimeOffsetMin = Number($('obsTimeSlider').value) || 0;
    dirty = true;
  };
}
if ($('obsTimeNow')) {
  $('obsTimeNow').onclick = () => {
    obsPlaying = false;
    obsTimeOffsetMin = 0;
    if ($('obsTimeSlider')) $('obsTimeSlider').value = '0';
    $('obsTimePlay')?.setAttribute('aria-pressed', 'false');
    if ($('obsTimePlay')) $('obsTimePlay').textContent = '推演';
    dirty = true;
  };
}
if ($('obsTimePlay')) {
  $('obsTimePlay').onclick = () => {
    obsPlaying = !obsPlaying;
    obsLastPlayTick = 0;
    $('obsTimePlay').setAttribute('aria-pressed', String(obsPlaying));
    $('obsTimePlay').textContent = obsPlaying ? '暂停推演' : '推演';
  };
}
document.querySelectorAll('[data-cam]').forEach(btn => {
  btn.onclick = () => {
    document.querySelectorAll('.cam-btn').forEach(b => b.classList.toggle('active', b === btn));
    const follow = lastObsState?.sourceDir || lastObsState?.delayCenter;
    obsScene.setPreset(btn.dataset.cam, follow);
  };
});
if ($('obsResetCam')) {
  $('obsResetCam').onclick = () => {
    document.querySelectorAll('.cam-btn').forEach(b => b.classList.toggle('active', b.dataset.cam === 'iso'));
    obsScene.resetView();
  };
}
document.querySelectorAll('[data-uvwtab]').forEach(btn => {
  btn.onclick = () => {
    uvwSubTab = btn.dataset.uvwtab;
    document.querySelectorAll('[data-uvwtab]').forEach(b => {
      b.classList.toggle('active', b === btn);
      b.setAttribute('aria-pressed', String(b === btn));
    });
    dirty = true;
  };
});
if ($('obsRefSelect') && $('obsTargetSelect')) {
  const onObsPairChange = () => {
    const r = Number($('obsRefSelect').value);
    const t = Number($('obsTargetSelect').value);
    if (!obsPreviewMode && catalog?.inputs?.length && r < catalog.inputs.length && t < catalog.inputs.length) {
      $('reference').value = String(r);
      const cur = new Set(targetIds());
      cur.add(t);
      const next = [...cur].sort((a, b) => a - b);
      $('targets').value = next.join(',');
      populateTargets(next, t);
      selected = { ...selected, reference: r, targets: next.join(','), spectrum_target: t };
      renderTargetChips();
      updateFrequency();
      updateSubscription(false);
      dirty = true;
    } else {
      selected.reference = r;
      selected.spectrum_target = t;
      dirty = true;
    }
  };
  $('obsRefSelect').onchange = onObsPairChange;
  $('obsTargetSelect').onchange = onObsPairChange;
}
if ($('obsExportPng')) {
  $('obsExportPng').onclick = () => {
    const c1 = $('obs3dCanvas'), c2 = $('uvwCanvas');
    if (!c1 || !c2 || !c1.width || !c2.width) return;
    const out = document.createElement('canvas');
    out.width = Math.max(c1.width, c2.width);
    out.height = c1.height + c2.height;
    const ctx = out.getContext('2d');
    ctx.fillStyle = '#070c12';
    ctx.fillRect(0, 0, out.width, out.height);
    ctx.drawImage(c1, 0, 0);
    ctx.drawImage(c2, 0, c1.height);
    const a = document.createElement('a');
    a.download = `xengine-3d-uvw-${Date.now()}.png`;
    a.href = out.toDataURL('image/png');
    a.click();
  };
}
if ($('obs3dCanvas')) {
  $('obs3dCanvas').addEventListener('pointermove', e => {
    if (obsScene.drag) { hideTooltip(); return; }
    const hit = obsScene.hitTest(e.clientX, e.clientY);
    if (!hit) { hideTooltip(); put('obs3dCursor', '—'); return; }
    if (hit.kind === 'antenna') {
      const d = hit.delayInfo;
      const msg = `${hit.ant.id} ENU(${hit.ant.enu_m.map(v => v.toFixed(1)).join(', ')}) · τ ${d ? d.delayNs.toFixed(2) + ' ns' : '—'}`;
      put('obs3dCursor', msg);
      showTooltip(e.clientX, e.clientY, `<div class="tt-title">阵元 ${hit.ant.id}${hit.isRef ? ' (参考)' : ''}</div><div class="tt-row"><span>ENU (m)</span><b>${hit.ant.enu_m.map(v => v.toFixed(2)).join(', ')}</b></div><div class="tt-row"><span>几何时延 τ</span><b>${d ? d.delayNs.toFixed(3) + ' ns' : '—'}</b></div><div class="tt-row"><span>时延率</span><b>${d ? d.delayRatePsPerS.toFixed(2) + ' ps/s' : '—'}</b></div>`);
    } else if (hit.kind === 'source') {
      put('obs3dCursor', `源 Az ${hit.dir.azDeg.toFixed(2)}° · El ${hit.dir.elDeg.toFixed(2)}°`);
      showTooltip(e.clientX, e.clientY, `<div class="tt-title">观测源 (Source)</div><div class="tt-row"><span>RA / Dec</span><b>${hit.dir.raDeg.toFixed(2)}° / ${hit.dir.decDeg.toFixed(2)}°</b></div><div class="tt-row"><span>Az / El</span><b>${hit.dir.azDeg.toFixed(2)}° / ${hit.dir.elDeg.toFixed(2)}°</b></div>`);
    } else if (hit.kind === 'delayCenter') {
      put('obs3dCursor', `Delay Center Az ${hit.dir.azDeg.toFixed(2)}° · El ${hit.dir.elDeg.toFixed(2)}°`);
      showTooltip(e.clientX, e.clientY, `<div class="tt-title">Delay Center (${hit.mode})</div><div class="tt-row"><span>Az / El</span><b>${hit.dir.azDeg.toFixed(2)}° / ${hit.dir.elDeg.toFixed(2)}°</b></div><div class="tt-row"><span>说明</span><b>${hit.dir.note || '—'}</b></div>`);
    }
  });
  $('obs3dCanvas').addEventListener('pointerleave', () => { hideTooltip(); put('obs3dCursor', '—'); });
}
if ($('uvwCanvas')) {
  $('uvwCanvas').addEventListener('pointermove', e => {
    const el = $('uvwCanvas');
    const hits = el._uvwHits || [];
    const rect = el.getBoundingClientRect();
    const x = e.clientX - rect.left, y = e.clientY - rect.top;
    let best = null, bestD = 16;
    for (const h of hits) {
      const d = Math.hypot(h.x - x, h.y - y);
      if (d < bestD) { bestD = d; best = h; }
    }
    if (!best) { hideTooltip(); put('uvwCursor', '—'); return; }
    if (best.baseline) {
      const b = best.baseline, sgn = best.conjugate ? -1 : 1;
      put('uvwCursor', `${b.antA}–${b.antB}${best.conjugate ? '*' : ''} · |b| ${b.lenM.toFixed(1)}m · τ ${(sgn * b.delayNs).toFixed(2)}ns`);
      showTooltip(e.clientX, e.clientY, `<div class="tt-title">基线 ${b.antA} × ${b.antB}${best.conjugate ? ' (共轭)' : ''}</div><div class="tt-row"><span>(u, v, w) m</span><b>${(sgn * b.u).toFixed(1)}, ${(sgn * b.v).toFixed(1)}, ${(sgn * b.w).toFixed(1)}</b></div><div class="tt-row"><span>(u, v) λ</span><b>${(sgn * b.uLam).toFixed(1)}, ${(sgn * b.vLam).toFixed(1)}</b></div><div class="tt-row"><span>几何时延 w/c</span><b>${(sgn * b.delayNs).toFixed(3)} ns</b></div>`);
    } else if (best.delayItem) {
      const d = best.delayItem;
      put('uvwCursor', `${d.id} · τ ${d.delayNs.toFixed(2)} ns`);
      showTooltip(e.clientX, e.clientY, `<div class="tt-title">阵元 ${d.id}</div><div class="tt-row"><span>几何时延 τ</span><b>${d.delayNs.toFixed(3)} ns</b></div><div class="tt-row"><span>条纹率</span><b>${d.fringeRateHz.toFixed(4)} Hz</b></div>`);
    }
  });
  $('uvwCanvas').addEventListener('pointerleave', () => { hideTooltip(); put('uvwCursor', '—'); });
}

// Interactive zoom, pan, re-anchor, clear & hover readout for the 3-panel fringe chart
function updateFringeZoomUi() {
  if ($('fringeResetZoom')) {
    $('fringeResetZoom').hidden = !(fringeZoomX || Object.values(fringeZoomY).some(Boolean));
  }
}

function resetAllFringeZoom() {
  fringeZoomX = null;
  fringeZoomY.signed = null;
  fringeZoomY.amp = null;
  fringeZoomY.phase = null;
  fringeDrag = null;
  updateFringeZoomUi();
  dirty = true;
}

for (const id of ['fringeSpan', 'fringeTimeAxis', 'fringeAmpMode']) {
  const el = $(id);
  if (el) el.onchange = () => {
    fringeZoomX = null;
    updateFringeZoomUi();
    dirty = true;
  };
}
if ($('fringeShowResidual')) {
  $('fringeShowResidual').onchange = e => {
    const show = e.currentTarget.checked;
    $('fringeResidualBadge').hidden = !show;
    $('fringeCanvas').setAttribute('aria-label', show
      ? '实测减去对齐预测的复相关、幅度与相位差值'
      : '理论预期与实测条纹 Re/Im、幅度与相位三联图');
    fringeZoomY.signed = fringeZoomY.amp = fringeZoomY.phase = null;
    fringeHoverTs = null;
    hideTooltip();
    put('fringeCursor', '—');
    updateFringeZoomUi();
    dirty = true;
  };
}
if ($('fringeRealign')) {
  $('fringeRealign').onclick = () => {
    fringeAnchorIndex = Math.max(0, fringeSamples.length - 1);
    dirty = true;
  };
}
if ($('fringeClear')) {
  $('fringeClear').onclick = () => {
    fringeSamples = [];
    fringeAnchorIndex = 0;
    resetAllFringeZoom();
  };
}
if ($('fringeResetZoom')) {
  $('fringeResetZoom').onclick = () => resetAllFringeZoom();
}
if ($('fringeExportPng')) {
  $('fringeExportPng').onclick = () => {
    const fc = $('fringeCanvas');
    if (!fc || !fc.width || !fc.height) return;
    const a = document.createElement('a');
    a.download = `xengine-fringe-${Date.now()}.png`;
    a.href = fc.toDataURL('image/png');
    a.click();
  };
}
if ($('fringeCanvas')) {
  const fc = $('fringeCanvas');
  const clampV = (v, lo, hi) => Math.max(lo, Math.min(hi, v));
  const coordsOf = e => {
    const rect = fc.getBoundingClientRect();
    return { x: e.clientX - rect.left, y: e.clientY - rect.top };
  };
  const pxToTs = (x, layout) => layout.xMin + ((x - layout.padL) / Math.max(1, layout.plotW)) * (layout.xMax - layout.xMin);
  const panelAt = (y, layout) => layout.panels.find(p => y >= p.top && y <= p.top + p.height) || layout.panels[0];

  function setFringeYRange(panelId, lo, hi) {
    const span = hi - lo;
    if (span <= 1e-9) return;
    if (panelId === 'phase') {
      const limit = FRINGE_PHASE_LIMIT_DEG;
      if (span >= 2 * limit) {
        fringeZoomY.phase = null;
        return;
      }
      lo = clampV(lo, -limit, limit - span);
      hi = Math.min(limit, lo + span);
    }
    fringeZoomY[panelId] = [lo, hi];
  }

  fc.addEventListener('pointerdown', e => {
    const layout = fc._fringeLayout;
    if (!layout || e.button !== 0) return;
    const { x, y } = coordsOf(e);
    if (x < layout.padL) {
      const panel = panelAt(y, layout);
      fringeDrag = { kind: 'y', panelId: panel.id, y0: y, origYRange: [panel.yMin, panel.yMax] };
    } else if (x <= layout.padL + layout.plotW) {
      if (e.shiftKey) fringeDrag = { kind: 'xpan', x0: x, origRange: [layout.xMin, layout.xMax] };
      else fringeDrag = { kind: 'xbox', x0: x, x1: x };
    }
    if (fringeDrag) fc.setPointerCapture?.(e.pointerId);
  });

  fc.addEventListener('pointermove', e => {
    const layout = fc._fringeLayout;
    if (!layout) return;
    const { x, y } = coordsOf(e);
    if (fringeDrag) {
      hideTooltip();
      if (fringeDrag.kind === 'xbox') {
        fringeDrag.x1 = clampV(x, layout.padL, layout.padL + layout.plotW);
        dirty = true;
      } else if (fringeDrag.kind === 'xpan') {
        const dx = x - fringeDrag.x0;
        const dt = -(dx / Math.max(1, layout.plotW)) * (fringeDrag.origRange[1] - fringeDrag.origRange[0]);
        fringeZoomX = [fringeDrag.origRange[0] + dt, fringeDrag.origRange[1] + dt];
        updateFringeZoomUi();
        dirty = true;
      } else if (fringeDrag.kind === 'y') {
        const panel = layout.panels.find(p => p.id === fringeDrag.panelId);
        if (panel) {
          const dy = y - fringeDrag.y0;
          const dv = (dy / Math.max(1, panel.height)) * (fringeDrag.origYRange[1] - fringeDrag.origYRange[0]);
          setFringeYRange(panel.id, fringeDrag.origYRange[0] + dv, fringeDrag.origYRange[1] + dv);
          updateFringeZoomUi();
          dirty = true;
        }
      }
      return;
    }

    if (x < layout.padL) {
      fc.style.cursor = 'ns-resize';
      fringeHoverTs = null;
      hideTooltip();
      put('fringeCursor', '滚轮缩放纵轴 · 拖动平移 · 双击恢复');
      return;
    }
    if (x > layout.padL + layout.plotW) {
      fc.style.cursor = 'default';
      fringeHoverTs = null;
      hideTooltip();
      return;
    }

    fc.style.cursor = e.shiftKey ? 'grab' : 'crosshair';
    const ts = pxToTs(x, layout);
    fringeHoverTs = ts;
    dirty = true;

    let nearPred = null, bestPd = Infinity;
    for (const p of layout.alignedPrediction || []) {
      const d = Math.abs(p.tS - ts);
      if (d < bestPd) { bestPd = d; nearPred = p; }
    }
    let nearMeas = null, bestMd = (layout.xMax - layout.xMin) * 0.035;
    for (const m of layout.alignedSamples || []) {
      const d = Math.abs(m.tS - ts);
      if (d < bestMd) { bestMd = d; nearMeas = m; }
    }
    if (!nearPred) { hideTooltip(); return; }

    const timeText = `t=${ts >= 0 ? '+' : ''}${ts.toFixed(1)}s`;
    if (layout.showResidual) {
      if (!nearMeas) {
        put('fringeCursor', timeText);
        hideTooltip();
        return;
      }
      const deltaPhase = `${nearMeas.residualDeg >= 0 ? '+' : ''}${nearMeas.residualDeg.toFixed(2)}°`;
      put('fringeCursor', `${timeText} · ΔΦ ${deltaPhase}`);
      showTooltip(e.clientX, e.clientY, `<div class="tt-title">${timeText} · 实测 − 对齐预测</div>`
        + `<div class="tt-row"><span>ΔRe / ΔIm</span><b>${formatCompact(nearMeas.residualRe, 3)} / ${formatCompact(nearMeas.residualIm, 3)}</b></div>`
        + `<div class="tt-row"><span>Δ|V| / ΔΦ</span><b>${formatCompact(nearMeas.residualAmp, 3)} / ${deltaPhase}</b></div>`);
      return;
    }

    const cursorSummary = nearMeas
      ? `${timeText} · 实测 Φ=${wrap180(nearMeas.phaseDeg).toFixed(1)}°`
      : `${timeText} · 理论 Φ=${wrap180(nearPred.phaseDeg).toFixed(1)}° · |V|=${nearPred.amp.toFixed(3)}`;
    put('fringeCursor', cursorSummary);

    let html = `<div class="tt-title">t = ${ts >= 0 ? '+' : ''}${ts.toFixed(2)} s</div>`
      + `<div class="tt-row"><span>理论 Re / Im</span><b>${formatCompact(nearPred.re, 3)} / ${formatCompact(nearPred.im, 3)}</b></div>`
      + `<div class="tt-row"><span>理论 |V| / Φ</span><b>${formatCompact(nearPred.amp, 3)} / ${wrap180(nearPred.phaseDeg).toFixed(2)}°</b></div>`
      + `<div class="tt-row"><span>理论速率</span><b>${nearPred.rateDegPerS.toFixed(3)} °/s</b></div>`;
    if (nearMeas) {
      html += `<div class="tt-row"><span>实测 Re / Im</span><b>${formatCompact(nearMeas.re, 3)} / ${formatCompact(nearMeas.im, 3)}</b></div>`
        + `<div class="tt-row"><span>实测 |V| / Φ</span><b>${formatCompact(nearMeas.amp, 3)} / ${wrap180(nearMeas.phaseDeg).toFixed(2)}°</b></div>`;
    }
    showTooltip(e.clientX, e.clientY, html);
  });

  fc.addEventListener('pointerup', e => {
    const layout = fc._fringeLayout;
    if (fringeDrag?.kind === 'xbox' && layout) {
      if (Math.abs(fringeDrag.x1 - fringeDrag.x0) >= 8) {
        const tA = pxToTs(Math.min(fringeDrag.x0, fringeDrag.x1), layout);
        const tB = pxToTs(Math.max(fringeDrag.x0, fringeDrag.x1), layout);
        if (tB - tA >= 0.05) {
          fringeZoomX = [tA, tB];
          updateFringeZoomUi();
        }
      }
    }
    fringeDrag = null;
    try { fc.releasePointerCapture?.(e.pointerId); } catch {}
    dirty = true;
  });

  fc.addEventListener('pointerleave', () => {
    if (!fringeDrag) {
      fringeHoverTs = null;
      hideTooltip();
      put('fringeCursor', '—');
      dirty = true;
    }
  });

  fc.addEventListener('wheel', e => {
    const layout = fc._fringeLayout;
    if (!layout) return;
    e.preventDefault();
    const { x, y } = coordsOf(e);
    const factor = e.deltaY < 0 ? 0.8 : 1.25;
    if (x < layout.padL || e.shiftKey) {
      const panel = panelAt(y, layout);
      const [lo, hi] = fringeZoomY[panel.id] || [panel.yMin, panel.yMax];
      const fracY = clampV((y - panel.top) / Math.max(1, panel.height), 0, 1);
      const anchorV = hi - fracY * (hi - lo);
      setFringeYRange(panel.id, anchorV - (anchorV - lo) * factor, anchorV + (hi - anchorV) * factor);
    } else {
      const cx = clampV(x, layout.padL, layout.padL + layout.plotW);
      const anchorT = pxToTs(cx, layout);
      const nextLo = anchorT - (anchorT - layout.xMin) * factor;
      const nextHi = anchorT + (layout.xMax - anchorT) * factor;
      if (nextHi - nextLo >= 0.1 && nextHi - nextLo <= 86400) fringeZoomX = [nextLo, nextHi];
    }
    updateFringeZoomUi();
    dirty = true;
  }, { passive: false });

  fc.addEventListener('dblclick', e => {
    const layout = fc._fringeLayout;
    if (!layout) return;
    const { x, y } = coordsOf(e);
    if (x < layout.padL) {
      const panel = panelAt(y, layout);
      fringeZoomY[panel.id] = null;
      updateFringeZoomUi();
      dirty = true;
    } else {
      resetAllFringeZoom();
    }
  });
}

if (new URLSearchParams(location.search).get('view') === 'overview') switchTab('overview');
connect();
requestAnimationFrame(animate);

function renderRawQueues(s) {
  const box=$('rawQueues');
  if (!box) return;
  box.hidden=!s?.receive_startup?.some(r=>r.rx_backend==='verbs_raw');
  if(box.hidden) return;
  const entries=Object.entries(s.verbs || {}).sort(([a],[b])=>a.localeCompare(b,'en',{numeric:true}));
  $('rawTitle').textContent='Verbs Raw Packet · '+entries.length+' 个接收队列 · '+entries.reduce((sum,[,r])=>sum+r.pps,0).toLocaleString()+' 包/秒 · '+(s.error || '展开查看各板频块');
  if (!box.open) return;
  const table=document.createElement('table');
  const row=(cells,tag='td')=>{
    const tr=table.insertRow();
    for(const v of cells){const cell=document.createElement(tag);cell.textContent=String(v);tr.appendChild(cell);}
  };
  row(['板号 / 频块','包/秒','累计收包','已投递','最低余量','空闲缓冲','等待计算'],'th');
  for (const [key,r] of entries) row([key.replace('-',' / '),r.pps,r.packets,r.posted,r.low,r.free,r.queued]);
  $('rawTable').replaceChildren(table);
}

// Keep per-ADC diagnostics off the bandwidth-limited display stream.
const qualityHistory = [];
let qualityPending = false, qualitySeen = 0;
function qualityPercent(x) {
  return x == null ? '—' : x > 0 && x < .00001 ? '<0.001%' : (100*x).toFixed(3)+'%';
}
function renderQuality(q) {
  const table=document.createElement('table');
  const header=table.createTHead().insertRow();
  for(const name of ['输入 · 板 / ADC','FIR','FFT','量化','缺样','有效','饱和趋势 · 60 s',...q.blocks.map(b=>'B'+b)]) {
    const th=document.createElement('th');th.textContent=name;header.append(th);
  }
  const body=table.createTBody();
  for(const [i,x] of q.inputs.entries()) {
    const row=body.insertRow();
    row.insertCell().textContent=x.input+' · F'+x.board+' / '+x.adc;
    const sum=a=>a.reduce((n,v)=>n+v,0);
    const total=q.expected*q.blocks.length;
    for(const [key,num,den] of [['fir',x.fir,x.seen],['fft',x.fft,x.seen],
      ['clip',sum(x.clips),sum(x.received)],['missing',total-sum(x.received),total],['valid',x.valid,total]]) {
      const cell=row.insertCell(), rate=x[key+'_rate'];
      cell.textContent=qualityPercent(rate);
      cell.title=num+' / '+den;
      if(rate!=null && (key==='valid'?rate<1:rate>0))cell.className='warn';
    }
    const trend=row.insertCell();
    trend.title='每秒 FIR、FFT、量化三者最高比例 · 对数刻度 0 至 100%';
    const svg=document.createElementNS('http://www.w3.org/2000/svg','svg');
    svg.setAttribute('width',120);svg.setAttribute('height',20);
    for(const sample of qualityHistory) {
      const y=sample.inputs[i];
      if(!y?.seen)continue;
      const r=Math.max(y.fft_rate,y.fir_rate,y.clip_rate);
      const h=1+19*Math.log1p(r*1e6)/Math.log1p(1e6);
      const bar=document.createElementNS(svg.namespaceURI,'rect');
      bar.setAttribute('x',118-(q.unix_ms-sample.unix_ms)/500);
      bar.setAttribute('y',20-h);bar.setAttribute('width',2);bar.setAttribute('height',h);
      bar.setAttribute('fill',r?'#ffbc60':'#4cd5c3');svg.append(bar);
    }
    trend.append(svg);
    x.clips.forEach((n,j)=>{
      const cell=row.insertCell(), den=x.received[j], rate=den?n/den:null;
      cell.className='clip';
      cell.title='频块 '+q.blocks[j]+' · '+n+' / '+den+' · '+qualityPercent(rate);
      if(!den)cell.textContent='—';
      else cell.style.background=n?'rgba(255,155,55,'+(.24+.76*Math.pow(rate,.22))+')':'#16353c';
    });
  }
  $('signalGrid').replaceChildren(table);
}
async function readSignalQuality() {
  if(tab!=='overview'||paused||document.hidden||qualityPending)return;
  qualityPending=true;
  try {
    const res=await fetch('/api/monitor/v1/signal-quality',{cache:'no-store',signal:AbortSignal.timeout(3500)});
    if(!res.ok)throw Error();
    const q=await res.json();
    if(!q?.inputs?.length || (status?.observation_id && q.observation_id!==status.observation_id)) throw Error();
    const last=qualityHistory.at(-1);
    if(last?.observation_id!==q.observation_id || last.node_id!==q.node_id)qualityHistory.length=0;
    if(qualityHistory.at(-1)?.end_sample0===q.end_sample0){
      if(performance.now()-qualitySeen>3500)throw Error();
      return;
    }
    qualitySeen=performance.now();
    qualityHistory.push(q);
    while(q.unix_ms-qualityHistory[0].unix_ms>60000 || qualityHistory.length>90)qualityHistory.shift();
    put('signalStamp',q.node_id+' · '+new Date(Number(q.unix_ms)).toLocaleTimeString()+' · '+q.expected+' 谱 · B 为量化频块'+(q.write_error?' · 诊断写入失败 '+q.write_error:''));
    renderQuality(q);
  } catch {
    $('signalGrid').replaceChildren();put('signalStamp','等待新的 SPEC8 统计');
    qualityHistory.length=0;
  } finally {qualityPending=false;}
}
setInterval(readSignalQuality,800);
document.querySelector('[data-tab="overview"]').addEventListener('click',readSignalQuality);
$('showAutos').onclick=()=>{
  document.querySelector('[data-tab="fengine"]').click();
  document.querySelector('[data-chart="autos"]').click();
};
$('saveAutos').onclick=()=>{
  const s=frame?.science;
  if(!catalog||!s?.auto_db?.length||!s.bins?.length)return notice('等待自功率频谱',true);
  const rows=['input,bin,frequency_hz,power_db_spec2,end_sample0'];
  s.auto_db.forEach((values,i)=>s.bins.forEach((bin,k)=>{
    rows.push([i,bin,frequency(bin,catalog,i),values[k],s.end_sample0].join(','));
  }));
  const a=document.createElement('a');
  a.href=URL.createObjectURL(new Blob([rows.join('\n')+'\n'],{type:'text/csv'}));
  a.download='autos-'+catalog.observation_id+'-'+s.sequence+'.csv';
  a.click();setTimeout(()=>URL.revokeObjectURL(a.href),1000);
};
