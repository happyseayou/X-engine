import { sparkLabel } from './model.js';
// Multi-node 1 Hz performance console proxying each approved node's /api/monitor/v1/performance.
const teal = '#52dec8', blue = '#78b8ff', amber = '#f0bf7a', lilac = '#ba9dff', rose = '#ff8996';
const colours = [teal, blue, amber, lilac, rose];
const finite = Number.isFinite;
const fmt = (n, digits = 1) => finite(n) ? n.toFixed(digits) : '—';
const count = n => n == null ? '—' : String(n).replace(/\B(?=(\d{3})+(?!\d))/g, ',');
const clock = stamp => new Date(stamp).toTimeString().slice(0, 8);
const text = (el, s) => { if (el && el.textContent !== s) el.textContent = s; };
const make = (tag, s, cls) => {
  const el = document.createElement(tag);
  if (s != null) el.textContent = s;
  if (cls) el.className = cls;
  return el;
};

const coreNames = { big: '大核', little: '小核', unknown: '型号未知' };
export const roleNames = {
  compute: 'GPU 调度', prepare: '数据准备', display: 'X 显示', diagnostics: 'X 诊断',
  'visibility-tx': '数据发送', cuda: 'CUDA', xengine: 'X 服务',
  'xengine-monitor': 'Web 监控', 'processor-agent': 'Spark Agent'
};
export const roleName = role => role.startsWith('rx-') ? 'RX ' + role.slice(3) : roleNames[role] || role;

function setup(canvas) {
  const { width: w, height: h } = canvas.getBoundingClientRect();
  if (!w || !h) return null;
  const scale = Math.min(2, window.devicePixelRatio || 1);
  const width = Math.round(w * scale), height = Math.round(h * scale);
  if (width !== canvas.width || height !== canvas.height) {
    canvas.width = width;
    canvas.height = height;
  }
  const ctx = canvas.getContext('2d');
  ctx.setTransform(scale, 0, 0, scale, 0, 0);
  ctx.clearRect(0, 0, w, h);
  ctx.font = '11px ui-monospace,monospace';
  return { ctx, w, h };
}

function drawPath(ctx, points, x, y, color, base, fill = false, dashed = false) {
  const line = new Path2D(), shade = new Path2D();
  let previous, end, start;
  function finish() {
    if (!previous) return;
    shade.lineTo(end, base);
    shade.lineTo(start, base);
    shade.closePath();
    if (start === end) {
      ctx.beginPath(); ctx.arc(end, y(previous.v), 2, 0, 2 * Math.PI);
      ctx.fillStyle = color; ctx.fill();
    }
    previous = null;
  }
  for (const p of points) {
    if (!finite(p.v) || (previous && p.t - previous.t > 2500)) finish();
    if (!finite(p.v)) continue;
    end = x(p.t);
    const top = y(p.v);
    if (previous) {
      line.lineTo(end, top); shade.lineTo(end, top);
    } else {
      start = end; line.moveTo(end, top); shade.moveTo(end, top);
    }
    previous = p;
  }
  finish();
  if (fill) {
    const grad = ctx.createLinearGradient(0, 0, 0, base);
    grad.addColorStop(0, color + '45'); grad.addColorStop(1, color + '04');
    ctx.fillStyle = grad; ctx.fill(shade);
  }
  ctx.setLineDash(dashed ? [5, 4] : []);
  ctx.lineWidth = dashed ? 1.2 : 1.65;
  ctx.lineJoin = 'round';
  ctx.strokeStyle = color;
  ctx.stroke(line);
  ctx.setLineDash([]);
}

function axisMax(max) {
  const magnitude = 10 ** Math.floor(Math.log10(max || 1));
  return magnitude * ([1, 1.2, 1.6, 2, 2.4, 3, 4, 5, 6, 8, 10].find(n => n * magnitude >= max) || 10);
}

export function createClusterPerf({ onSummary } = {}) {
  const root = document.getElementById('clusterPerf');
  if (!root) return { sync() {}, setRun() {}, selectNode() {}, getSummary() { return null; } };
  const $ = sel => root.querySelector(sel);
  const plots = [...root.querySelectorAll('[data-plot]')];
  const resources = [...root.querySelectorAll('[data-resource]')];
  const ranges = [...root.querySelectorAll('[data-duration]')];
  const coreRoot = $('#perfCores');
  const nodeSwitchRoot = $('#perfNodeTabs');

  const store = new Map(); // nodeId -> { rows, details, identity, failed, lastArrived, needHistory, controller }
  let enabled = false, frozen = false, duration = 60, timer = null;
  let runId = '', nodeList = [], selectedNodeId = '', cursor = null;
  let coreLayout = '', selectedCore = null, nodeTabsKey = '';

  function entryFor(id) {
    let e = store.get(id);
    if (!e) {
      e = { rows: [], details: {}, identity: '', failed: '', lastArrived: 0, needHistory: true, controller: null };
      store.set(id, e);
    }
    return e;
  }

  function ratio(details, n) {
    return finite(n) && details.capacity > 0 ? n / details.capacity * 100 : null;
  }

  function spark(card, rows, key) {
    const chart = setup(card.querySelector('canvas'));
    if (!chart || !rows.length) return;
    const { ctx, w, h } = chart;
    const values = rows.map(r => ({ t: r.t, v: r[key] }));
    const high = Math.max(1, ...values.filter(p => finite(p.v)).map(p => p.v));
    const start = rows[0].t, span = Math.max(1000, rows.at(-1).t - start);
    drawPath(ctx, values, t => 2 + (w - 4) * (t - start) / span, v => h - 3 - (h - 8) * v / high,
      getComputedStyle(card).getPropertyValue('--accent').trim(), h, true);
  }

  function descriptions(now, details) {
    const ports = details.ports || [];
    const trace = (key, name, color, digits = 2, dashed = false) => ({ get: typeof key === 'function' ? key : r => r[key], name, color, digits, dashed });
    return {
      net: {
        value: now.gbps, extra: 'X 处理 ' + fmt(finite(now.pps) ? now.pps / 1e6 : null, 3) + ' Mpps',
        traces: [trace('gbps', '总接收', teal), ...ports.map((port, i) => trace(r => r.ports?.[port], port, colours[1 + i % 4], 2, i % 2 === 1))],
        caption: [['计数来源', details.verbs ? '网卡物理口' : '系统接口'], ['统计范围', '含未选频块'], ['X 积分', fmt(details.integration_ms, 2) + ' ms']]
      },
      loss: {
        value: now.port_discards, extra: details.verbs ? '物理口丢弃' : '系统接口丢弃',
        traces: [trace('port_discards', '端口丢弃', rose, 0), trace('ring_drops', '用户环', amber, 0),
          ...(details.verbs ? [trace('no_buffer', '无缓冲', lilac, 0), trace('crc_errors', 'CRC 错误', blue, 0)] : [])],
        caption: ports.map(port => [port, count(now.port_drops?.[port]) + ' 包'])
      },
      packets: {
        value: finite(now.pps) ? now.pps / 1e6 : null, extra: 'X 实收',
        traces: [trace(r => finite(r.port_pps) ? r.port_pps / 1e6 : null, '端口全部', blue, 3), trace(r => finite(r.pps) ? r.pps / 1e6 : null, 'X 实收', teal, 3, true)],
        caption: [['X 累计收包', count(details.received)], ['用户环累计丢弃', count(details.ring_drops)]]
      },
      timing: {
        value: now.gpu_mean, extra: count(details.batch) + ' 谱 / 批',
        traces: [trace('gpu_mean', 'GPU 批均', teal), trace('prepare', '准备', blue), trace('integrate', '主机积分', lilac)],
        caption: [['最近一批 GPU', fmt(now.gpu_last, 2) + ' ms'], ['观测最大', fmt(details.gpu_max, 2) + ' ms'], ['锁等待', fmt(finite(now.lock) ? now.lock * 1000 : null, 1) + ' µs']]
      },
      ring: {
        value: ratio(details, now.peak), extra: '单路容量 ' + count(details.capacity) + ' 包',
        traces: [trace(r => ratio(details, r.peak), '周期峰值', amber), trace(r => ratio(details, r.depth), '采样深度', blue)],
        caption: [['当前最深', count(now.depth) + ' 包'], ['观测峰值', count(details.high_water) + ' 包'], ['预备批次', count(details.prepared) + ' / ' + count(details.prepared_limit)]]
      },
      cadence: {
        value: now.release, extra: '满批到达 ' + fmt(details.budget_ms, 2) + ' ms',
        traces: [trace('release', '归还间隔', lilac), trace('wait', '等待就绪', blue), trace(() => details.budget_ms, '满批到达', amber, 2, true)],
        caption: [['观测最大间隔', fmt(details.release_max, 2) + ' ms'], ['数据源', '最新批次采样']]
      }
    };
  }

  function drawPlot(card, spec, rows, picked, failed) {
    const canvas = card.querySelector('canvas');
    const chart = setup(canvas);
    if (!chart) return;
    const { ctx, w, h } = chart;
    const shown = picked || rows.at(-1);
    const label = card.querySelector('.perf-reading b');
    text(label, fmt(failed ? null : spec.value, card.dataset.plot === 'loss' ? 0 : card.dataset.plot === 'packets' ? 3 : 2));
    text(card.querySelector('.perf-extra'), failed ? '—' : spec.extra);
    card.querySelector('.perf-traces').replaceChildren(...spec.traces.map(tr => {
      const el = make('span'), icon = make('i');
      icon.style.color = tr.color;
      if (tr.dashed) icon.style.borderTopStyle = 'dashed';
      el.append(icon, tr.name, make('b', fmt(shown && (!failed || picked) ? tr.get(shown) : null, tr.digits)));
      return el;
    }));
    card.querySelector('.perf-caption').replaceChildren(...spec.caption.map(([name, v]) => {
      const el = make('span', name + ' '); el.append(make('b', failed ? '—' : v)); return el;
    }));
    const series = spec.traces.map(tr => ({ ...tr, points: rows.map(r => ({ t: r.t, v: tr.get(r) })) }));
    const data = series.flatMap(tr => tr.points.map(p => p.v)).filter(finite);
    if (!data.length || !rows.length || (!series[0].points.some(p => finite(p.v)) && card.dataset.plot === 'cadence')) {
      ctx.fillStyle = '#93a9c1'; ctx.textAlign = 'center';
      ctx.fillText(failed || (rows.length < 2 ? '等待连续采样' : '暂无有效测量'), w / 2, h / 2);
      return;
    }
    const ceiling = axisMax(Math.max(...data, 0.1) * 1.06);
    const end = rows.at(-1).t, start = Math.max(end - duration * 1000, Math.min(rows[0].t, end - 5000));
    const left = 44, right = w - 12, base = h - 22;
    const x = t => left + (right - left) * (t - start) / (end - start);
    const y = v => base - (base - 10) * v / ceiling;
    canvas.extent = { left, right, start, end };
    ctx.textBaseline = 'middle'; ctx.lineWidth = 1; ctx.strokeStyle = '#24364c'; ctx.fillStyle = '#94aac3';
    ctx.textAlign = 'right';
    const ticks = 4;
    for (let i = 0; i <= ticks; i++) {
      const v = ceiling * i / ticks, top = Math.round(y(v)) + 0.5;
      ctx.beginPath(); ctx.moveTo(left, top); ctx.lineTo(right, top); ctx.stroke();
      ctx.fillText(String(+v.toFixed(ceiling < 1 ? 3 : 2)), left - 8, top);
    }
    const intervals = w < 400 ? 2 : w < 610 ? 4 : 5;
    for (let i = 0; i <= intervals; i++) {
      const t = start + (end - start) * i / intervals;
      ctx.textAlign = i === 0 ? 'left' : i === intervals ? 'right' : 'center';
      ctx.fillText(clock(t), x(t), h - 8);
    }
    for (const [i, tr] of series.entries()) drawPath(ctx, tr.points, x, y, tr.color, base, !i, tr.dashed);
    if (picked) {
      const px = x(picked.t);
      ctx.strokeStyle = '#b2c4d5'; ctx.lineWidth = 1;
      ctx.beginPath(); ctx.moveTo(px, 6); ctx.lineTo(px, base); ctx.stroke();
      for (const tr of series) {
        const v = tr.get(picked); if (!finite(v)) continue;
        ctx.fillStyle = tr.color; ctx.beginPath(); ctx.arc(px, y(v), 3, 0, 2 * Math.PI); ctx.fill();
      }
      const tx = Math.max(left, Math.min(px - 34, right - 68));
      ctx.fillStyle = '#314a63'; ctx.fillRect(tx, 0, 68, 18);
      ctx.fillStyle = '#fff'; ctx.textAlign = 'center'; ctx.fillText(clock(picked.t), tx + 34, 9);
    }
  }

  function coreGroup(kind, ids, topology) {
    const group = make('div', null, 'core-group'), heading = make('header'), bank = make('div', null, 'core-bank');
    group.dataset.kind = kind;
    const model = topology[ids[0]]?.model;
    heading.append(make('strong', coreNames[kind]), make('span', (model ? model + ' · ' : '') + ids.length + ' 核'), make('b'));
    for (const id of ids) {
      const tile = make('button'), top = make('span', null, 'core-top');
      tile.type = 'button';
      tile.dataset.cpu = id;
      tile.setAttribute('aria-controls', 'perfCoreDetail');
      top.append('CPU ' + id, make('b'));
      tile.append(top, make('span', null, 'core-meter'), make('span'));
      bank.append(tile);
    }
    group.append(heading, bank);
    return group;
  }

  function renderCores(d) {
    const topology = d.cpu_topology || {}, loads = d.cores || {};
    const ids = Object.keys({ ...topology, ...loads }).sort((a, b) => Number(a) - Number(b));
    const layout = JSON.stringify(ids.map(id => [id, topology[id]]));
    if (layout !== coreLayout) {
      coreLayout = layout;
      if (!ids.includes(selectedCore)) selectedCore = null;
      const groups = { little: [], big: [], unknown: [] };
      for (const id of ids) (groups[topology[id]?.kind] || groups.unknown).push(id);
      coreRoot.replaceChildren(...Object.entries(groups).filter(([, list]) => list.length)
        .map(([kind, list]) => coreGroup(kind, list, topology)));
      if (!ids.length) text(coreRoot, '无逐核读数');
    }
    const masks = d.affinity?.masks || {}, missing = d.affinity?.unavailable || [];
    const fallback = !d.affinity || missing.includes('xengine');
    const detail = $('#perfCoreDetail');
    detail.hidden = selectedCore === null;
    if (detail.hidden) text(detail, '');
    for (const group of coreRoot.children) {
      let total = 0, n = 0;
      for (const tile of group.querySelectorAll('[data-cpu]')) {
        const id = tile.dataset.cpu, pct = loads[id], irq = d.softirq_pct?.[id];
        const roles = { ...masks[id] };
        if (fallback && d.roles?.[id]) roles[d.roles[id]] ??= 1;
        const labels = Object.keys(roles).map(roleName);
        const pinned = Object.entries(roles).map(([role, num]) => roleName(role) + ' × ' + num).join('、');
        const load = finite(pct) ? fmt(pct) + '%' : '—';
        if (finite(pct)) { total += pct; n++; }
        const summary = `CPU ${id} · ${coreNames[group.dataset.kind]} · 整核 ${load} · 软中断 ${finite(irq) ? fmt(irq) + '%' : '—'} · ${pinned ? '固定线程 ' + pinned : '未见受管线程固定在此核'}`;
        tile.title = summary;
        tile.setAttribute('aria-label', summary);
        tile.setAttribute('aria-pressed', String(selectedCore === id));
        tile.style.setProperty('--busy', (pct ?? 0) + '%');
        tile.style.setProperty('--irq', (irq ?? 0) + '%');
        const value = tile.querySelector('b');
        value.classList.toggle('hot', pct > 90);
        text(value, load);
        tile.lastElementChild.className = labels.length ? 'core-pin' : '';
        text(tile.lastElementChild, labels.join(' · ') || '—');
        if (selectedCore === id) text(detail, summary);
      }
      text(group.querySelector('header b'), '平均 ' + (n ? fmt(total / n) + '%' : '—'));
    }
    const dynamic = $('#perfDynamic');
    const sets = Object.entries(masks).filter(([list]) => !/^[0-9]+$/.test(list));
    dynamic.hidden = !sets.length;
    dynamic.replaceChildren('动态调度', ...sets.map(([list, roles]) => {
      const item = make('span');
      item.append(make('b', 'CPU ' + list), Object.keys(roles).map(roleName).join(' · '));
      item.title = Object.entries(roles).map(([role, n]) => roleName(role) + ' × ' + n).join(' · ');
      return item;
    }));
    const note = $('#perfAffinityNote');
    note.hidden = !ids.length || (!!d.affinity && !missing.length);
    text(note, missing.length ? '线程亲和性采样不完整 · ' + missing.map(roleName).join('、') : '受管服务亲和性不可用，仅显示可用的 X 线程回读');
  }

  function renderHealth(d, now) {
    const coverage = d.coverage;
    const ready = coverage?.window_ready && d.valid;
    const pct = ready ? coverage.minimum_block_baseline_fraction : null;
    const health = $('#perfCoverage');
    text(health, finite(pct) ? '最低覆盖率 ' + fmt(pct * 100, 3) + '%' : d.valid ? '覆盖窗口未就绪' : '覆盖率不可用');
    health.classList.toggle('good', !!ready && coverage.state === 'COMPLETE');
    health.classList.toggle('bad', !!coverage?.coverage_alert);
    const values = [
      ['IQ 锁页', d.iq_locked_bytes ? fmt(Number(d.iq_locked_bytes) / 2 ** 30, 2) + ' GiB' : '—'],
      ['诊断事件', count(d.incident_count), d.incident_count > 0],
      ['诊断漏批', count(d.missed), Number(d.missed) > 0],
      ['UVM 轻缺页 / 周期', count(now.uvm)],
      ['X 轻缺页 / 周期', count(now.faults)],
      d.verbs ? ['无缓冲 / 周期', count(now.no_buffer), now.no_buffer > 0] : ['内核冻结', count(d.freeze), Number(d.freeze) > 0]
    ];
    $('#perfHealth').replaceChildren(...values.map(([label, v, bad]) => {
      const el = make('div'); el.append(make('dt', label), make('dd', v, bad ? 'bad' : '')); return el;
    }));
    const inc = $('#perfIncident');
    inc.hidden = !d.incident_path;
    text(inc, d.incident_path ? (d.capturing ? '采集中 · ' : '最近存档 · ') + d.incident_path : '');
  }

  function renderNodeTabs() {
    const key = nodeList.map(n => n.id).join('|');
    if (key !== nodeTabsKey) {
      nodeTabsKey = key;
      nodeSwitchRoot.replaceChildren(...nodeList.map(n => {
        const btn = make('button', sparkLabel(n));
        btn.type = 'button';
        btn.dataset.perfNode = n.id;
        btn.onclick = () => selectNode(n.id);
        return btn;
      }));
    }
    for (const btn of nodeSwitchRoot.children) {
      btn.setAttribute('aria-pressed', String(btn.dataset.perfNode === selectedNodeId));
      btn.classList.toggle('active', btn.dataset.perfNode === selectedNodeId);
    }
  }

  function nearest(rows, t) {
    let selected, distance = Infinity;
    for (const r of rows) {
      const delta = Math.abs(r.t - t);
      if (delta < distance) { distance = delta; selected = r; }
    }
    return distance < 1800 ? selected : null;
  }

  function renderCharts() {
    if (!enabled || document.hidden || !selectedNodeId) return;
    const e = entryFor(selectedNodeId);
    const picked = cursor !== null ? nearest(e.rows, cursor) : null;
    const specs = descriptions(e.rows.at(-1) || {}, e.failed ? {} : e.details);
    for (const card of plots) drawPlot(card, specs[card.dataset.plot], e.rows, picked, e.failed);
  }

  function paint() {
    if (!enabled || document.hidden) return;
    renderNodeTabs();
    if (!selectedNodeId) {
      text($('#perfTime'), '等待活动观测节点');
      text(coreRoot, '无节点读数');
      return;
    }
    const e = entryFor(selectedNodeId);
    const now = (!e.failed && e.rows.at(-1)) || {}, d = e.failed ? {} : e.details, gpu = d.gpu;
    const label = $('#perfTime');
    const selectedName = sparkLabel(nodeList.find(n => n.id === selectedNodeId));
    const time = e.rows.length ? clock(e.rows.at(-1).t) : '';
    text(label, e.failed || (frozen ? '已暂停 · ' + time : time ? `${selectedName} · 采样 ${time} · 1 Hz · GPU 硬件约 3 秒更新` : `正在读取 ${selectedName} 性能`));
    label.classList.toggle('live', !!time && !e.failed && !frozen);

    const warnings = [];
    if (e.failed) warnings.push(`${selectedName}: ${e.failed}`);
    if (now.t && !d.valid) warnings.push('当前无有效科学数据，节点资源仍在采样');
    if (d.valid && !d.telemetry_fresh) warnings.push('批次诊断未更新');
    if (d.error) warnings.push('诊断异常 ' + d.error);
    if (d.coverage?.coverage_alert) warnings.push('滚动覆盖率不足');
    if (d.verbs && e.rows.length > 1 && !finite(now.gbps)) warnings.push('网卡物理带宽暂无连续读数');
    if (e.rows.some(r => r.port_discards > 0 || r.ring_drops > 0 || r.no_buffer > 0 || r.crc_errors > 0)) warnings.push('所选时段出现接收丢弃或硬件错误');
    if (ratio(d, now.peak) > 25) warnings.push('队列峰值超过 25%');
    if (Number(d.missed) > 0) warnings.push('诊断存在漏批');
    if (d.capturing) warnings.push('正在保存队列异常现场');
    const alert = $('#perfAlert');
    alert.hidden = !warnings.length;
    text(alert, warnings.join(' · '));
    $('#perfExport').disabled = !e.rows.length;

    const cores = Object.values(d.cores || {});
    const captions = {
      cpu: cores.length ? cores.length + ' 核 · 最忙 ' + fmt(Math.max(...cores)) + '%' : '无 CPU 读数',
      gpu: gpu ? `${gpu.name} · ${fmt(gpu.temperature, 0)} °C · ${fmt(gpu.power)} W` : '无 GPU 硬件读数',
      memory: d.mem_gib ? `可用 ${fmt(d.mem_available)} / ${fmt(d.mem_gib)} GiB` : '无内存读数',
      write: d.disk_gib ? `录制卷可用 ${fmt(d.disk_free, 0)} / ${fmt(d.disk_gib, 0)} GiB` : '录制卷不可用'
    };
    for (const card of resources) {
      const key = card.dataset.resource;
      text(card.querySelector('b'), fmt(now[key]));
      text(card.querySelector('p'), captions[key]);
      card.title = key === 'write' ? '录制目录所在块设备的全部写入，包含其他进程' : key === 'gpu' ? 'GPU 硬件采样 · SM 时钟 ' + fmt(gpu?.clock, 0) + ' MHz' : key === 'memory' ? '按系统可用内存计算，包含 CPU 与 GPU 共享内存' : '全系统平均非空闲时间，不计 I/O 等待';
      spark(card, e.rows, key);
    }
    renderHealth(d, now);
    renderCores(d);
    renderCharts();
  }

  async function pollNode(n) {
    if (!enabled || frozen || document.hidden) return;
    const e = entryFor(n.id);
    if (e.controller) return;
    const isDetail = n.id === selectedNodeId;
    const reqSeconds = isDetail ? duration : 60;
    const after = e.needHistory ? 0 : (e.rows.at(-1)?.t || 0);
    const controller = new AbortController();
    e.controller = controller;
    const timeout = setTimeout(() => controller.abort(), 3500);
    try {
      const res = await fetch(`/perf?node=${encodeURIComponent(n.id)}&seconds=${reqSeconds}&after=${after}`, { cache: 'no-store', signal: controller.signal });
      if (!res.ok) throw new Error('HTTP ' + res.status);
      const data = await res.json();
      if (e.controller !== controller) return;
      if (data.schema !== 'xengine.monitor.performance.v1' || !Array.isArray(data.identity) || !Array.isArray(data.rows)) {
        throw new Error('数据格式异常');
      }
      const id = JSON.stringify(data.identity);
      if (e.identity !== id || !after) {
        e.rows = [];
        e.details = {};
      }
      e.identity = id;
      if (data.rows.length) {
        for (const r of data.rows) e.rows.push({ ...r, t: Number(r.t) });
        const keep = Math.max(duration, 60) * 1000;
        const earliest = e.rows.at(-1).t - keep;
        e.rows = e.rows.filter(r => r.t >= earliest).slice(-901);
        e.needHistory = false;
        e.lastArrived = performance.now();
      }
      e.details = data.latest || {};
      e.failed = !finite(data.age_ms) || data.age_ms > 4000 || !e.rows.length || performance.now() - e.lastArrived > 5000 ? '性能采样已中断' : '';
      if (e.failed) e.needHistory = true;
    } catch {
      if (e.controller === controller) e.failed = '节点性能接口不可用';
    } finally {
      clearTimeout(timeout);
      if (e.controller === controller) {
        e.controller = null;
        if (onSummary) onSummary(n.id, { latestRow: e.rows.at(-1) || null, details: e.details, failed: e.failed });
        if (n.id === selectedNodeId) paint();
      }
    }
  }

  function pollAll() {
    for (const n of nodeList) void pollNode(n);
  }

  function cancelAll() {
    for (const e of store.values()) {
      e.controller?.abort();
      e.controller = null;
    }
  }

  function schedule() {
    clearInterval(timer);
    cancelAll();
    if (enabled && !frozen && !document.hidden && nodeList.length) {
      pollAll();
      timer = setInterval(pollAll, 1000);
    }
  }

  function selectNode(id) {
    if (!id || !nodeList.some(n => n.id === id)) return;
    selectedNodeId = id;
    cursor = null;
    selectedCore = null;
    coreLayout = '';
    const e = entryFor(id);
    if (duration > 60 && e.rows.length < Math.min(duration - 5, 120)) e.needHistory = true;
    paint();
    if (enabled && !frozen && !document.hidden) void pollNode(nodeList.find(n => n.id === id));
  }

  // Event bindings
  coreRoot.addEventListener('click', event => {
    const tile = event.target.closest('[data-cpu]');
    if (!tile || !selectedNodeId) return;
    selectedCore = selectedCore === tile.dataset.cpu ? null : tile.dataset.cpu;
    renderCores(entryFor(selectedNodeId).details);
  });

  for (const button of ranges) {
    button.onclick = () => {
      if (frozen) return;
      duration = Number(button.dataset.duration);
      for (const other of ranges) other.setAttribute('aria-pressed', String(other === button));
      if (selectedNodeId) entryFor(selectedNodeId).needHistory = true;
      schedule();
    };
  }

  for (const card of plots) {
    const canvas = card.querySelector('canvas');
    canvas.onpointermove = e => {
      const box = canvas.extent;
      if (!box) return;
      const f = (e.clientX - canvas.getBoundingClientRect().left - box.left) / (box.right - box.left);
      cursor = box.start + Math.min(1, Math.max(0, f)) * (box.end - box.start);
      renderCharts();
    };
    canvas.onpointerleave = canvas.onblur = () => { cursor = null; renderCharts(); };
    canvas.onkeydown = e => {
      const rows = selectedNodeId ? entryFor(selectedNodeId).rows : [];
      if (!rows.length || !['ArrowLeft', 'ArrowRight', 'Escape'].includes(e.key)) return;
      e.preventDefault(); e.stopPropagation();
      const idx = cursor === null ? rows.length - 1 : rows.indexOf(nearest(rows, cursor));
      cursor = e.key === 'Escape' ? null : rows[Math.max(0, Math.min(rows.length - 1, idx + (e.key === 'ArrowLeft' ? -1 : 1)))].t;
      renderCharts();
    };
  }

  $('#perfExport').onclick = () => {
    if (!selectedNodeId) return;
    const e = entryFor(selectedNodeId);
    if (!e.rows.length) return;
    const ports = e.details.ports || [];
    const keys = ['cpu', 'gpu', 'memory', 'write', 'gbps', 'pps', 'gpu_mean', 'gpu_last', 'prepare', 'integrate', 'lock', 'wait', 'release', 'depth', 'peak', 'uvm', 'faults', 'gpu_total_ms', 'batch_count', 'port_pps', 'port_discards', 'ring_drops', 'no_buffer', 'crc_errors'];
    const fields = ['unix_ms', 'valid', 'cpu_pct', 'gpu_pct', 'memory_pct', 'write_MiB_s', 'rx_Gbit_s', 'x_packets_s', 'mean_gpu_ms', 'last_gpu_ms', 'prepare_ms', 'integration_ms', 'view_lock_ms', 'wait_ms', 'release_ms', 'route_depth_packets', 'route_peak_packets', 'uvm_minor_delta', 'x_minor_delta', 'gpu_total_ms', 'batch_count', 'port_packets_s', 'port_discards_delta', 'user_ring_drops_delta', 'no_buffer_delta', 'crc_errors_delta', ...ports.map(p => 'rx_Gbit_s_' + p), ...ports.map(p => 'discards_delta_' + p)];
    const lines = e.rows.map(r => [r.t, r.valid, ...keys.map(k => r[k]), ...ports.map(p => r.ports?.[p]), ...ports.map(p => r.port_drops?.[p])].join(','));
    const href = URL.createObjectURL(new Blob([[fields.join(','), ...lines].join('\n')], { type: 'text/csv;charset=utf-8' }));
    const a = make('a');
    a.download = `xengine-${selectedNodeId}-${e.rows.at(-1).t}.csv`;
    a.href = href;
    a.click();
    setTimeout(() => URL.revokeObjectURL(href), 1000);
  };

  new ResizeObserver(() => paint()).observe(root);
  document.addEventListener('visibilitychange', schedule);

  return {
    setRun(nextRunId, nextNodes) {
      if (nextRunId !== runId) {
        cancelAll();
        store.clear();
        runId = nextRunId || '';
        selectedCore = null;
        coreLayout = '';
        nodeTabsKey = '';
      }
      nodeList = nextNodes || [];
      if (!nodeList.some(n => n.id === selectedNodeId)) {
        selectedNodeId = nodeList[0]?.id || '';
      }
      renderNodeTabs();
      if (enabled && !frozen && !document.hidden) schedule();
    },
    sync(active, paused) {
      enabled = active;
      frozen = paused;
      if (!active) cursor = null;
      ranges.forEach(el => { el.disabled = paused; });
      schedule();
      paint();
    },
    selectNode,
    getSelectedNode() { return selectedNodeId; },
    getSummary(id) {
      const e = store.get(id);
      return e ? { latestRow: e.rows.at(-1) || null, details: e.details, failed: e.failed } : null;
    }
  };
}
