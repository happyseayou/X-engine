export const finite = x => typeof x === 'number' && Number.isFinite(x);
export const phase = (re, im) => finite(re) && finite(im) && (re !== 0 || im !== 0) ? Math.atan2(im, re) * 180 / Math.PI : null;
export const wrap = x => ((x + 180) % 360 + 360) % 360 - 180;
export function oriented(cell, reference, target) {
  if (!cell?.mean) return null;
  return phase(cell.mean[0], cell.mean[1] * (target > reference ? -1 : 1));
}
export function relativeSeconds(value, anchor) {
  return Number(BigInt(value) - BigInt(anchor)) / 320000000;
}
export function quality(cell, expected) {
  return cell && cell.count != null && BigInt(cell.count) > 0n ? Math.min(1, Number(BigInt(cell.count)) / Number(expected || 1)) : 0;
}
export function clusterFrequency(bin, run, inputIdx = 0) {
  const sense = run?.instrument?.[inputIdx]?.analytic_sense === -1 ? -1 : 1;
  return run.center + sense * (bin < 2048 ? bin : bin - 4096) * run.rate / 4096;
}

export function formatCompact(value, digits = 3) {
  if (!finite(value)) return '—';
  if (value === 0) return '0';
  const abs = Math.abs(value);
  const sign = value < 0 ? '−' : '';
  if (abs >= 1e9 || (abs > 0 && abs < 1e-3)) return sign + abs.toExponential(Math.max(1, digits - 1));
  if (abs >= 1e6) return sign + (abs / 1e6).toFixed(abs >= 1e8 ? 1 : 2) + 'M';
  if (abs >= 1e4) return sign + (abs / 1e3).toFixed(abs >= 1e5 ? 1 : 2) + 'k';
  if (abs >= 100) return sign + abs.toFixed(1).replace(/\.0$/, '');
  if (abs >= 1) return sign + abs.toFixed(2).replace(/\.?0+$/, '');
  return sign + abs.toPrecision(digits).replace(/\.?0+$/, '');
}

export function niceTicks(min, max, targetCount = 5) {
  if (!finite(min) || !finite(max)) return [0, 1];
  if (min > max) [min, max] = [max, min];
  const span = max - min;
  if (span <= 0 || !Number.isFinite(span)) return [min - 1, min, min + 1];
  const rawStep = span / Math.max(2, targetCount - 1);
  const mag = Math.pow(10, Math.floor(Math.log10(rawStep)));
  const norm = rawStep / mag;
  let step;
  if (norm <= 1) step = 1 * mag;
  else if (norm <= 2) step = 2 * mag;
  else if (norm <= 2.5) step = 2.5 * mag;
  else if (norm <= 5) step = 5 * mag;
  else step = 10 * mag;
  const start = Math.ceil(min / step - 1e-9) * step;
  const ticks = [];
  for (let v = start; v <= max + step * 1e-9 && ticks.length < 32; v += step) {
    ticks.push(Math.abs(v) < step * 1e-9 ? 0 : Number(v.toPrecision(10)));
  }
  if (ticks.length < 2) return [min, (min + max) / 2, max];
  return ticks;
}

export function findPeak(points) {
  if (!Array.isArray(points) || !points.length) return null;
  let best = null;
  for (const p of points) {
    if (p && finite(p.y) && (best === null || p.y > best.y)) best = { bin: p.bin, x: p.x, y: p.y };
  }
  return best;
}

export function phaseStats(points, unwrapped = false, isRad = false) {
  const vals = [];
  if (Array.isArray(points)) {
    for (const p of points) {
      if (p && finite(p.y)) vals.push(p.y);
    }
  }
  if (!vals.length) return { count: 0, mean: null, std: null, min: null, max: null, span: null };
  let min = Infinity, max = -Infinity;
  for (const v of vals) {
    if (v < min) min = v;
    if (v > max) max = v;
  }
  if (unwrapped) {
    const mean = vals.reduce((a, b) => a + b, 0) / vals.length;
    const variance = vals.reduce((a, b) => a + (b - mean) ** 2, 0) / vals.length;
    return { count: vals.length, mean, std: Math.sqrt(variance), min, max, span: max - min };
  }
  const toRad = isRad ? 1 : Math.PI / 180;
  const fromRad = isRad ? 1 : 180 / Math.PI;
  let sumSin = 0, sumCos = 0;
  for (const v of vals) {
    const a = v * toRad;
    sumSin += Math.sin(a);
    sumCos += Math.cos(a);
  }
  const r = Math.hypot(sumSin, sumCos) / vals.length;
  const mean = Math.atan2(sumSin, sumCos) * fromRad;
  const std = r > 1e-12 ? Math.sqrt(Math.max(0, -2 * Math.log(Math.min(1, r)))) * fromRad : (isRad ? Math.PI : 180);
  return { count: vals.length, mean, std, min, max, span: max - min };
}

const COLORMAP_STOPS = {
  inferno: [
    [10, 14, 28],
    [54, 20, 88],
    [136, 34, 106],
    [212, 72, 66],
    [247, 152, 36],
    [252, 246, 168]
  ],
  viridis: [
    [68, 1, 84],
    [59, 82, 139],
    [33, 145, 140],
    [94, 201, 98],
    [253, 231, 37]
  ],
  teal: [
    [10, 22, 34],
    [18, 62, 82],
    [31, 126, 138],
    [76, 204, 196],
    [216, 250, 246]
  ],
  gray: [
    [16, 22, 30],
    [72, 82, 94],
    [148, 158, 168],
    [235, 240, 245]
  ],
  twilight: [
    [53, 69, 102],
    [92, 136, 198],
    [164, 204, 206],
    [208, 152, 198],
    [146, 92, 154],
    [53, 69, 102]
  ]
};

function sampleStops(stops, t) {
  const clamped = Math.max(0, Math.min(1, t));
  const scaled = clamped * (stops.length - 1);
  const i = Math.min(stops.length - 2, Math.floor(scaled));
  const f = scaled - i;
  const a = stops[i], b = stops[i + 1];
  return [
    Math.round(a[0] + (b[0] - a[0]) * f),
    Math.round(a[1] + (b[1] - a[1]) * f),
    Math.round(a[2] + (b[2] - a[2]) * f),
    255
  ];
}

export function colormapRGBA(value, mode = 'inferno') {
  if (!finite(value)) return [30, 41, 54, 255];
  if (mode === 'phase' || mode === 'twilight') {
    const norm = ((value + 180) % 360 + 360) % 360 / 360;
    return sampleStops(COLORMAP_STOPS.twilight, norm);
  }
  const stops = COLORMAP_STOPS[mode] || COLORMAP_STOPS.inferno;
  return sampleStops(stops, value);
}

// Management address is a display label only. Keep node IDs for routing and evidence.
export function sparkLabel(node) {
  if (!node?.url) return node?.id ?? '';
  try {
    const host = new URL(node.url).hostname;
    if (/^\d+\.\d+\.\d+\.\d+$/.test(host)) return 'Spark ' + host.split('.').pop();
  } catch { /* Fall back to the stable node identity. */ }
  return node.id;
}
