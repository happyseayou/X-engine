import { finite, formatCompact, niceTicks, colormapRGBA } from './model.js';

const basePalette = [
  '#38dfd0', '#ff9f43', '#54a0ff', '#ff6b81',
  '#a29bfe', '#2ed573', '#ffd32a', '#ff7f50',
  '#00d2d3', '#e056fd', '#badc58', '#f8a5c2',
  '#686de0', '#7bed9f', '#eccc68', '#70a1ff'
];
export const colors = Array.from({ length: 256 }, (_, i) =>
  i < basePalette.length ? basePalette[i] : `hsl(${(i * 137.508) % 360} 72% 68%)`
);

const COLORMAP_IDS = { inferno: 0, viridis: 1, teal: 2, gray: 3, twilight: 4, phase: 4 };

function surface(canvas) {
  const dpr = Math.min(window.devicePixelRatio || 1, 2);
  const w = Math.max(200, canvas.clientWidth);
  const h = Math.max(120, canvas.clientHeight);
  const targetW = Math.round(w * dpr);
  const targetH = Math.round(h * dpr);
  if (canvas.width !== targetW || canvas.height !== targetH) {
    canvas.width = targetW;
    canvas.height = targetH;
  }
  const ctx = canvas.getContext('2d');
  ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
  ctx.clearRect(0, 0, w, h);
  return { ctx, w, h };
}

function defaultFormatY(v, span) {
  if (!finite(v)) return '—';
  if (Math.abs(v) >= 10000 || (Math.abs(v) > 0 && Math.abs(v) < 0.01)) return formatCompact(v, 3);
  if (span < 0.2) return v.toFixed(3);
  if (span < 3) return v.toFixed(2);
  if (span < 20) return v.toFixed(1);
  return Math.round(v).toString();
}

function defaultFormatX(v, span) {
  if (!finite(v)) return '—';
  if (Math.abs(span) < 0.5) return v.toFixed(3);
  if (Math.abs(span) < 10) return v.toFixed(2);
  if (Math.abs(span) < 100) return v.toFixed(1);
  return Math.round(v).toString();
}

function nearestPoint(points, targetX) {
  let best = null;
  let bestDist = Infinity;
  for (const p of points) {
    if (!p || !finite(p.x) || !finite(p.y)) continue;
    const d = Math.abs(p.x - targetX);
    if (d < bestDist) {
      bestDist = d;
      best = p;
    }
  }
  return best;
}

export function line(canvas, series, options = {}) {
  const {
    min,
    max,
    xlabel = '原始 bin',
    ylabel = '',
    fixedX = null,
    viewX = null,
    viewY = null,
    yAxisHover = false,
    cursor = null,
    focusX = null,
    hoverX = null,
    fillArea = false,
    phaseAxis = false,
    scatter = false,
    phaseUnitRad = false,
    peakHoldPoints = null,
    peakPoint = null,
    hiddenSet = null,
    highlightKey = null,
    dragBox = null,
    formatY = null,
    formatX = null
  } = options;

  const { ctx: c, w, h } = surface(canvas);
  const visibleSeries = (series || []).filter(s => !(hiddenSet && s.key !== undefined && hiddenSet.has(s.key)));

  const xRangeRef = viewX || fixedX;
  // Compute bounds in one pass without allocating an X and Y array every
  // paint. Fixed-axis trends can skip the bounds pass entirely.
  let xMin = Infinity, xMax = -Infinity, yMin = Infinity, yMax = -Infinity;
  let allMin = Infinity, allMax = -Infinity;
  if (!xRangeRef || (min == null || max == null)) {
    for (const s of visibleSeries) {
      for (const p of s.points || []) {
        if (!finite(p.x)) continue;
        xMin = Math.min(xMin, p.x);
        xMax = Math.max(xMax, p.x);
        if (!finite(p.y)) continue;
        allMin = Math.min(allMin, p.y);
        allMax = Math.max(allMax, p.y);
        if (viewX && (p.x < viewX[0] || p.x > viewX[1])) continue;
        yMin = Math.min(yMin, p.y);
        yMax = Math.max(yMax, p.y);
      }
    }
  }
  if (!finite(yMin)) { yMin = allMin; yMax = allMax; }
  if (peakHoldPoints?.length && min === undefined && max === undefined) {
    for (const p of peakHoldPoints) {
      if (!finite(p?.y) || (viewX && (p.x < viewX[0] || p.x > viewX[1]))) continue;
      yMin = Math.min(yMin, p.y);
      yMax = Math.max(yMax, p.y);
    }
  }

  const hasViewY = Array.isArray(viewY) && viewY.length === 2 && finite(viewY[0]) && finite(viewY[1]) && viewY[1] > viewY[0];
  let lo = hasViewY ? viewY[0] : (min ?? (finite(yMin) ? yMin : 0));
  let hi = hasViewY ? viewY[1] : (max ?? (finite(yMax) ? yMax : 1));
  if (lo === hi) {
    lo -= 1;
    hi += 1;
  } else if (!hasViewY && min === undefined && max === undefined) {
    const pad = (hi - lo) * 0.06;
    if (lo >= 0 && lo - pad < 0) lo = 0;
    else lo -= pad;
    hi += pad;
  }

  let xmin = xRangeRef?.[0] ?? (finite(xMin) ? xMin : 0);
  let xmax = xRangeRef?.[1] ?? (finite(xMax) ? xMax : 1);
  if (xmin === xmax) xmax += 1;

  const ySpan = hi - lo;
  const xSpan = xmax - xmin;

  const lim = phaseUnitRad ? Math.PI : 180;
  const fullPhase = phaseAxis && Math.abs(ySpan - 2 * lim) < 0.05 * lim && Math.abs(lo + lim) < 0.05 * lim;
  let yTicks;
  if (fullPhase) {
    yTicks = [-lim, -lim / 2, 0, lim / 2, lim];
  } else {
    yTicks = niceTicks(lo, hi, 5);
  }

  const yFormatter = formatY || (v => {
    if (phaseAxis && phaseUnitRad) {
      if (Math.abs(v) < 1e-6) return '0';
      if (Math.abs(Math.abs(v) - Math.PI) < 0.02) return (v < 0 ? '−' : '') + 'π';
      if (Math.abs(Math.abs(v) - Math.PI / 2) < 0.02) return (v < 0 ? '−' : '') + 'π/2';
      return v.toFixed(2);
    }
    return defaultFormatY(v, ySpan);
  });

  c.font = '11px ui-monospace, SFMono-Regular, Menlo, monospace';
  let maxTickW = 36;
  const yLabels = yTicks.map(v => {
    const txt = yFormatter(v, ySpan);
    maxTickW = Math.max(maxTickW, c.measureText(txt).width);
    return { v, txt };
  });

  const left = Math.min(Math.max(54, Math.ceil(maxTickW) + 14), Math.floor(w * 0.25));
  const right = w - 14;
  const top = 20;
  const bottom = h - 30;
  const pw = Math.max(20, right - left);
  const ph = Math.max(20, bottom - top);

  // Plot backdrop
  c.fillStyle = '#080e16';
  c.fillRect(left, top, pw, ph);

  // Y-axis interactive hover highlight
  if (yAxisHover) {
    c.fillStyle = 'rgba(84, 216, 207, 0.09)';
    c.fillRect(2, top, Math.max(0, left - 4), ph);
    c.fillStyle = 'rgba(84, 216, 207, 0.75)';
    c.fillRect(left - 2, top, 2, ph);
  }

  // Horizontal grid & Y ticks
  c.lineWidth = 1;
  c.textBaseline = 'middle';
  for (const { v, txt } of yLabels) {
    const y = bottom - ((v - lo) / (hi - lo)) * ph;
    if (y < top - 1 || y > bottom + 1) continue;
    const isZero = Math.abs(v) < ySpan * 1e-6 && lo < 0 && hi > 0;
    c.strokeStyle = isZero ? '#334d63' : '#182534';
    c.setLineDash(isZero ? [4, 4] : []);
    c.beginPath();
    c.moveTo(left, y);
    c.lineTo(right, y);
    c.stroke();
    c.fillStyle = isZero ? '#b7cadb' : '#89a0b5';
    c.fillText(txt, Math.max(4, left - c.measureText(txt).width - 6), y);
  }
  c.setLineDash([]);

  // Vertical grid & X ticks
  const xTicks = niceTicks(xmin, xmax, Math.max(4, Math.min(7, Math.floor(pw / 110))));
  const xFmt = formatX || (v => defaultFormatX(v, xSpan));
  c.textBaseline = 'top';
  for (const xv of xTicks) {
    const x = left + ((xv - xmin) / xSpan) * pw;
    if (x < left - 1 || x > right + 1) continue;
    c.strokeStyle = '#182534';
    c.beginPath();
    c.moveTo(x, top);
    c.lineTo(x, bottom);
    c.stroke();
    const label = xFmt(xv, xSpan);
    const lw = c.measureText(label).width;
    c.fillStyle = '#89a0b5';
    c.fillText(label, Math.min(right - lw, Math.max(left, x - lw / 2)), bottom + 6);
  }

  // Axis labels
  c.font = '11px system-ui, "Noto Sans CJK SC", sans-serif';
  c.textBaseline = 'alphabetic';
  if (ylabel) {
    c.fillStyle = '#9db3c7';
    c.fillText(ylabel, left, top - 6);
  }
  if (xlabel) {
    c.fillStyle = '#7f97ad';
    const xw = c.measureText(xlabel).width;
    c.fillText(xlabel, right - xw, h - 4);
  }

  // Frame border
  c.strokeStyle = '#24374a';
  c.lineWidth = 1;
  c.strokeRect(left + 0.5, top + 0.5, pw - 1, ph - 1);

  // Clipped data area
  c.save();
  c.beginPath();
  c.rect(left, top, pw, ph);
  c.clip();

  const xToPx = x => left + ((x - xmin) / xSpan) * pw;
  const yToPx = y => bottom - ((y - lo) / ySpan) * ph;

  // Peak hold trace
  if (peakHoldPoints?.length) {
    c.save();
    c.strokeStyle = 'rgba(240, 191, 122, 0.52)';
    c.lineWidth = 1.15;
    c.setLineDash([4, 3]);
    c.beginPath();
    let count = 0;
    for (const p of peakHoldPoints) {
      if (!p || !finite(p.x) || !finite(p.y) || p.break) {
        count = 0;
        continue;
      }
      const px = xToPx(p.x);
      const py = yToPx(p.y);
      if (count) c.lineTo(px, py);
      else c.moveTo(px, py);
      count++;
    }
    c.stroke();
    c.restore();
  }

  // Series traces
  const drawArea = fillArea && visibleSeries.length === 1;
  visibleSeries.forEach((s, k) => {
    const color = s.color || colors[k % colors.length];
    const isHighlighted = highlightKey !== null && highlightKey !== undefined && s.key === highlightKey;
    const isDimmed = highlightKey !== null && highlightKey !== undefined && s.key !== highlightKey;

    c.save();
    c.strokeStyle = color;
    c.lineWidth = isHighlighted ? 2.4 : 1.65;
    c.globalAlpha = isDimmed ? 0.2 : 1;

    if (scatter) {
      const size = s.points.length > pw ? 1.35 : 3;
      c.fillStyle = color;
      for (const p of s.points) {
        if (finite(p.x) && finite(p.y)) {
          c.fillRect(xToPx(p.x) - size/2, yToPx(p.y) - size/2, size, size);
        }
      }
      c.restore();
      return;
    }

    // Optional area gradient under single curve
    if (drawArea && s.points?.length) {
      let seg = [];
      const flushArea = () => {
        if (seg.length < 2) {
          seg = [];
          return;
        }
        const grad = c.createLinearGradient(0, top, 0, bottom);
        grad.addColorStop(0, color + '38');
        grad.addColorStop(1, color + '03');
        c.save();
        c.fillStyle = grad;
        c.beginPath();
        c.moveTo(seg[0][0], bottom);
        for (const [ax, ay] of seg) c.lineTo(ax, ay);
        c.lineTo(seg[seg.length - 1][0], bottom);
        c.closePath();
        c.fill();
        c.restore();
        seg = [];
      };
      let lastX = null;
      for (const p of s.points) {
        if (!finite(p.y) || p.break || (lastX !== null && s.gap && Math.abs(p.x - lastX) > s.gap)) {
          flushArea();
        }
        if (finite(p.y)) {
          seg.push([xToPx(p.x), Math.max(top, Math.min(bottom, yToPx(p.y)))]);
        }
        lastX = p.x;
      }
      flushArea();
    }

    c.beginPath();
    let last = null;
    let pts = 0;
    let px = 0;
    let py = 0;
    const endSegment = () => {
      if (pts === 1) c.lineTo(px + 1.2, py);
      pts = 0;
    };
    for (const p of s.points || []) {
      if (!finite(p.y) || p.break || (last !== null && s.gap && Math.abs(p.x - last) > s.gap)) {
        endSegment();
      }
      if (finite(p.y)) {
        px = xToPx(p.x);
        py = yToPx(p.y);
        if (pts) c.lineTo(px, py);
        else c.moveTo(px - 0.5, py);
        pts++;
      }
      last = p.x;
    }
    endSegment();
    c.stroke();
    c.restore();
  });

  // Focused bin indicator
  const focusPos = finite(focusX) ? focusX : (finite(cursor) && !finite(hoverX) ? cursor : null);
  if (finite(focusPos) && focusPos >= xmin && focusPos <= xmax) {
    const fx = xToPx(focusPos);
    c.save();
    c.strokeStyle = 'rgba(84, 216, 207, 0.72)';
    c.lineWidth = 1.2;
    c.setLineDash([4, 3]);
    c.beginPath();
    c.moveTo(fx, top);
    c.lineTo(fx, bottom);
    c.stroke();
    c.setLineDash([]);
    c.fillStyle = '#54d8cf';
    c.beginPath();
    c.moveTo(fx, top + 6);
    c.lineTo(fx - 4, top);
    c.lineTo(fx + 4, top);
    c.closePath();
    c.fill();
    c.restore();
  }

  // Peak marker
  if (peakPoint && finite(peakPoint.x) && finite(peakPoint.y) && peakPoint.x >= xmin && peakPoint.x <= xmax) {
    const px = xToPx(peakPoint.x);
    const py = Math.max(top + 8, Math.min(bottom - 8, yToPx(peakPoint.y)));
    c.save();
    c.fillStyle = '#ffbf69';
    c.strokeStyle = '#091019';
    c.lineWidth = 1.5;
    c.beginPath();
    c.moveTo(px, py - 6);
    c.lineTo(px + 5, py);
    c.lineTo(px, py + 6);
    c.lineTo(px - 5, py);
    c.closePath();
    c.fill();
    c.stroke();
    const label = peakPoint.label ?? `峰值 ${peakPoint.bin ?? ''}`.trim();
    c.font = '10px ui-monospace, monospace';
    const tw = c.measureText(label).width + 8;
    const lx = px + 8 + tw > right ? px - tw - 6 : px + 8;
    const ly = Math.max(top + 4, py - 14);
    c.fillStyle = 'rgba(13, 22, 34, 0.88)';
    c.fillRect(lx, ly, tw, 15);
    c.strokeStyle = 'rgba(255, 191, 105, 0.55)';
    c.lineWidth = 1;
    c.strokeRect(lx, ly, tw, 15);
    c.fillStyle = '#ffd59a';
    c.textBaseline = 'middle';
    c.fillText(label, lx + 4, ly + 7.5);
    c.restore();
  }

  // Hover crosshair + sample dots
  const activeHoverX = finite(hoverX) ? hoverX : (finite(cursor) && !finite(focusX) ? cursor : null);
  if (finite(activeHoverX) && activeHoverX >= xmin && activeHoverX <= xmax) {
    const hx = xToPx(activeHoverX);
    c.save();
    c.strokeStyle = 'rgba(225, 235, 243, 0.45)';
    c.lineWidth = 1;
    c.setLineDash([2, 3]);
    c.beginPath();
    c.moveTo(hx, top);
    c.lineTo(hx, bottom);
    c.stroke();
    c.setLineDash([]);

    visibleSeries.slice(0, 8).forEach((s, k) => {
      const pt = nearestPoint(s.points || [], activeHoverX);
      if (!pt || !finite(pt.y)) return;
      const dotX = xToPx(pt.x);
      const dotY = yToPx(pt.y);
      if (dotY < top || dotY > bottom) return;
      const color = s.color || colors[k % colors.length];
      c.fillStyle = color;
      c.strokeStyle = '#080e16';
      c.lineWidth = 1.5;
      c.beginPath();
      c.arc(dotX, dotY, 3.8, 0, Math.PI * 2);
      c.fill();
      c.stroke();
    });
    c.restore();
  }

  // Drag-zoom selection box
  if (dragBox && finite(dragBox.x0) && finite(dragBox.x1)) {
    const bx0 = Math.max(left, Math.min(right, Math.min(dragBox.x0, dragBox.x1)));
    const bx1 = Math.max(left, Math.min(right, Math.max(dragBox.x0, dragBox.x1)));
    if (bx1 - bx0 > 2) {
      c.save();
      c.fillStyle = 'rgba(84, 216, 207, 0.14)';
      c.fillRect(bx0, top, bx1 - bx0, ph);
      c.strokeStyle = 'rgba(84, 216, 207, 0.85)';
      c.lineWidth = 1;
      c.strokeRect(bx0 + 0.5, top + 0.5, bx1 - bx0 - 1, ph - 1);
      c.restore();
    }
  }

  c.restore();
  return { min: lo, max: hi, xmin, xmax, plot: { left, right, top, bottom, w, h } };
}

export class Heatmap {
  constructor(canvas) {
    this.canvas = canvas;
    this.fallback = null;
    const gl = canvas.getContext('webgl2', { alpha: false, antialias: false });
    if (!gl) {
      this.fallback = canvas.getContext('2d');
      return;
    }
    this.gl = gl;
    const shader = (type, src) => {
      const s = gl.createShader(type);
      gl.shaderSource(s, src);
      gl.compileShader(s);
      if (!gl.getShaderParameter(s, gl.COMPILE_STATUS)) throw Error(gl.getShaderInfoLog(s));
      return s;
    };
    const p = gl.createProgram();
    gl.attachShader(
      p,
      shader(
        gl.VERTEX_SHADER,
        '#version 300 es\nprecision highp float;out vec2 uv;void main(){vec2 q=vec2((gl_VertexID<<1)&2,gl_VertexID&2);uv=vec2(q.x,1.0-q.y);gl_Position=vec4(q*2.0-1.0,0,1);}'
      )
    );
    gl.attachShader(
      p,
      shader(
        gl.FRAGMENT_SHADER,
        '#version 300 es\nprecision highp float;in vec2 uv;out vec4 color;uniform sampler2D image;uniform int n;void main(){vec4 c=texture(image,uv);if(n>1&&n<=32){vec2 f=fract(uv*float(n));if(f.x<0.04||f.y<0.04)c.rgb*=0.72;}color=c;}'
      )
    );
    gl.linkProgram(p);
    if (!gl.getProgramParameter(p, gl.LINK_STATUS)) throw Error(gl.getProgramInfoLog(p));
    gl.useProgram(p);
    this.program = p;
    this.texture = gl.createTexture();
    gl.bindTexture(gl.TEXTURE_2D, this.texture);
    gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_MIN_FILTER, gl.NEAREST);
    gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_MAG_FILTER, gl.NEAREST);
    gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_WRAP_S, gl.CLAMP_TO_EDGE);
    gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_WRAP_T, gl.CLAMP_TO_EDGE);
  }

  draw(rows, mode = 'power', range = null) {
    const width = Math.max(1, rows[0]?.length || 1);
    const height = Math.max(1, rows.length);
    let lo = range?.[0] ?? 0;
    let hi = range?.[1] ?? 1;
    if (mode !== 'phase' && !range) {
      const vals = rows.flat().filter(finite).sort((a, b) => a - b);
      lo = vals[Math.floor(vals.length * 0.05)] ?? 0;
      hi = vals[Math.floor(vals.length * 0.98)] ?? 1;
      if (hi === lo) hi = lo + 1;
    }
    const cmap = mode === 'phase' ? 'twilight' : 'viridis';
    const data = new Uint8ClampedArray(width * height * 4);
    for (let y = 0; y < height; y++) {
      for (let x = 0; x < width; x++) {
        const v = rows[y]?.[x];
        const mapped = finite(v) ? (mode === 'phase' ? v : (v - lo) / (hi - lo || 1)) : null;
        data.set(colormapRGBA(mapped, cmap), (y * width + x) * 4);
      }
    }
    const canvas = this.canvas;
    const w = Math.max(1, canvas.clientWidth), h = Math.max(1, canvas.clientHeight);
    if (canvas.width !== w) canvas.width = w;
    if (canvas.height !== h) canvas.height = h;
    if (this.gl) {
      const g = this.gl;
      g.viewport(0, 0, canvas.width, canvas.height);
      g.useProgram(this.program);
      g.uniform1i(g.getUniformLocation(this.program, 'n'), width);
      g.bindTexture(g.TEXTURE_2D, this.texture);
      g.texImage2D(g.TEXTURE_2D, 0, g.RGBA, width, height, 0, g.RGBA, g.UNSIGNED_BYTE, data);
      g.drawArrays(g.TRIANGLES, 0, 3);
    } else {
      const tmp = this.bitmap ??= new OffscreenCanvas(width, height);
      if (tmp.width !== width) tmp.width = width;
      if (tmp.height !== height) tmp.height = height;
      tmp.getContext('2d').putImageData(new ImageData(data, width, height), 0, 0);
      this.fallback.imageSmoothingEnabled = false;
      this.fallback.drawImage(tmp, 0, 0, canvas.width, canvas.height);
    }
    return { min: lo, max: hi };
  }
}

// One fixed texture per waterfall. New products upload one row, never the
// entire history. Quantiles are sampled from new rows rather than sorting an
// ever-growing history on the browser's render thread.
export class Waterfall {
  constructor(canvas, capacity = 600, mode = 'power') {
    this.canvas = canvas;
    this.capacity = capacity;
    this.limit = Math.min(capacity, 240);
    this.metadata = new Array(capacity);
    this.gaps = new Set();
    this.count = 0;
    this.pendingRows = 0;
    this.mode = mode;
    this.colormap = mode === 'phase' ? 'twilight' : 'inferno';
    this.rangeOverride = null;
    this.width = 0;
    this.next = 0;
    this.sequence = null;
    this.low = 0;
    this.high = 1;
    this.changed = true;
    this.initialized = false;
    this.gl = canvas.getContext('webgl2', { alpha: false, antialias: false });
    if (!this.gl) {
      this.ctx = canvas.getContext('2d');
      return;
    }
    const g = this.gl;
    const shader = (kind, src) => {
      const s = g.createShader(kind);
      g.shaderSource(s, src);
      g.compileShader(s);
      if (!g.getShaderParameter(s, g.COMPILE_STATUS)) throw Error(g.getShaderInfoLog(s));
      return s;
    };
    const p = g.createProgram();
    g.attachShader(
      p,
      shader(
        g.VERTEX_SHADER,
        '#version 300 es\nprecision highp float;out vec2 uv;void main(){vec2 q=vec2((gl_VertexID<<1)&2,gl_VertexID&2);uv=vec2(q.x,1.0-q.y);gl_Position=vec4(q*2.0-1.0,0,1);}'
      )
    );
    g.attachShader(
      p,
      shader(
        g.FRAGMENT_SHADER,
        `#version 300 es
precision highp float;
in vec2 uv;
out vec4 color;
uniform sampler2D image;
uniform int cursor;
uniform int rows;
uniform int visible;
uniform int cols;
uniform int phaseMode;
uniform int colormapId;
uniform vec2 levels;

vec3 ramp(vec3 a, vec3 b, float t) { return mix(a, b, clamp(t, 0.0, 1.0)); }

vec3 inferno(float t) {
  float s = clamp(t, 0.0, 1.0) * 5.0;
  if (s < 1.0) return ramp(vec3(10.,14.,28.)/255., vec3(54.,20.,88.)/255., s);
  if (s < 2.0) return ramp(vec3(54.,20.,88.)/255., vec3(136.,34.,106.)/255., s - 1.0);
  if (s < 3.0) return ramp(vec3(136.,34.,106.)/255., vec3(212.,72.,66.)/255., s - 2.0);
  if (s < 4.0) return ramp(vec3(212.,72.,66.)/255., vec3(247.,152.,36.)/255., s - 3.0);
  return ramp(vec3(247.,152.,36.)/255., vec3(252.,246.,168.)/255., s - 4.0);
}

vec3 viridis(float t) {
  float s = clamp(t, 0.0, 1.0) * 4.0;
  if (s < 1.0) return ramp(vec3(68.,1.,84.)/255., vec3(59.,82.,139.)/255., s);
  if (s < 2.0) return ramp(vec3(59.,82.,139.)/255., vec3(33.,145.,140.)/255., s - 1.0);
  if (s < 3.0) return ramp(vec3(33.,145.,140.)/255., vec3(94.,201.,98.)/255., s - 2.0);
  return ramp(vec3(94.,201.,98.)/255., vec3(253.,231.,37.)/255., s - 3.0);
}

vec3 tealMap(float t) {
  float s = clamp(t, 0.0, 1.0) * 4.0;
  if (s < 1.0) return ramp(vec3(10.,22.,34.)/255., vec3(18.,62.,82.)/255., s);
  if (s < 2.0) return ramp(vec3(18.,62.,82.)/255., vec3(31.,126.,138.)/255., s - 1.0);
  if (s < 3.0) return ramp(vec3(31.,126.,138.)/255., vec3(76.,204.,196.)/255., s - 2.0);
  return ramp(vec3(76.,204.,196.)/255., vec3(216.,250.,246.)/255., s - 3.0);
}

vec3 grayMap(float t) {
  return mix(vec3(16.,22.,30.)/255., vec3(235.,240.,245.)/255., clamp(t, 0.0, 1.0));
}

vec3 twilight(float v) {
  float norm = mod(v + 180.0, 360.0) / 360.0;
  if (norm < 0.0) norm += 1.0;
  float s = norm * 5.0;
  if (s < 1.0) return ramp(vec3(53.,69.,102.)/255., vec3(92.,136.,198.)/255., s);
  if (s < 2.0) return ramp(vec3(92.,136.,198.)/255., vec3(164.,204.,206.)/255., s - 1.0);
  if (s < 3.0) return ramp(vec3(164.,204.,206.)/255., vec3(208.,152.,198.)/255., s - 2.0);
  if (s < 4.0) return ramp(vec3(208.,152.,198.)/255., vec3(146.,92.,154.)/255., s - 3.0);
  return ramp(vec3(146.,92.,154.)/255., vec3(53.,69.,102.)/255., s - 4.0);
}

void main() {
  int y = (cursor + min(visible - 1, int(uv.y * float(visible)))) % rows;
  float v = texelFetch(image, ivec2(min(cols - 1, int(uv.x * float(cols))), y), 0).r;
  if (isnan(v)) {
    color = vec4(30.0/255.0, 41.0/255.0, 54.0/255.0, 1.0);
    return;
  }
  if (phaseMode == 1 || colormapId == 4) {
    color = vec4(twilight(v), 1.0);
    return;
  }
  float t = clamp((v - levels.x) / max(0.0001, levels.y - levels.x), 0.0, 1.0);
  if (colormapId == 1) color = vec4(viridis(t), 1.0);
  else if (colormapId == 2) color = vec4(tealMap(t), 1.0);
  else if (colormapId == 3) color = vec4(grayMap(t), 1.0);
  else color = vec4(inferno(t), 1.0);
}`
      )
    );
    g.linkProgram(p);
    if (!g.getProgramParameter(p, g.LINK_STATUS)) throw Error(g.getProgramInfoLog(p));
    this.program = p;
    this.texture = g.createTexture();
    this.locations = Object.fromEntries(['cursor', 'rows', 'visible', 'cols', 'phaseMode', 'colormapId', 'levels']
      .map(name => [name, g.getUniformLocation(p, name)]));
  }

  setColormap(name) {
    if (this.colormap !== name) {
      this.colormap = name;
      this.changed = true;
    }
  }

  setRangeOverride(range) {
    this.rangeOverride = range;
    this.changed = true;
  }

  get visible() {
    return Math.min(this.count, this.limit);
  }

  get first() {
    return (this.next + this.capacity - this.visible) % this.capacity;
  }

  rowAt(y) {
    const offset = Math.max(0, Math.min(this.visible - 1, Math.floor(y * this.visible)));
    return (this.first + offset) % this.capacity;
  }

  infoAt(y) {
    return this.visible ? this.metadata[this.rowAt(y)] : null;
  }

  sampleAt(normX, normY) {
    if (!this.visible) return null;
    const col = Math.min(this.width - 1, Math.max(0, Math.floor(normX * this.width)));
    const v = this.data[this.rowAt(normY) * this.width + col];
    return finite(v) ? v : null;
  }

  effectiveLevels() {
    if (this.sharedLevels) return this.sharedLevels;
    if (this.rangeOverride && finite(this.rangeOverride[0]) && finite(this.rangeOverride[1])) {
      return this.rangeOverride;
    }
    if (this.mode === 'phase') return [-180, 180];
    if (!this.gl && this.bitmap && this.initialized) {
      const tolerance = (this.high - this.low) * 0.025;
      if (Math.abs(this.rasterLow - this.low) < tolerance && Math.abs(this.rasterHigh - this.high) < tolerance) {
        return [this.rasterLow, this.rasterHigh];
      }
    }
    return [this.low, this.high];
  }

  clear() {
    this.sharedLevels = null;
    this.sequence = null;
    this.count = this.pendingRows = 0;
    this.gaps.clear();
    this.rangeOverride = null;
    this.next = 0;
    this.width = 0;
    this.changed = true;
    this.initialized = false;
    if (this.gl) {
      this.gl.clearColor(30 / 255, 41 / 255, 54 / 255, 1);
      this.gl.clear(this.gl.COLOR_BUFFER_BIT);
    } else if (this.ctx) {
      this.ctx.clearRect(0, 0, this.canvas.width, this.canvas.height);
    }
  }

  // The server samples the latest product at the selected display cadence.
  // A sequence jump is not evidence of dropped packets. Keep sample times and
  // sequence numbers intact, one row per received product, NaN per missing cell.
  push(sequence, values, product = {}) {
    const key = BigInt(sequence);
    if (this.sequence !== null && key <= this.sequence) return false;
    const width = values.length;
    if (!width) return false;
    if (width !== this.width) {
      this.width = width;
      this.next = 0;
      this.sequence = null;
      this.row = new Float32Array(width);
      this.data = new Float32Array(width * this.capacity);
      this.count = this.pendingRows = 0;
      this.gaps.clear();
      this.bitmap = null;
      this.initialized = false;
      if (this.gl) {
        const g = this.gl;
        g.bindTexture(g.TEXTURE_2D, this.texture);
        g.texParameteri(g.TEXTURE_2D, g.TEXTURE_MIN_FILTER, g.NEAREST);
        g.texParameteri(g.TEXTURE_2D, g.TEXTURE_MAG_FILTER, g.NEAREST);
        g.texParameteri(g.TEXTURE_2D, g.TEXTURE_WRAP_S, g.CLAMP_TO_EDGE);
        g.texParameteri(g.TEXTURE_2D, g.TEXTURE_WRAP_T, g.CLAMP_TO_EDGE);
        g.texImage2D(g.TEXTURE_2D, 0, g.R32F, width, this.capacity, 0, g.RED, g.FLOAT, this.data);
      }
    }
    const previous = this.infoAt(1);
    this.gaps.delete(this.next);
    if (previous?.end != null && product.end_sample0 != null) {
      const elapsedMs = Number(BigInt(product.end_sample0) - BigInt(previous.end)) / 320000;
      if (elapsedMs > Math.max(1500, 3 * (product.duration_ms || 0))) this.gaps.add(this.next);
    }
    this.metadata[this.next] = {
      sequence: key.toString(), start: product.start_sample0, end: product.end_sample0,
      skipped: this.sequence === null ? 0n : key - this.sequence - 1n
    };
    const sample = [];
    for (let i = 0; i < width; i++) {
      const v = values[i];
      this.row[i] = finite(v) ? v : NaN;
      if (this.mode === 'power' && finite(v)) sample.push(v);
    }
    if (this.mode === 'power' && sample.length) {
      sample.sort((a, b) => a - b);
      const a = sample[Math.floor(sample.length * 0.05)];
      const b = sample[Math.floor(sample.length * 0.98)];
      this.low = this.initialized ? this.low * 0.96 + a * 0.04 : a;
      this.high = this.initialized ? this.high * 0.96 + b * 0.04 : b;
      if (this.high <= this.low) this.high = this.low + 1;
      this.initialized = true;
    }
    this.data.set(this.row, this.next * width);
    if (this.gl) {
      const g = this.gl;
      g.bindTexture(g.TEXTURE_2D, this.texture);
      g.texSubImage2D(g.TEXTURE_2D, 0, 0, this.next, width, 1, g.RED, g.FLOAT, this.row);
    } else {
      this.pendingRows = Math.min(this.capacity, this.pendingRows + 1);
    }
    this.next = (this.next + 1) % this.capacity;
    this.count = Math.min(this.capacity, this.count + 1);
    this.sequence = key;
    this.changed = true;
    return true;
  }

  // A frequency-unit change must preserve row timestamps and missing samples.
  reorderColumns(columns) {
    if (!this.count || columns.length !== this.width) return;
    for (let k = 0; k < this.count; k++) {
      const start = k * this.width;
      for (let x = 0; x < this.width; x++) this.row[x] = this.data[start + columns[x]];
      this.data.set(this.row, start);
    }
    if (this.gl) {
      const g = this.gl;
      g.bindTexture(g.TEXTURE_2D, this.texture);
      g.texSubImage2D(g.TEXTURE_2D, 0, 0, 0, this.width, this.capacity, g.RED, g.FLOAT, this.data);
    } else {
      this.pendingRows = this.count;
    }
    this.changed = true;
  }

  // Canvas2D keeps a circular raster too. Recolor the history only on palette
  // or significant scale changes, using the same levels as the legend.
  paintRaster(w, h, lo, hi, map) {
    const width = this.width;
    if (!this.bitmap) {
      this.bitmap = new OffscreenCanvas(width, this.capacity);
      this.raster = this.bitmap.getContext('2d');
      this.scanline = this.raster.createImageData(width, 1);
      this.pixels = new Uint32Array(this.scanline.data.buffer);
    }
    if (map !== this.palette) {
      this.palette = map;
      const rgba = new Uint8ClampedArray(1025 * 4);
      for (let i = 0; i < 1024; i++) {
        const v = i / 1023;
        rgba.set(colormapRGBA(map === 'twilight' ? v * 360 - 180 : v, map), i * 4);
      }
      rgba.set(colormapRGBA(null, map), 4096);
      this.lut = new Uint32Array(rgba.buffer);
      this.pendingRows = this.count;
    }
    if (lo !== this.rasterLow || hi !== this.rasterHigh) {
      this.pendingRows = this.count;
      this.rasterLow = lo;
      this.rasterHigh = hi;
    }
    const scale = 1023 / Math.max(0.0001, hi - lo);
    for (let k = this.pendingRows; k > 0; k--) {
      const row = (this.next + this.capacity - k) % this.capacity;
      const start = row * width;
      for (let x = 0; x < width; x++) {
        const v = this.data[start + x];
        this.pixels[x] = this.lut[Number.isFinite(v) ? Math.max(0, Math.min(1023, Math.round((v - lo) * scale))) : 1024];
      }
      this.raster.putImageData(this.scanline, 0, row);
    }
    this.pendingRows = 0;
    this.ctx.imageSmoothingEnabled = false;
    const rows = Math.min(this.visible, this.capacity - this.first);
    const split = Math.round(rows * h / this.visible);
    this.ctx.drawImage(this.bitmap, 0, this.first, width, rows, 0, 0, w, split);
    if (rows < this.visible) this.ctx.drawImage(this.bitmap, 0, 0, width, this.visible - rows, 0, split, w, h - split);
  }

  draw() {
    if (!this.width) return;
    const canvas = this.canvas;
    const w = Math.max(200, canvas.clientWidth);
    const h = Math.max(160, canvas.clientHeight);
    const resized = canvas.width !== w || canvas.height !== h;
    if (resized) {
      canvas.width = w;
      canvas.height = h;
    }
    if (!this.changed && !resized) return;
    const [lo, hi] = this.effectiveLevels();
    const cmapMode = this.mode === 'phase' ? 'twilight' : this.colormap;
    if (this.gl) {
      const g = this.gl;
      const p = this.program;
      g.viewport(0, 0, w, h);
      g.useProgram(p);
      g.bindTexture(g.TEXTURE_2D, this.texture);
      const uniforms = {
        cursor: this.first,
        visible: this.visible,
        rows: this.capacity,
        cols: this.width,
        phaseMode: this.mode === 'phase' ? 1 : 0,
        colormapId: COLORMAP_IDS[cmapMode] ?? 0
      };
      for (const [k, v] of Object.entries(uniforms)) {
        g.uniform1i(this.locations[k], v);
      }
      g.uniform2f(this.locations.levels, lo, hi);
      g.drawArrays(g.TRIANGLES, 0, 3);
    } else {
      this.paintRaster(w, h, lo, hi, cmapMode);
    }
    this.changed = false;
  }

  dispose() {
    if (this.gl) {
      this.gl.deleteTexture(this.texture);
      this.gl.deleteProgram(this.program);
    }
    this.data = null;
    this.pixels = null;
  }
}

export function drawWaterfallOverlay(canvas, {
  bins = [],
  formatX = null,
  xUnit = '',
  focusIndex = -1,
  hoverNorm = null,
  waterfall = null
} = {}) {
  if (!canvas || !canvas.offsetParent) return;
  const { ctx: c, w, h } = surface(canvas);
  const count = bins.length;
  if (!count) return;

  // Mark long intervals at the edge without painting over measured rows.
  if (waterfall?.visible) {
    c.fillStyle = '#ffbf61';
    for (const index of waterfall.gaps) {
      const offset = (index - waterfall.first + waterfall.capacity) % waterfall.capacity;
      if (offset > 0 && offset < waterfall.visible) {
        c.fillRect(0, Math.round(offset * (h - 22) / waterfall.visible) - 1, 12, 3);
      }
    }
  }

  // Focus vertical guide
  if (focusIndex >= 0 && focusIndex < count) {
    const fx = ((focusIndex + 0.5) / count) * w;
    c.save();
    c.strokeStyle = 'rgba(84, 216, 207, 0.78)';
    c.lineWidth = 1.25;
    c.setLineDash([5, 4]);
    c.beginPath();
    c.moveTo(fx, 0);
    c.lineTo(fx, h - 22);
    c.stroke();
    c.restore();
  }

  // Hover crosshair
  if (hoverNorm && finite(hoverNorm.x) && finite(hoverNorm.y)) {
    const hx = hoverNorm.x * w;
    const hy = hoverNorm.y * (h - 22);
    c.save();
    c.strokeStyle = 'rgba(225, 235, 243, 0.6)';
    c.lineWidth = 1;
    c.setLineDash([3, 3]);
    c.beginPath();
    c.moveTo(hx, 0);
    c.lineTo(hx, h - 22);
    c.moveTo(0, hy);
    c.lineTo(w, hy);
    c.stroke();
    c.restore();
  }

  // Bottom frequency axis strip
  const barH = 22;
  c.fillStyle = 'rgba(7, 12, 18, 0.82)';
  c.fillRect(0, h - barH, w, barH);
  c.strokeStyle = 'rgba(56, 82, 102, 0.7)';
  c.lineWidth = 1;
  c.beginPath();
  c.moveTo(0, h - barH + 0.5);
  c.lineTo(w, h - barH + 0.5);
  c.stroke();

  c.font = '11px ui-monospace, monospace';
  c.textBaseline = 'middle';
  const tickCount = Math.max(3, Math.min(7, Math.floor(w / 140)));
  for (let i = 0; i < tickCount; i++) {
    const idx = Math.min(count - 1, Math.round((i / (tickCount - 1)) * (count - 1)));
    const x = ((idx + 0.5) / count) * w;
    const label = formatX ? formatX(bins[idx]) : String(bins[idx]);
    const lw = c.measureText(label).width;
    c.strokeStyle = 'rgba(156, 175, 191, 0.55)';
    c.beginPath();
    c.moveTo(x, h - barH);
    c.lineTo(x, h - barH + 4);
    c.stroke();
    c.fillStyle = '#c5d4e2';
    c.fillText(label, Math.min(w - lw - 6, Math.max(6, x - lw / 2)), h - barH / 2 + 1);
  }
  if (xUnit) {
    c.font = '10px system-ui, "Noto Sans CJK SC", sans-serif';
    const uw = c.measureText(xUnit).width;
    c.fillStyle = 'rgba(13, 22, 34, 0.86)';
    c.fillRect(w - uw - 12, 6, uw + 8, 16);
    c.fillStyle = '#9db3c7';
    c.fillText(xUnit, w - uw - 8, 14);
  }
}

export function phasor(canvas, points) {
  const { ctx: c, w, h } = surface(canvas);
  const cx = w / 2;
  const cy = h / 2;
  const r = Math.min(w, h) * 0.35;

  // Radial background glow
  const bg = c.createRadialGradient(cx, cy, 2, cx, cy, r);
  bg.addColorStop(0, '#101d2c');
  bg.addColorStop(1, '#09111b');
  c.fillStyle = bg;
  c.beginPath();
  c.arc(cx, cy, r, 0, Math.PI * 2);
  c.fill();

  // Concentric rings
  c.lineWidth = 1;
  for (const frac of [0.25, 0.5, 0.75, 1]) {
    c.strokeStyle = frac === 1 ? '#365068' : '#1d2f42';
    c.setLineDash(frac === 1 ? [] : [3, 3]);
    c.beginPath();
    c.arc(cx, cy, r * frac, 0, Math.PI * 2);
    c.stroke();
  }
  c.setLineDash([]);

  // Axes & 45-deg spokes
  c.strokeStyle = '#243a4e';
  c.beginPath();
  c.moveTo(cx - r, cy);
  c.lineTo(cx + r, cy);
  c.moveTo(cx, cy - r);
  c.lineTo(cx, cy + r);
  const diag = r * Math.SQRT1_2;
  c.moveTo(cx - diag, cy - diag);
  c.lineTo(cx + diag, cy + diag);
  c.moveTo(cx - diag, cy + diag);
  c.lineTo(cx + diag, cy - diag);
  c.stroke();

  // Cardinal labels
  c.fillStyle = '#8aa1b6';
  c.font = '11px ui-monospace, monospace';
  c.textBaseline = 'middle';
  c.fillText('0°', cx + r + 6, cy);
  c.fillText('±180°', Math.max(2, cx - r - 36), cy);
  c.textBaseline = 'alphabetic';
  c.fillText('+90°', cx - 14, cy - r - 6);
  c.textBaseline = 'top';
  c.fillText('−90°', cx - 14, cy + r + 5);

  let arrows = 0;
  const placedLabels = [];
  (points || []).forEach((p, i) => {
    if (
      !p?.mean ||
      !finite(p.coherence) ||
      !p.mean.every(finite) ||
      p.mean.every(v => v === 0) ||
      (p.count !== undefined && BigInt(p.count) === 0n)
    ) {
      return;
    }
    const a = Math.atan2(p.mean[1], p.mean[0]);
    const len = Math.max(0, Math.min(p.coherence, 1));
    const x = cx + r * len * Math.cos(a);
    const y = cy - r * len * Math.sin(a);
    const color = colors[(p.target ?? i) % colors.length];

    c.save();
    c.strokeStyle = color;
    c.fillStyle = color;
    c.lineWidth = 2.4;
    c.beginPath();
    c.moveTo(cx, cy);
    c.lineTo(x, y);
    c.stroke();

    c.beginPath();
    c.moveTo(x, y);
    c.lineTo(x - 9 * Math.cos(a - 0.42), y + 9 * Math.sin(a - 0.42));
    c.lineTo(x - 9 * Math.cos(a + 0.42), y + 9 * Math.sin(a + 0.42));
    c.closePath();
    c.fill();

    // Tip ring
    c.beginPath();
    c.arc(x, y, 2.5, 0, Math.PI * 2);
    c.fill();

    const text = p.label ?? `T${p.target ?? i}`;
    c.font = '11px ui-monospace, monospace';
    let lx = x + (Math.cos(a) >= 0 ? 7 : -c.measureText(text).width - 9);
    let ly = y + (Math.sin(a) >= 0 ? -9 : 12);
    for (const prev of placedLabels) {
      if (Math.abs(lx - prev.lx) < 28 && Math.abs(ly - prev.ly) < 13) {
        ly += 13;
      }
    }
    placedLabels.push({ lx, ly });
    c.fillStyle = 'rgba(9, 17, 27, 0.85)';
    c.fillRect(lx - 2, ly - 10, c.measureText(text).width + 4, 13);
    c.fillStyle = color;
    c.textBaseline = 'alphabetic';
    c.fillText(text, lx, ly);
    c.restore();
    arrows++;
  });

  // Origin pin
  c.fillStyle = '#dce8f5';
  c.beginPath();
  c.arc(cx, cy, 2.8, 0, Math.PI * 2);
  c.fill();

  canvas.dataset.arrows = String(arrows);
}

export function sparkline(canvas, values, { color = '#54d8cf' } = {}) {
  if (!canvas || !canvas.offsetParent) return;
  const { ctx: c, w, h } = surface(canvas);
  const pts = (values || []).filter(finite);
  if (pts.length < 2) return;
  const hi = Math.max(1, ...pts) * 1.1;
  const pad = 4;
  const pw = w - pad * 2;
  const ph = h - pad * 2;

  const coords = pts.map((v, i) => [
    pad + (i / (pts.length - 1)) * pw,
    pad + ph - (v / hi) * ph
  ]);

  const grad = c.createLinearGradient(0, pad, 0, pad + ph);
  grad.addColorStop(0, color + '44');
  grad.addColorStop(1, color + '04');
  c.fillStyle = grad;
  c.beginPath();
  c.moveTo(coords[0][0], pad + ph);
  for (const [x, y] of coords) c.lineTo(x, y);
  c.lineTo(coords[coords.length - 1][0], pad + ph);
  c.closePath();
  c.fill();

  c.strokeStyle = color;
  c.lineWidth = 1.6;
  c.beginPath();
  coords.forEach(([x, y], i) => (i ? c.lineTo(x, y) : c.moveTo(x, y)));
  c.stroke();

  const last = coords[coords.length - 1];
  c.fillStyle = color;
  c.beginPath();
  c.arc(last[0], last[1], 2.5, 0, Math.PI * 2);
  c.fill();
}
