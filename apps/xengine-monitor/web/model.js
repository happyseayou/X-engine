export const finite=x=>typeof x==='number'&&Number.isFinite(x);
export const phase=(re,im)=>finite(re)&&finite(im)&&(re!==0||im!==0)?Math.atan2(im,re)*180/Math.PI:null;
export const wrap=x=>((x+180)%360+360)%360-180;
export function oriented(cell,reference,target){if(!cell?.mean)return null;return phase(cell.mean[0],cell.mean[1]*(target>reference?-1:1));}
export function relativeSeconds(value,anchor){return Number(BigInt(value)-BigInt(anchor))/320000000;}
export function quality(cell,expected){return cell&&BigInt(cell.count)>0n?Math.min(1,Number(BigInt(cell.count))/Number(expected||1)):0;}
export class History {
  constructor(limit=3000,budget=48*1024*1024){this.limit=limit;this.budget=budget;this.bytes=0;this.sizes=[];this.rows=[];this.key='';}
  clear(){this.rows=[];this.sizes=[];this.bytes=0;this.key='';}
  push(frame,identity){
    if(this.key!==identity){this.clear();this.key=identity;}
    const estimate=v=>typeof v==='string'?v.length*2+24:Array.isArray(v)?32+v.reduce((sum,x)=>sum+estimate(x),0):v&&typeof v==='object'?48+Object.entries(v).reduce((sum,[k,x])=>sum+k.length*2+estimate(x),0):16;
    const size=estimate(frame);if(size>this.budget)return false;
    const last=this.rows.at(-1);
    if(last?.start_sample0===frame.start_sample0){this.bytes+=size-this.sizes.at(-1);this.sizes[this.sizes.length-1]=size;this.rows[this.rows.length-1]=frame;while(this.bytes>this.budget&&this.rows.length>1){this.rows.shift();this.bytes-=this.sizes.shift();}return false;}
    if(last&&BigInt(frame.start_sample0)<BigInt(last.start_sample0))return false;
    this.rows.push(frame);this.sizes.push(size);this.bytes+=size;while(this.rows.length>this.limit||this.bytes>this.budget){this.rows.shift();this.bytes-=this.sizes.shift();}return true;
  }
}
export function trend(rows,reference,target,focus,unwrapped=false){
  if(!rows.length)return[];const anchor=rows.at(-1).end_sample0;let prev=null,offset=0,lastEnd=null,lastContext=null;
  return rows.map(row=>{
    const cell=row.matrix.find(p=>p.i===Math.min(reference,target)&&p.j===Math.max(reference,target));
    let value=oriented(cell,reference,target);
    const context=row.model_key??JSON.stringify(row.contexts?.valid_runs?.map(v=>[v.block,v.contexts,v.output_scales]));
    const gap=lastEnd!==null&&row.start_sample0!==lastEnd;
    if(gap||context!==lastContext||!finite(value)||cell?.flags){prev=null;offset=0;}
    const discontinuity=gap||lastContext!==null&&context!==lastContext;
    if(unwrapped&&finite(value)) {if(prev!==null)offset+=wrap(value-prev)-(value-prev);prev=value;value+=offset;}
    lastEnd=row.end_sample0;lastContext=context;
    return {x:relativeSeconds(row.end_sample0,anchor),y:value,break:discontinuity||!finite(value)||Boolean(cell?.flags)};
  });
}
export function frequency(bin,c,input=0){const sense=c.instrument?.[input]?.analytic_sense;return c.center_hz+(sense===-1?-1:1)*(bin<2048?bin:bin-4096)*c.sample_rate_hz/4096;}

// A quicklook is a sequence of sampled bursts, not a continuous 30 Hz feed.
// Keep the measured frames; never invent missing spectra between bursts.
export function previewWaterfall(rows,input,seconds=60){
 if(!rows.length)return {rows:[],frames:0,span:0};
 const end=rows.at(-1).end_sample0;
 const visible=rows.filter(r=>relativeSeconds(r.end_sample0,end)>=-seconds);
 return {rows:visible.map(r=>r.power.find(p=>p.input===input)?.db||r.bins.map(()=>null)),frames:visible.length,span:visible.length?relativeSeconds(visible.at(-1).end_sample0,visible[0].start_sample0):0};
}
export function receiveCounters(status){
 const r=status?.receive_integrity;
 const exact=v=>typeof v==='string'&&/^\d+$/.test(v)?v:typeof v==='number'&&Number.isSafeInteger(v)&&v>=0?String(v):null;
 const kernel=exact(r?.kernel_drops),ring=exact(r?.user_ring_drops);
 return {kernel,ring,known_drops:kernel!==null&&ring!==null?(BigInt(kernel)+BigInt(ring)).toString():null,
 received:exact(status?.packets),duplicates:exact(r?.duplicates_or_late),late:exact(status?.late_packets),quarantined:exact(status?.quarantined_packets),preroll:exact(r?.discarded_predeclared_preroll_packets)};
}

export function dataUTC(sample0,c){
 const b=String(c.boards?.[0]?.board_id),m=c.sky_time?.boards?.[b];if(!m)return null;
 const raw=BigInt(sample0)+BigInt(c.raw_sample0_offsets?.[b]||'0');
 const ns=BigInt(m.anchor_utc_ns)+(raw-BigInt(m.anchor_raw_sample0))*1000000000n/320000000n;
 return new Date(Number(ns/1000000n)).toISOString();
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

// Mirror monitor.rs: merge adjacent raw bins within a SPEC block and publish
// the middle bin. Transport thinning samples whole groups, not wider means.
export function spectrumGroups(rawBins, from = -Infinity, to = Infinity) {
  const bins = rawBins.filter(b => b >= from && b <= to);
  const width = Math.max(1, Math.ceil(bins.length / 512));
  const groups = new Map();
  for (let i = 0; i < bins.length;) {
    let end = i;
    while (end + 1 < bins.length && end + 1 - i < width &&
        bins[end + 1] === bins[end] + 1 && bins[end + 1] % 256 !== 0) end++;
    groups.set(bins[Math.ceil((i + end) / 2)], { start: bins[i], end: bins[end] });
    i = end + 1;
  }
  return { baseWidth: width, rawCount: bins.length, groups };
}

export function binGroupBounds(bin, width, ownedSet = null) {
 if (!finite(bin) || !finite(width) || width <= 1) return { start: bin, end: bin };
 const b0 = Math.floor(bin / 256) * 256;
 const b1 = b0 + 255;
 const half = Math.floor(width / 2);
 let start = Math.max(b0, bin - half);
 let end = Math.min(b1, start + width - 1);
 if (ownedSet && ownedSet.size) {
  while (start < bin && !ownedSet.has(start)) start++;
  while (end > bin && !ownedSet.has(end)) end--;
 }
 return { start, end };
}

export function computeZoomRawRange(rawBins, xOfBin, viewMin, viewMax, manualBounds = null) {
 if (!Array.isArray(rawBins) || !rawBins.length || !finite(viewMin) || !finite(viewMax)) return null;
 const lo = Math.min(viewMin, viewMax);
 const hi = Math.max(viewMin, viewMax);
 const baseBins = manualBounds
  ? rawBins.filter(b => b >= manualBounds.from && b <= manualBounds.to)
  : rawBins;
 if (baseBins.length <= 1) return null;
 const sorted = baseBins
  .map(b => ({ b, x: xOfBin(b) }))
  .filter(p => finite(p.x))
  .sort((a, b) => a.x - b.x);
 if (!sorted.length) return null;
 let i0 = -1, i1 = -1;
 for (let i = 0; i < sorted.length; i++) {
  if (sorted[i].x >= lo && sorted[i].x <= hi) {
   if (i0 === -1) i0 = i;
   i1 = i;
  }
 }
 if (i0 === -1) return null;
 const padTol = Math.max(1e-9, (hi - lo) * 0.25);
 if (i0 > 0 && Math.abs(sorted[i0].x - sorted[i0 - 1].x) <= padTol) i0--;
 if (i1 < sorted.length - 1 && Math.abs(sorted[i1 + 1].x - sorted[i1].x) <= padTol) i1++;
 let rawLo = Infinity, rawHi = -Infinity;
 for (let i = i0; i <= i1; i++) {
  if (sorted[i].b < rawLo) rawLo = sorted[i].b;
  if (sorted[i].b > rawHi) rawHi = sorted[i].b;
 }
 let covered = 0;
 for (const b of baseBins) {
  if (b >= rawLo && b <= rawHi) covered++;
 }
 if (covered === 0 || covered >= baseBins.length) return null;
 return {
  from: rawLo,
  to: rawHi,
  count: covered,
  baseWidth: Math.max(1, Math.ceil(covered / 512))
 };
}
