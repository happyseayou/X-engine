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
