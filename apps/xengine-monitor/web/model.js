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
export function frequency(bin,c){return c.center_hz+(bin<2048?bin:bin-4096)*c.sample_rate_hz/4096;}
