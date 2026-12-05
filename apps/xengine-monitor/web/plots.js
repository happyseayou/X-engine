import {finite} from './model.js';
const colors=['#50d7cf','#f6ba69','#b3a1ff','#f280aa'];export {colors};
function surface(canvas){const dpr=Math.min(devicePixelRatio||1,2),w=Math.max(200,canvas.clientWidth),h=Math.max(140,canvas.clientHeight);if(canvas.width!==Math.round(w*dpr)||canvas.height!==Math.round(h*dpr)){canvas.width=Math.round(w*dpr);canvas.height=Math.round(h*dpr);}const ctx=canvas.getContext('2d');ctx.setTransform(dpr,0,0,dpr,0,0);ctx.clearRect(0,0,w,h);return {ctx,w,h};}
export function line(canvas,series,{min,max,xlabel='原始 bin',ylabel='',fixedX=null}={}){
 const {ctx:c,w,h}=surface(canvas),left=58,right=w-16,top=16,bottom=h-32;
 const xs=series.flatMap(s=>s.points.filter(p=>finite(p.x)).map(p=>p.x)),ys=series.flatMap(s=>s.points.filter(p=>finite(p.y)).map(p=>p.y));
 let lo=min??(ys.length?ys.reduce((a,b)=>Math.min(a,b),Infinity):0),hi=max??(ys.length?ys.reduce((a,b)=>Math.max(a,b),-Infinity):1);if(lo===hi){lo-=1;hi+=1;}
 let xmin=fixedX?.[0]??(xs.length?xs.reduce((a,b)=>Math.min(a,b),Infinity):0),xmax=fixedX?.[1]??(xs.length?xs.reduce((a,b)=>Math.max(a,b),-Infinity):1);if(xmin===xmax)xmax+=1;
 c.font='12px system-ui';c.strokeStyle='#263b4b';c.fillStyle='#9cafbf';c.lineWidth=1;
 for(let i=0;i<=4;i++){const y=top+(bottom-top)*i/4;c.beginPath();c.moveTo(left,y);c.lineTo(right,y);c.stroke();c.fillText((hi-(hi-lo)*i/4).toFixed(hi-lo<3?2:0),5,y+4);}
 c.fillText(ylabel,left,12);c.fillText(xlabel,right-c.measureText(xlabel).width,h-5);
 c.fillText(xmin.toFixed(Math.abs(xmax-xmin)<10?2:0),left,bottom+17);const label=xmax.toFixed(Math.abs(xmax-xmin)<10?2:0);c.fillText(label,right-c.measureText(label).width,bottom+17);
 c.save();c.beginPath();c.rect(left,top,right-left,bottom-top);c.clip();
 series.forEach((s,k)=>{c.strokeStyle=s.color||colors[k%colors.length];c.lineWidth=1.5;c.beginPath();let open=false,last=null;
 for(const p of s.points){if(!finite(p.y)||p.break||last!==null&&s.gap&&Math.abs(p.x-last)>s.gap){open=false;}if(finite(p.y)){const x=left+(p.x-xmin)/(xmax-xmin)*(right-left),y=bottom-(p.y-lo)/(hi-lo)*(bottom-top);if(open)c.lineTo(x,y);else c.moveTo(x,y);open=true;}last=p.x;}c.stroke();});c.restore();
}
function rgba(v,mode){if(!finite(v))return [38,48,59,255];if(mode==='phase'){const hue=(v+180)/360*6;const x=1-Math.abs(hue%2-1);const a=hue<1?[1,x,0]:hue<2?[x,1,0]:hue<3?[0,1,x]:hue<4?[0,x,1]:hue<5?[x,0,1]:[1,0,x];return [...a.map(x=>Math.round(50+185*x)),255];}const t=Math.max(0,Math.min(1,v));return [Math.round(27+200*t),Math.round(48+175*t),Math.round(90+35*(1-t)),255];}
export class Heatmap {
 constructor(canvas){this.canvas=canvas;this.fallback=null;let gl=canvas.getContext('webgl2',{alpha:false,antialias:false});if(!gl){this.fallback=canvas.getContext('2d');return;}this.gl=gl;
 const shader=(type,src)=>{const s=gl.createShader(type);gl.shaderSource(s,src);gl.compileShader(s);if(!gl.getShaderParameter(s,gl.COMPILE_STATUS))throw Error(gl.getShaderInfoLog(s));return s;};
 const p=gl.createProgram();gl.attachShader(p,shader(gl.VERTEX_SHADER,'#version 300 es\nprecision highp float;out vec2 uv;void main(){vec2 q=vec2((gl_VertexID<<1)&2,gl_VertexID&2);uv=vec2(q.x,1.0-q.y);gl_Position=vec4(q*2.0-1.0,0,1);}'));gl.attachShader(p,shader(gl.FRAGMENT_SHADER,'#version 300 es\nprecision highp float;in vec2 uv;out vec4 color;uniform sampler2D image;void main(){color=texture(image,uv);}'));gl.linkProgram(p);if(!gl.getProgramParameter(p,gl.LINK_STATUS))throw Error(gl.getProgramInfoLog(p));gl.useProgram(p);this.program=p;this.texture=gl.createTexture();gl.bindTexture(gl.TEXTURE_2D,this.texture);gl.texParameteri(gl.TEXTURE_2D,gl.TEXTURE_MIN_FILTER,gl.NEAREST);gl.texParameteri(gl.TEXTURE_2D,gl.TEXTURE_MAG_FILTER,gl.NEAREST);gl.texParameteri(gl.TEXTURE_2D,gl.TEXTURE_WRAP_S,gl.CLAMP_TO_EDGE);gl.texParameteri(gl.TEXTURE_2D,gl.TEXTURE_WRAP_T,gl.CLAMP_TO_EDGE);
 }
 draw(rows,mode='power',range=null){const width=Math.max(1,rows[0]?.length||1),height=Math.max(1,rows.length);let lo=range?.[0]??0,hi=range?.[1]??1;if(mode==='power'&&!range){const vals=rows.flat().filter(finite).sort((a,b)=>a-b);lo=vals[Math.floor(vals.length*.05)]??0;hi=vals[Math.floor(vals.length*.98)]??1;if(hi===lo)hi=lo+1;}
 const data=new Uint8ClampedArray(width*height*4);for(let y=0;y<height;y++)for(let x=0;x<width;x++){const v=rows[y]?.[x];data.set(rgba(finite(v)?(mode==='phase'?v:(v-lo)/(hi-lo)):null,mode),(y*width+x)*4);}
 const canvas=this.canvas;canvas.width=Math.max(200,canvas.clientWidth);canvas.height=Math.max(160,canvas.clientHeight);
 if(this.gl){const g=this.gl;g.viewport(0,0,canvas.width,canvas.height);g.useProgram(this.program);g.bindTexture(g.TEXTURE_2D,this.texture);g.texImage2D(g.TEXTURE_2D,0,g.RGBA,width,height,0,g.RGBA,g.UNSIGNED_BYTE,data);g.drawArrays(g.TRIANGLES,0,3);}else{const tmp=new OffscreenCanvas(width,height);tmp.getContext('2d').putImageData(new ImageData(data,width,height),0,0);this.fallback.imageSmoothingEnabled=false;this.fallback.drawImage(tmp,0,0,canvas.width,canvas.height);}return {min:lo,max:hi};
 }
}
export function phasor(canvas,points){const {ctx:c,w,h}=surface(canvas),cx=w/2,cy=h/2,r=Math.min(w,h)*.36;c.strokeStyle='#344b60';c.lineWidth=1;c.beginPath();c.arc(cx,cy,r,0,Math.PI*2);c.moveTo(cx-r,cy);c.lineTo(cx+r,cy);c.moveTo(cx,cy-r);c.lineTo(cx,cy+r);c.stroke();points.forEach((p,i)=>{if(!p?.mean)return;const a=Math.atan2(p.mean[1],p.mean[0]),len=finite(p.coherence)?Math.min(p.coherence,1):.8;c.strokeStyle=colors[i%4];c.lineWidth=3;c.beginPath();c.moveTo(cx,cy);c.lineTo(cx+r*len*Math.cos(a),cy-r*len*Math.sin(a));c.stroke();});c.fillStyle='#9cafbf';c.font='12px system-ui';c.fillText('0°',cx+r+5,cy);c.fillText('+90°',cx-16,cy-r-9);}
