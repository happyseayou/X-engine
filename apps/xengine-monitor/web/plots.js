import {finite} from './model.js';
const colors=Array.from({length:256},(_,i)=>`hsl(${(i*137.508)%360} 72% 68%)`);export {colors};
// Wrapped phase has the same color at both ends of the scale.
const phaseColors=[[53,69,102],[101,137,210],[166,199,201],[180,120,182],[53,69,102]];
function surface(canvas){const dpr=Math.min(devicePixelRatio||1,2),w=Math.max(200,canvas.clientWidth),h=Math.max(140,canvas.clientHeight);if(canvas.width!==Math.round(w*dpr)||canvas.height!==Math.round(h*dpr)){canvas.width=Math.round(w*dpr);canvas.height=Math.round(h*dpr);}const ctx=canvas.getContext('2d');ctx.setTransform(dpr,0,0,dpr,0,0);ctx.clearRect(0,0,w,h);return {ctx,w,h};}
export function line(canvas,series,{min,max,xlabel='原始 bin',ylabel='',fixedX=null,cursor=null}={}){
 const {ctx:c,w,h}=surface(canvas),left=58,right=w-16,top=16,bottom=h-32;
 const xs=series.flatMap(s=>s.points.filter(p=>finite(p.x)).map(p=>p.x)),ys=series.flatMap(s=>s.points.filter(p=>finite(p.y)).map(p=>p.y));
 let lo=min??(ys.length?ys.reduce((a,b)=>Math.min(a,b),Infinity):0),hi=max??(ys.length?ys.reduce((a,b)=>Math.max(a,b),-Infinity):1);if(lo===hi){lo-=1;hi+=1;}
 let xmin=fixedX?.[0]??(xs.length?xs.reduce((a,b)=>Math.min(a,b),Infinity):0),xmax=fixedX?.[1]??(xs.length?xs.reduce((a,b)=>Math.max(a,b),-Infinity):1);if(xmin===xmax)xmax+=1;
 c.font='12px system-ui';c.strokeStyle='#263b4b';c.fillStyle='#9cafbf';c.lineWidth=1;
 for(let i=0;i<=4;i++){const y=top+(bottom-top)*i/4;c.beginPath();c.moveTo(left,y);c.lineTo(right,y);c.stroke();c.fillText((hi-(hi-lo)*i/4).toFixed(hi-lo<3?2:0),5,y+4);}
 c.fillText(ylabel,left,12);c.fillText(xlabel,right-c.measureText(xlabel).width,h-5);
 for(let i=0;i<=4;i++){
  const x=left+(right-left)*i/4,label=(xmin+(xmax-xmin)*i/4).toFixed(Math.abs(xmax-xmin)<10?2:0);
  c.beginPath();c.moveTo(x,top);c.lineTo(x,bottom);c.stroke();
  c.fillText(label,Math.min(right-c.measureText(label).width,Math.max(left,x-c.measureText(label).width/2)),bottom+17);
 }
 c.save();c.beginPath();c.rect(left,top,right-left,bottom-top);c.clip();
 series.forEach((s,k)=>{
  c.strokeStyle=s.color||colors[k%colors.length];c.lineWidth=1.5;c.beginPath();
  let last=null,points=0,x=0,y=0;
  function endSegment(){
   if(points===1) c.lineTo(x+1,y);
   points=0;
  }
  for(const p of s.points){
   if(!finite(p.y)||p.break||last!==null&&s.gap&&Math.abs(p.x-last)>s.gap) endSegment();
   if(finite(p.y)){
    x=left+(p.x-xmin)/(xmax-xmin)*(right-left);
    y=bottom-(p.y-lo)/(hi-lo)*(bottom-top);
    if(points) c.lineTo(x,y);else c.moveTo(x-0.5,y);
    points++;
   }
   last=p.x;
  }
  endSegment();c.stroke();
 });
 if(finite(cursor)&&cursor>=xmin&&cursor<=xmax){
  const x=left+(cursor-xmin)/(xmax-xmin)*(right-left);
  c.strokeStyle='#54d8cf';c.lineWidth=1;c.beginPath();c.moveTo(x,top);c.lineTo(x,bottom);c.stroke();
 }
 c.restore();
 return {min:lo,max:hi};
}
function rgba(v,mode){if(!finite(v))return [38,48,59,255];if(mode==='phase'){const step=Math.max(0,Math.min(4,(v+180)/90)),i=Math.min(3,Math.floor(step));return [...phaseColors[i].map((start,k)=>Math.round(start+(phaseColors[i+1][k]-start)*(step-i))),255];}const t=Math.max(0,Math.min(1,v));return [Math.round(27+200*t),Math.round(48+175*t),Math.round(90+35*(1-t)),255];}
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
// One fixed texture per waterfall. New products upload one row, never the
// entire history. Quantiles are sampled from new rows rather than sorting an
// ever-growing history on the browser's render thread.
export class Waterfall {
 constructor(canvas,capacity=600,mode='power'){
  this.canvas=canvas;this.capacity=capacity;this.mode=mode;this.width=0;this.next=0;this.sequence=null;this.low=0;this.high=1;this.changed=true;
  this.gl=canvas.getContext('webgl2',{alpha:false,antialias:false});
  if(!this.gl){this.ctx=canvas.getContext('2d');return;}
  const g=this.gl,shader=(kind,src)=>{const s=g.createShader(kind);g.shaderSource(s,src);g.compileShader(s);if(!g.getShaderParameter(s,g.COMPILE_STATUS))throw Error(g.getShaderInfoLog(s));return s;};
  const p=g.createProgram();g.attachShader(p,shader(g.VERTEX_SHADER,'#version 300 es\nprecision highp float;out vec2 uv;void main(){vec2 q=vec2((gl_VertexID<<1)&2,gl_VertexID&2);uv=vec2(q.x,1.0-q.y);gl_Position=vec4(q*2.0-1.0,0,1);}'));
  g.attachShader(p,shader(g.FRAGMENT_SHADER,'#version 300 es\nprecision highp float;in vec2 uv;out vec4 color;uniform sampler2D image;uniform int cursor;uniform int rows;uniform int cols;uniform int phaseMode;uniform vec2 levels;void main(){int y=(cursor+min(rows-1,int(uv.y*float(rows))))%rows;float v=texelFetch(image,ivec2(min(cols-1,int(uv.x*float(cols))),y),0).r;if(isnan(v)){color=vec4(.15,.19,.23,1.);return;}if(phaseMode==1){float h=(v+180.)/60.;vec3 rgb=clamp(abs(mod(h+vec3(0,4,2),6.)-3.)-1.,0.,1.);color=vec4(.2+.72*rgb,1.);}else{float t=clamp((v-levels.x)/max(.001,levels.y-levels.x),0.,1.);color=vec4((vec3(27,48,125)+t*vec3(200,175,-35))/255.,1.);}}'));
  g.linkProgram(p);if(!g.getProgramParameter(p,g.LINK_STATUS))throw Error(g.getProgramInfoLog(p));this.program=p;this.texture=g.createTexture();
 }
 clear(){this.sequence=null;this.next=0;this.width=0;this.changed=true;this.initialized=false;if(this.gl){this.gl.clearColor(.15,.19,.23,1);this.gl.clear(this.gl.COLOR_BUFFER_BIT);}else this.ctx.clearRect(0,0,this.canvas.width,this.canvas.height);}
 push(sequence,values){
  const key=BigInt(sequence);if(this.sequence!==null&&key<=this.sequence)return false;
  const width=values.length;if(!width)return false;
  if(width!==this.width){this.width=width;this.next=0;this.sequence=null;this.row=new Float32Array(width);this.empty=new Float32Array(width).fill(NaN);this.data=new Float32Array(width*this.capacity).fill(NaN);this.initialized=false;
   if(this.gl){const g=this.gl;g.bindTexture(g.TEXTURE_2D,this.texture);g.texParameteri(g.TEXTURE_2D,g.TEXTURE_MIN_FILTER,g.NEAREST);g.texParameteri(g.TEXTURE_2D,g.TEXTURE_MAG_FILTER,g.NEAREST);g.texParameteri(g.TEXTURE_2D,g.TEXTURE_WRAP_S,g.CLAMP_TO_EDGE);g.texParameteri(g.TEXTURE_2D,g.TEXTURE_WRAP_T,g.CLAMP_TO_EDGE);g.texImage2D(g.TEXTURE_2D,0,g.R32F,width,this.capacity,0,g.RED,g.FLOAT,this.data);}
  }
  const upload=row=>{this.data.set(row,this.next*width);if(this.gl){const g=this.gl;g.bindTexture(g.TEXTURE_2D,this.texture);g.texSubImage2D(g.TEXTURE_2D,0,0,this.next,width,1,g.RED,g.FLOAT,row);}this.next=(this.next+1)%this.capacity;};
  if(this.sequence!==null){const missing=Number(key-this.sequence-1n);for(let i=0;i<Math.min(this.capacity,missing);i++)upload(this.empty);}
  const sample=[];for(let i=0;i<width;i++){const v=values[i];this.row[i]=finite(v)?v:NaN;if(finite(v))sample.push(v);}
  if(this.mode==='power'&&sample.length){sample.sort((a,b)=>a-b);const a=sample[Math.floor(sample.length*.05)],b=sample[Math.floor(sample.length*.98)];this.low=this.initialized?this.low*.98+a*.02:a;this.high=this.initialized?this.high*.98+b*.02:b;this.initialized=true;}
  upload(this.row);this.sequence=key;this.changed=true;return true;
 }
 draw(){
  if(!this.width)return;const canvas=this.canvas,w=Math.max(200,canvas.clientWidth),h=Math.max(160,canvas.clientHeight);
  const resized=canvas.width!==w||canvas.height!==h;if(resized){canvas.width=w;canvas.height=h;}
  if(!this.changed&&!resized)return;
  if(this.gl){const g=this.gl,p=this.program;g.viewport(0,0,w,h);g.useProgram(p);g.bindTexture(g.TEXTURE_2D,this.texture);for(const [k,v]of Object.entries({cursor:this.next,rows:this.capacity,cols:this.width,phaseMode:this.mode==='phase'?1:0}))g.uniform1i(g.getUniformLocation(p,k),v);g.uniform2f(g.getUniformLocation(p,'levels'),this.low,this.high);g.drawArrays(g.TRIANGLES,0,3);
  }else{
   if(this.lastFallback&&performance.now()-this.lastFallback<200&&!resized)return;this.lastFallback=performance.now();
   this.bitmap??=new OffscreenCanvas(this.width,this.capacity);if(this.bitmap.width!==this.width)this.bitmap.width=this.width;
   this.pixels??=new Uint8ClampedArray(this.width*this.capacity*4);if(this.pixels.length!==this.width*this.capacity*4)this.pixels=new Uint8ClampedArray(this.width*this.capacity*4);
   for(let y=0;y<this.capacity;y++)for(let x=0;x<this.width;x++){const v=this.data[((this.next+y)%this.capacity)*this.width+x];this.pixels.set(rgba(finite(v)?(this.mode==='phase'?v:(v-this.low)/Math.max(.001,this.high-this.low)):null,this.mode),(y*this.width+x)*4);}
   this.bitmap.getContext('2d').putImageData(new ImageData(this.pixels,this.width,this.capacity),0,0);this.ctx.imageSmoothingEnabled=false;this.ctx.drawImage(this.bitmap,0,0,w,h);
  }
  this.changed=false;
 }
 dispose(){if(this.gl){this.gl.deleteTexture(this.texture);this.gl.deleteProgram(this.program);}this.data=null;this.pixels=null;}
}
export function phasor(canvas,points){const {ctx:c,w,h}=surface(canvas),cx=w/2,cy=h/2,r=Math.min(w,h)*.36;c.strokeStyle='#344b60';c.lineWidth=1;c.beginPath();c.arc(cx,cy,r,0,Math.PI*2);c.moveTo(cx-r,cy);c.lineTo(cx+r,cy);c.moveTo(cx,cy-r);c.lineTo(cx,cy+r);c.stroke();let arrows=0;points.forEach((p,i)=>{if(!p?.mean||!finite(p.coherence)||!p.mean.every(finite)||p.mean.every(v=>v===0)||p.count!==undefined&&BigInt(p.count)===0n)return;const a=Math.atan2(p.mean[1],p.mean[0]),len=Math.max(0,Math.min(p.coherence,1)),x=cx+r*len*Math.cos(a),y=cy-r*len*Math.sin(a);c.strokeStyle=colors[(p.target??i)%colors.length];c.fillStyle=c.strokeStyle;c.lineWidth=2.5;c.beginPath();c.moveTo(cx,cy);c.lineTo(x,y);c.stroke();c.beginPath();c.moveTo(x,y);c.lineTo(x-9*Math.cos(a-.45),y+9*Math.sin(a-.45));c.lineTo(x-9*Math.cos(a+.45),y+9*Math.sin(a+.45));c.closePath();c.fill();c.font='12px system-ui';c.fillText(p.label??String(p.target??i),x+8,y-8+i*13);arrows++;});canvas.dataset.arrows=String(arrows);c.fillStyle='#9cafbf';c.font='12px system-ui';c.fillText('Re / 0°',cx+r+5,cy);c.fillText('Im / +90°',cx-30,cy-r-9);}
