import {finite,phase,oriented,quality,History,trend,relativeSeconds,frequency} from './model.js';
import {line,Heatmap,phasor,colors} from './plots.js';
const $=id=>document.getElementById(id),put=(id,v)=>$(id).textContent=v;
const histories={science:new History(3000),fast:new History(1800,16*1024*1024)};
let frame=null,catalog=null,status=null,identity='',tab='science',paused=false,dirty=true,socket=null,received=0,lastData=0,lastStatus=0,reconnect=null,localDrops=0;
let selection={reference:0,targets:'1',bin:null},workerBusy=false,revision=0;
const meters={render:0,science:0,fast:0,at:performance.now()};
const heat=Object.fromEntries(['matrix','amplitudeWaterfall','phaseWaterfall','fastWaterfall'].map(id=>[id,new Heatmap($(id))]));
const parser=new Worker(URL.createObjectURL(new Blob([`onmessage=e=>{try{postMessage({revision:e.data.revision,value:JSON.parse(new TextDecoder().decode(e.data.bytes))})}catch(err){postMessage({error:String(err)})}}`],{type:'text/javascript'})));
parser.onmessage=e=>{workerBusy=false;if(e.data.error){notice('显示数据解码失败',true);return;}if(e.data.revision===revision)accept(e.data.value);};
parser.onerror=()=>{workerBusy=false;notice('显示解码器不可用，请重新打开页面',true);};
function notice(text,bad=false){put('notice',text);$('notice').classList.toggle('bad',bad);}
function send(){if(socket?.readyState===WebSocket.OPEN)socket.send(JSON.stringify(selection));}
function clear(){histories.science.clear();histories.fast.clear();frame=null;dirty=true;for(const id of ['phase','coherence','count','window'])put(id,'—');}
function configure(c){
 const key=JSON.stringify([c.observation_id,c.receiver_session_id,c.inputs,c.raw_bins]);if(key===identity)return;
 identity=key;clear();catalog=c;revision++;
 const previous=selection.reference;$('reference').replaceChildren();
 for(const [index,input]of(c.inputs||[]).entries())$('reference').append(new Option(`${index} · ${input.antenna}/${input.polarization} · B${input.board_id}/ADC${input.board_input}`,index));
 selection.reference=previous<(c.inputs?.length||0)?previous:0;$('reference').value=selection.reference;
 const targets=(selection.targets||'1').split(',').map(Number).filter(n=>n<(c.inputs?.length||0));selection.targets=targets.length?targets.join(','):'0';$('targets').value=selection.targets;
 const bins=c.raw_bins||[];$('bin').replaceChildren();for(const bin of bins)$('bin').append(new Option(String(bin),bin));
 selection.bin=bins.includes(selection.bin)?selection.bin:bins[0]??null;$('bin').value=selection.bin;
 const hub=new URL($('hubLink').href);if(c.observation_id)hub.searchParams.set('observation',c.observation_id);$('hubLink').href=hub.href;
 put('node',c.node_id||'—');put('observation',c.observation_id||'—');put('origin',`${c.data_origin||'—'} / ${c.time_kind||'—'}`);
 $('inputs').replaceChildren();for(const i of c.inputs||[]){const tr=document.createElement('tr');for(const v of [i.id,`${i.antenna} / ${i.polarization}`,i.board_id,i.board_input]){const td=document.createElement('td');td.textContent=v;tr.append(td);}$('inputs').append(tr);}
 if(selection.bin!==null)put('frequency',`bin ${selection.bin} · 合同 ${(frequency(selection.bin,c)/1e6).toFixed(5)} MHz · 绝对 RF 未标定`);
 send();
}
function accept(v){
 if(paused)return;if(!v?.catalog)return;
 configure(v.catalog);catalog=v.catalog;
 if(v.science&&(v.science.reference!==selection.reference||v.science.focus_bin!==selection.bin||v.science.traces.map(t=>String(t.target)).join(',')!==selection.targets))return;
 if(v.fast&&(v.fast.reference!==selection.reference||v.fast.focus_bin!==selection.bin))return;
 if(v.science_age_ms>=3000)v.science=null;
 if(v.fast_age_ms>=1000)v.fast=null;
 frame=v;received=performance.now();if(v.science||v.fast)lastData=received;
 const key=identity+JSON.stringify(selection);
 if(v.science&&v.science_age_ms<3000&&histories.science.push({...v.science,auto_db:[],contexts:null,matrix:v.science.matrix.filter(p=>selection.targets.split(',').map(Number).some(t=>p.i===Math.min(selection.reference,t)&&p.j===Math.max(selection.reference,t))),traces:v.science.traces.slice(0,1).map(t=>({real:t.real,imag:t.imag})),model_key:JSON.stringify([...new Set((v.science.contexts?.valid_runs||[]).map(v=>JSON.stringify([v.contexts,v.output_scales])))])},key))meters.science++;
 if(v.fast&&histories.fast.push({...v.fast,contexts:null,power:v.fast.power.filter(p=>p.input===selection.reference)},key))meters.fast++;
 dirty=true;put('connection','实时显示');
 notice('只读显示 · F 短窗为抽样预览；X 结果来自完整 100 ms 积分。');
}
function health(v){
 status=v.backend;lastStatus=performance.now();
 if(status?.inputs?.length&&!catalog){
   const bins=(status.owned_blocks||[]).flatMap(b=>Array.from({length:256},(_,i)=>b*256+i)).sort((a,b)=>(a<2048?a:a-4096)-(b<2048?b:b-4096));
   configure({...status,raw_bins:bins});
 }
 put('state',status?.state||'—');put('recording',status?.recording?.recording_id||status?.recording?.state||'未录制');put('blocks',(status?.owned_blocks||[]).join(', ')||'—');
 const ri=status?.receive_integrity;put('integrity',ri?`内核 ${ri.kernel_drops||0} · 用户环 ${ri.user_ring_drops||0}`:'—');put('details',JSON.stringify(v,null,2));
 if(!status?.valid_data||status?.state!=='RECEIVING'){clear();put('connection',status?.state||'等待接收');notice('当前没有实时科学产品。故障与启停请查看 Center-HUB。',true);}
 $('boards').replaceChildren();for(const board of v.boards||[]){const div=document.createElement('div');div.className='board';const b=document.createElement('b');b.textContent=`板 ${board.board_id} · ${board.state}`;div.append(b);
 const cache=board.cache?.result||board.cache||{};const timestamp=cache.watchdog_updated_at_unix_ms;const age=timestamp?Math.max(0,Date.now()-Number(timestamp)):null;
 const pre=document.createElement('pre');pre.textContent=board.state==='cached'?JSON.stringify({缓存年龄_ms:age,缓存已过期:age===null||age>5000,watchdog_healthy:cache.watchdog_healthy,hardware:cache.hardware,ams:cache.ams,power_thermal_telemetry:cache.power_thermal_telemetry},null,2):board.error;div.append(pre);$('boards').append(div);}
 if(!v.boards?.length){const p=document.createElement('p');p.className='muted';p.textContent='尚未配置板卡缓存绑定；不自动发起硬件状态读取。';$('boards').append(p);}
}
async function readStatus(){try{const r=await fetch('/api/monitor/v1/status',{cache:'no-store'});if(r.ok)health(await r.json());}catch{notice('monitor 暂不可达',true);}}
function connect(){clearTimeout(reconnect);socket=new WebSocket(`${location.protocol==='https:'?'wss:':'ws:'}//${location.host}/api/monitor/v1/stream`);socket.binaryType='arraybuffer';socket.onopen=()=>{put('connection','数据通道已连接');if(selection.bin!==null)send();readStatus();};socket.onmessage=e=>{
 if(typeof e.data==='string'){let v;try{v=JSON.parse(e.data);}catch{return;}if(v.type==='status')health(v);else if(v.type==='unavailable'){clear();notice(v.message,true);}return;}
 if(paused||document.hidden)return;if(workerBusy){localDrops++;return;}workerBusy=true;parser.postMessage({bytes:e.data,revision},[e.data]);
 };socket.onclose=()=>{clear();put('connection','数据通道断开');notice('数据通道断开，正在重连；历史数据不会冒充实时结果。',true);reconnect=setTimeout(connect,1500);};socket.onerror=()=>socket.close();}
function cells(){return frame?.science?.matrix||[];}
function chosen(){const target=Number(selection.targets.split(',')[0]);return cells().find(p=>p.i===Math.min(selection.reference,target)&&p.j===Math.max(selection.reference,target));}
function numbers(s){const target=Number(selection.targets.split(',')[0]),cell=chosen();put('phase',finite(oriented(cell,selection.reference,target))?`${oriented(cell,selection.reference,target).toFixed(3)}°`:'—');put('coherence',finite(cell?.coherence)?cell.coherence.toFixed(6):'—');put('count',cell?`${cell.count} / ${s.expected_spectra??'—'}`:'—');put('flags',cell?`质量标志 ${cell.flags}${cell.flags?' · 保留实际有效数据':''}`:'质量标志 —');put('window',`[${s.start_sample0}, ${s.end_sample0})`);put('legend',s.traces.map((t,i)=>`● ${t.target} − ${s.reference}`).join('　')+' · 相干度不可用时仅显示方向');}
function traceSeries(s,transform){return(s?.traces||[]).map((t,i)=>({color:colors[i],gap:((s.bins[1]-s.bins[0])||1)*2,points:s.bins.map((b,k)=>({x:b<2048?b:b-4096,y:transform(t,k)}))}));}
function waterfall(rows,kind){if(!rows.length)return[];const end=rows.at(-1).end_sample0,columns=rows.at(-1).bins.length,blank=Array(columns).fill(null),result=Array(600).fill(blank);
 for(const row of rows){const at=599+Math.round(relativeSeconds(row.end_sample0,end)*10);if(at<0||at>=600)continue;const t=row.traces[0];if(!t)continue;result[at]=row.bins.length===columns?row.bins.map((_,k)=>kind==='phase'?phase(t.real[k],t.imag[k]):finite(t.real[k])&&finite(t.imag[k])?Math.hypot(t.real[k],t.imag[k]):null):blank;}
 return result;
}
let drawnKey='';
function draw(){const s=frame?.science,f=frame?.fast,rows=histories.science.rows;
 const key=JSON.stringify([tab,s?.start_sample0,tab==='fengine'?f?.sequence:null,tab==='fengine'?f?.received_packets:null,selection,$('matrixMode').value,$('unwrap').checked,innerWidth,innerHeight]);
 if(key===drawnKey)return;drawnKey=key;
 if(!s){for(const id of ['amplitude','spectrumPhase','trend','autos','fastSpectrum','fastTrend'])if($(id).offsetParent)line($(id),[]);for(const h of Object.values(heat))if(h.canvas.offsetParent)h.draw([]);if($('phasor').offsetParent)phasor($('phasor'),[]);}
 if(s&&tab==='science'){
 numbers(s);const n=catalog.inputs.length,m=Array.from({length:n},()=>Array(n).fill(null)),mode=$('matrixMode').value;
 for(const cell of s.matrix){for(const [ref,t]of [[cell.i,cell.j],[cell.j,cell.i]])m[ref][t]=mode==='phase'?oriented(cell,ref,t):mode==='coherence'?cell.coherence:quality(cell,s.expected_spectra);}
 heat.matrix.draw(m,mode==='phase'?'phase':'coverage',[0,1]);
 phasor($('phasor'),selection.targets.split(',').map(Number).map(target=>{const cell=s.matrix.find(p=>p.i===Math.min(s.reference,target)&&p.j===Math.max(s.reference,target));return cell?.mean?{...cell,mean:[cell.mean[0],cell.mean[1]*(target>s.reference?-1:1)]}:null;}));
 line($('amplitude'),traceSeries(s,(t,k)=>finite(t.real[k])&&finite(t.imag[k])?Math.hypot(t.real[k],t.imag[k]):null),{ylabel:'SPEC²',xlabel:'FFT bin（有符号）'});
 line($('spectrumPhase'),traceSeries(s,(t,k)=>phase(t.real[k],t.imag[k])),{min:-180,max:180,ylabel:'°',xlabel:'FFT bin（有符号）'});
 line($('trend'),selection.targets.split(',').map((v,i)=>({color:colors[i],points:trend(rows,selection.reference,Number(v),selection.bin,$('unwrap').checked)})),{...($('unwrap').checked?{}:{min:-180,max:180}),fixedX:[-300,0],xlabel:'距最新数据 / 秒',ylabel:'°'});
 heat.amplitudeWaterfall.draw(waterfall(rows,'amp'));heat.phaseWaterfall.draw(waterfall(rows,'phase'),'phase');
 }
 if(tab==='fengine'){
 if(s)line($('autos'),s.auto_db.map((values,i)=>({color:colors[i%4],gap:((s.bins[1]-s.bins[0])||1)*2,points:s.bins.map((b,k)=>({x:b<2048?b:b-4096,y:values[k]}))})),{ylabel:'dB(SPEC²)',xlabel:'FFT bin（有符号）'});
 if(f){line($('fastSpectrum'),f.power.map((p,i)=>({color:colors[i%4],gap:(f.frequency_decimation||1)*2,points:f.bins.map((b,k)=>({x:b<2048?b:b-4096,y:p.db[k]}))})),{ylabel:'dB(SPEC²)',xlabel:'FFT bin（有符号）'});put('fastWindow',`sample0 [${f.start_sample0}, ${f.end_sample0}) · 每频点最多 ${f.window_spectra} 谱`);
 const end=histories.fast.rows.at(-1)?.end_sample0;const rows=histories.fast.rows.filter(r=>relativeSeconds(r.end_sample0,end)>=-60);const vals=[];let last=null;
 for(const r of rows){if(last!==null){const missing=Math.min(1800,Math.max(0,Math.round(relativeSeconds(r.start_sample0,last)*30)-1));for(let i=0;i<missing;i++)vals.push(Array(f.bins.length).fill(null));}vals.push(r.power.find(p=>p.input===selection.reference)?.db||Array(f.bins.length).fill(null));last=r.start_sample0;}
 heat.fastWaterfall.draw(vals.slice(-1800));line($('fastTrend'),selection.targets.split(',').map((target,i)=>({color:colors[i],points:rows.map(r=>{const p=r.phases.find(p=>p.target===Number(target));return{x:relativeSeconds(r.start_sample0,end),y:p?.mean?phase(...p.mean):null,break:!p?.count};})})),{min:-180,max:180,fixedX:[-60,0],xlabel:'距最新数据 / 秒',ylabel:'°'});
 put('fastContexts',JSON.stringify(f.contexts||[],null,2));
 put('fastPhaseInfo',f.phases.map(p=>`目标 ${p.target}：${p.count}/8 共同谱，相干幅度 ${finite(p.coherence)?p.coherence.toFixed(5):'—'}`).join('；'));
 }
 if(s){const map=new Map();for(const run of s.contexts?.valid_runs||[]){for(const b of catalog.boards||[]){const indices=catalog.inputs.map((v,i)=>v.board_id===b.board_id?i:-1).filter(i=>i>=0);const k=`B${b.board_id} · 块 ${run.block}`;const ok=indices.length&&indices.every(i=>run.valid_inputs[i]==='1'||run.valid_inputs[i]===1);map.set(k,(map.get(k)||0)+(ok?Number(run.spectra):0));}}
 $('coverage').replaceChildren();for(const[k,v]of map){const span=document.createElement('span');const ratio=Math.min(1,v/Number(s.expected_spectra||1));span.textContent=`${k} · ${(ratio*100).toFixed(2)}%`;span.classList.toggle('bad',ratio<1);$('coverage').append(span);}}
 }
}
let lastPaint=0;function animate(now){requestAnimationFrame(animate);if(document.hidden||now+.5<lastPaint)return;lastPaint=Math.max(lastPaint+1000/30,now);meters.render++;
 if(!paused&&lastData&&now-lastData>3000){clear();lastData=0;notice('数据已超过 3 秒未更新；停止显示实时结果。',true);put('connection','数据已过期');}
 if(dirty){draw();dirty=false;}if(paused)put('age','视图已冻结');else{const age=frame?.science_age_ms;put('age',finite(age)?`${Math.round(age+now-received)} ms`:'—');}
 put('drops',`产品 ${frame?.dropped_products||0} / 包 ${frame?.dropped_packets||0} / 浏览器帧 ${localDrops}`);
 if(now-meters.at>=1000){const seconds=(now-meters.at)/1000;put('fps',`${(meters.render/seconds).toFixed(1)} / 30 Hz`);put('productHz',`${(meters.science/seconds).toFixed(1)} Hz`);put('fastHz',`${(meters.fast/seconds).toFixed(1)} Hz`);Object.assign(meters,{render:0,science:0,fast:0,at:now});}
}
$('apply').onclick=()=>{const targets=$('targets').value.split(',').map(v=>v.trim());if(!catalog||targets.length<1||targets.length>4||targets.some(v=>!/^\d+$/.test(v)||Number(v)>=catalog.inputs.length)){notice('请输入最多四个有效目标输入编号。',true);return;}
 const range=$('range').value.trim();let from,to;if(range){const m=range.match(/^(\d+)\s*[-:,]\s*(\d+)$/);if(!m||Number(m[1])>Number(m[2])){notice('频谱范围格式为 起始bin-结束bin。',true);return;}from=Number(m[1]);to=Number(m[2]);if(!catalog.raw_bins.some(b=>b>=from&&b<=to)){notice('范围内没有本节点接收的频率 bin。',true);return;}}
 selection={reference:Number($('reference').value),targets:targets.map(Number).join(','),bin:Number($('bin').value),...(from!==undefined?{from,to}:{})};revision++;clear();put('frequency',`bin ${selection.bin} · 合同 ${(frequency(selection.bin,catalog)/1e6).toFixed(5)} MHz · 绝对 RF 未标定`);send();};
$('pause').onclick=()=>{paused=!paused;$('pause').textContent=paused?'恢复实时显示':'暂停视图';if(!paused){revision++;clear();send();}};
for(const b of document.querySelectorAll('[data-tab]'))b.onclick=()=>{tab=b.dataset.tab;for(const x of document.querySelectorAll('.workspace'))x.hidden=x.id!==tab;for(const x of document.querySelectorAll('[data-tab]'))x.classList.toggle('active',x===b);dirty=true;};
$('matrix').onmousemove=e=>{if(!catalog?.inputs.length)return;const rect=$('matrix').getBoundingClientRect(),n=catalog.inputs.length,t=Math.min(n-1,Math.floor((e.clientX-rect.left)/rect.width*n)),r=Math.min(n-1,Math.floor((e.clientY-rect.top)/rect.height*n)),cell=cells().find(p=>p.i===Math.min(r,t)&&p.j===Math.max(r,t)),angle=oriented(cell,r,t);put('matrixLegend',`参考 ${r} → 目标 ${t} · 相位 ${finite(angle)?angle.toFixed(3)+'°':'—'} · 有效谱数 ${cell?.count??'—'}`);};
$('matrix').onclick=e=>{if(!catalog?.inputs.length)return;const rect=$('matrix').getBoundingClientRect(),n=catalog.inputs.length;const target=Math.min(n-1,Math.floor((e.clientX-rect.left)/rect.width*n)),ref=Math.min(n-1,Math.floor((e.clientY-rect.top)/rect.height*n));$('reference').value=ref;$('targets').value=target;$('apply').click();};
for(const id of ['matrixMode','unwrap'])$(id).onchange=()=>dirty=true;
window.addEventListener('resize',()=>dirty=true);document.addEventListener('visibilitychange',()=>{if(!document.hidden){revision++;clear();send();}});
window.addEventListener('pagehide',()=>{clearTimeout(reconnect);if(socket){socket.onclose=null;socket.close();}parser.terminate();});
readStatus();connect();requestAnimationFrame(animate);
