import {finite,phase,oriented,quality,History,trend,relativeSeconds,frequency,dataUTC,receiveCounters} from './model.js';
import {line,Heatmap,Waterfall,phasor,colors} from './plots.js';

const $=id=>document.getElementById(id);
function put(id,value) {
  const el=$(id), text=String(value);
  if(el.textContent===text) return;
  el.textContent=text;
  if(el.closest('.status-strip')) el.parentElement.title=text;
}
function notice(text,bad=false) {
  put('notice',text);
  $('notice').title=text;
  $('notice').classList.toggle('bad',bad);
}
function connection(text,bad=false) {
  put('connection',text);
  $('connection').classList.toggle('bad',bad);
}

const choices={science:'spectrum',fengine:'fastSpectrum'};
const histories={science:new History(3000),fast:new History(1800,16*1024*1024)};
const falls={
  amplitudeWaterfall:new Waterfall($('amplitudeWaterfall'),600),
  phaseWaterfall:new Waterfall($('phaseWaterfall'),600,'phase'),
  fastWaterfall:new Waterfall($('fastWaterfall'),1800)
};
const matrix=new Heatmap($('matrix'));
const displayEncoder=new TextEncoder();
const meters={at:performance.now(),render:0,science:0,fast:0,bytes:0};
let tab='science', paused=false, dirty=true, socket, reconnect, frame, catalog, status, identity='';
let lastStatus=0, lastScience=0, lastFast=0, revision=0, workerBusy=false, pending;
let scienceSequence='', fastSequence='', localCoalesced=0, invalidated=false;
let selected={reference:0,targets:'8',bin:3840,spectrum_target:null};
let ownedBins=new Set(), cursorBin=null, amplitudeRange=null, lockAmplitude=false;
let phaseRowKey='', phaseRows=new Map(), coverageKey='', boardsKey='';
let pendingSelection=false, renderedSpectrum=[];
const units={
  frequencyUnit:['mhz','fft','raw'], phaseUnit:['deg','rad'], amplitudeUnit:['linear','db'],
  powerUnit:['db','linear'], coherenceUnit:['ratio','percent'], timeUnit:['s','ms'],
  profile:['auto','high','low']
};
for(const [id,values] of Object.entries(units)){
  try {
    const value=localStorage.getItem('xengine-monitor-'+id);
    if(values.includes(value)) $(id).value=value;
  } catch {}
  $(id).onchange=()=>{
    try { localStorage.setItem('xengine-monitor-'+id,$(id).value); } catch {}
    if(id==='profile') { clearHistory(); updateSubscription(!paused); }
    if(id==='frequencyUnit') $('frequencyUnitF').value=$('frequencyUnit').value;
    if(id==='amplitudeUnit') amplitudeRange=null;
    dirty=true;
  };
}
$('frequencyUnitF').value=$('frequencyUnit').value;
$('frequencyUnitF').onchange=()=> {
  $('frequencyUnit').value=$('frequencyUnitF').value;
  $('frequencyUnit').onchange();
};
const targetIds=()=>selected.targets.split(',').map(Number);
const phaseValue=value=>finite(value)?value*($('phaseUnit').value==='rad'?Math.PI/180:1):null;
const phaseUnit=()=>$('phaseUnit').value==='rad'?'rad':'°';
const phaseText=value=>finite(value)?phaseValue(value).toFixed(3)+(phaseUnit()==='°'?'°':' rad'):'—';
const coherenceText=value=>finite(value)?$('coherenceUnit').value==='percent'?(100*value).toFixed(2)+'%':value.toFixed(6):'—';
const signedBin=bin=>bin<2048?bin:bin-4096;
const freqValue=(bin,input=selected.reference)=>$('frequencyUnit').value==='mhz'?frequency(bin,catalog,input)/1e6:$('frequencyUnit').value==='fft'?signedBin(bin):bin;
const freqUnit=()=>$('frequencyUnit').value==='mhz'?'合同频率 MHz':$('frequencyUnit').value==='fft'?'FFT bin':'原始 bin';
const amplitudeValue=value=>$('amplitudeUnit').value==='db'?(value>0?10*Math.log10(value):null):value;
const powerValue=value=>finite(value)?$('powerUnit').value==='db'?value:10**(value/10):null;
const amplitudeUnit=()=>$('amplitudeUnit').value==='db'?'dB(SPEC²)':'SPEC²';
const powerUnit=()=>$('powerUnit').value==='db'?'dB(SPEC²)':'SPEC²';
const phaseLimit=()=>phaseValue(180);
const timeFactor=()=>$('timeUnit').value==='ms'?1000:1;

function updateFrequency() {
  if (!catalog || selected.bin===null) { put('frequency','—'); return; }
  const value=freqValue(selected.bin);
  const unit=$('frequencyUnit').value;
  put('frequency',unit==='mhz'&&finite(value)?value.toFixed(5)+' MHz · bin '+selected.bin:
    unit==='fft'?'FFT '+value+' · bin '+selected.bin:'原始 bin '+selected.bin);
  const sense=catalog.instrument?.[selected.reference]?.analytic_sense;
  $('frequency').title='合同频率 · '+(sense===1||sense===-1?'按输入 I/Q 方向参数':'标称，I/Q 方向未标定')+' · 绝对 RF 未独立标定';
}
function clearHistory() {
  Object.values(histories).forEach(h=>h.clear());
  Object.values(falls).forEach(f=>f.clear());
  scienceSequence=''; fastSequence=''; cursorBin=null;
  amplitudeRange=null;
  dirty=true;
}
function clearData() {
  clearHistory();
  frame=null; lastScience=0; lastFast=0; renderedSpectrum=[];
  coverageKey=''; $('coverage').replaceChildren();
  for(const id of ['phase','coherence','count','integration','window','flags','fastContexts','cursor']) put(id,'—');
  put('fastWindow','等待共同 sample0 的八谱短窗');
  for(const cells of phaseRows.values()) for(const cell of cells.slice(1)) cell.textContent='—';
}
function send() {
  if(socket?.readyState!==WebSocket.OPEN) return;
  const picking=catalog&&selected.bin!==null;
  socket.send(JSON.stringify({
    ...(picking?selected:{reference:0,targets:'0'}),
    view:tab, chart:choices[tab], revision, profile:$('profile').value,
    flow_control:true, paused:paused||document.hidden, details:$('models').open
  }));
}
function updateSubscription(wait=false) {
  revision++;
  pending=null;
  pendingSelection=wait;
  if(wait) notice('等待当前选择的产品');
  send();
}
function populateTargets(values, preferred) {
  const select=$('spectrumTarget');
  select.replaceChildren(...values.map(target=>new Option(String(target),String(target))));
  select.value=values.includes(preferred)?preferred:values[0];
}
function populateInputs(inputs) {
  const rows=(inputs||[]).map(i=>{
    const tr=document.createElement('tr');
    for(const v of [i.id,`${i.antenna} / ${i.polarization}`,i.board_id,i.board_input]){
      tr.appendChild(document.createElement('td')).textContent=v;
    }
    return tr;
  });
  $('inputs').replaceChildren(...rows);
  put('inputCount',rows.length+' 路');
}
function matrixAxes(n) {
  const stride=Math.max(1,Math.ceil(n/16));
  for(const [id,axis] of [['matrixColumns','gridTemplateColumns'],['matrixRows','gridTemplateRows']]){
    const el=$(id);
    el.style[axis]=`repeat(${Math.max(n,1)},minmax(0,1fr))`;
    el.replaceChildren(...Array.from({length:n},(_,index)=>{
      const label=document.createElement('span');
      if(index%stride===0) label.textContent=String(index);
      return label;
    }));
  }
}
function configure(c) {
  if(!c?.inputs?.length||!c.raw_bins?.length) return;
  const key=JSON.stringify([c.observation_id,c.receiver_session_id,c.source_session_id,c.context_hash,c.sky_time?.mapping_id,c.raw_sample0_offsets,c.inputs,c.raw_bins]);
  catalog=c;
  if(key===identity) return;
  identity=key; invalidated=false; localCoalesced=0;
  clearData();
  ownedBins=new Set(c.raw_bins);
  $('reference').replaceChildren(...c.inputs.map((input,index)=>new Option(`${index} · ${input.antenna}/${input.polarization} · B${input.board_id}/ADC${input.board_input}`,index)));
  const reference=selected.reference<c.inputs.length?selected.reference:0;
  const keep=targetIds().filter(i=>i<c.inputs.length);
  const targets=keep.length?keep:[c.inputs.length>1?(reference+1)%c.inputs.length:reference];
  const bin=ownedBins.has(selected.bin)?selected.bin:c.raw_bins[0];
  selected={reference,targets:targets.join(','),bin,spectrum_target:targets.includes(selected.spectrum_target)?selected.spectrum_target:targets[0]};
  $('reference').value=reference;
  $('targets').value=selected.targets;
  $('range').value='';
  populateTargets(targets,selected.spectrum_target);
  $('bin').replaceChildren(...c.raw_bins.map(bin=>new Option(String(bin),bin)));
  $('bin').value=bin;
  if(c.hub_base_url){
    try{
      const hub=new URL(c.hub_base_url);
      hub.searchParams.set('tab','science');
      hub.searchParams.set('workspace','monitor');
      if(c.observation_id) hub.searchParams.set('observation',c.observation_id);
      hub.searchParams.set('receiver',c.receiver_session_id||c.observation_id);
      if(c.environment_id) hub.searchParams.set('environment',c.environment_id);
      $('hubLink').href=hub.href;
    } catch {}
  }
  publishIdentity(c);
  populateInputs(c.inputs);
  matrixAxes(c.inputs.length);
  updateFrequency();
  put('skyTime',c.sky_time?.mapping_id?`系统时钟与 PPS · ${c.sky_time.mapping_id}`:'UTC 映射尚未确认');
  updateSubscription(true);
}
function publishIdentity(value) {
  for(const [id,key] of [['node','node_id'],['observation','observation_id'],['origin','data_origin']]){
    if(value?.[key]) put(id,value[key]);
  }
}
function scienceBudget(science=frame?.science) {
  const start=status?.window_start_sample0,end=status?.window_end_sample0;
  const expected=start&&end?Number(BigInt(end)-BigInt(start))/320000:0;
  return Math.max(3000,(science?.duration_ms||0)*2+1000,expected*2+1000);
}
function matching(matrixCell,reference,target){
  return matrixCell.i===Math.min(reference,target)&&matrixCell.j===Math.max(reference,target);
}
function cellFor(target,reference=selected.reference){
  return frame?.science?.matrix?.find(cell=>matching(cell,reference,target));
}
function accept(value) {
  if (paused||document.hidden||tab==='overview'||!catalog||value.revision!==revision) return;
  const s=value.science, f=value.fast;
  if(s&&(s.reference!==selected.reference||s.focus_bin!==selected.bin||s.targets&&s.targets.join(',')!==selected.targets)) return;
  if(f&&(f.reference!==selected.reference||f.focus_bin!==selected.bin)) return;
  const scienceFresh=s&&(!finite(value.science_age_ms)||value.science_age_ms<scienceBudget(s));
  const fastFresh=f&&(!finite(value.fast_age_ms)||value.fast_age_ms<1700);
  if(!scienceFresh&&!fastFresh) return;
  invalidated=false;
  pendingSelection=false;
  const now=performance.now();
  if(scienceFresh) lastScience=now-(value.science_age_ms??0);
  if(fastFresh) lastFast=now-(value.fast_age_ms??0);
  frame={...value,science:scienceFresh?s:null,fast:fastFresh?f:null};
  const key=identity+JSON.stringify(selected);
  if(scienceFresh&&s.sequence!==scienceSequence){
    if(tab==='science'&&scienceSequence&&$('profile').value==='high'&&BigInt(s.sequence)>BigInt(scienceSequence)+1n)
      localCoalesced+=Number(BigInt(s.sequence)-BigInt(scienceSequence)-1n);
    scienceSequence=s.sequence;
    meters.science++;
    if(tab==='science'){
      histories.science.push({...s,matrix:s.matrix.filter(p=>targetIds().some(t=>matching(p,selected.reference,t))),bins:undefined,traces:undefined,auto_db:undefined},key);
      const trace=s.traces?.find(t=>t.target===selected.spectrum_target);
      if(trace&&choices.science==='waterfall'){
        falls.amplitudeWaterfall.push(s.sequence,trace.real.map((x,k)=>finite(x)&&finite(trace.imag[k])?Math.hypot(x,trace.imag[k]):null));
        falls.phaseWaterfall.push(s.sequence,trace.real.map((x,k)=>phase(x,trace.imag[k])));
      }
    }
  }
  if(fastFresh&&f.sequence!==fastSequence){
    fastSequence=f.sequence;
    meters.fast++;
    histories.fast.push({start_sample0:f.start_sample0,end_sample0:f.end_sample0,phases:f.phases},key);
    if(choices.fengine==='fastWaterfall') falls.fastWaterfall.push(f.sequence,f.power?.find(p=>p.input===selected.reference)?.db||[]);
  }
  const profile=value.profile||$('profile').value;
  put('displayMode',profile==='low'?($('profile').value==='auto'?'自动 · 低带宽':'低带宽'):profile==='high'?'高刷':'自动');
  connection('实时显示');
  notice(value.limited?'带宽受限 · 聚焦读数优先':profile==='low'?'低带宽 · 图表抽样更新':'F 输出 SPEC · '+(tab==='fengine'?'短窗抽样':'X 科学积分'));
  dirty=true;
}
function compactBoards(boards) {
  const key=JSON.stringify(boards)+(boards?.length?Math.floor(Date.now()/1000):'');
  if(key===boardsKey) return;
  boardsKey=key;
  const items=(boards||[]).map(board=>{
    const cache=board.cache?.result||board.cache||{};
    const age=cache.watchdog_updated_at_unix_ms?Math.max(0,Date.now()-Number(cache.watchdog_updated_at_unix_ms))/1000:null;
    const row=document.createElement('div');
    row.className='board';
    const label=row.appendChild(document.createElement('b'));
    label.textContent='B'+board.board_id;
    const health=row.appendChild(document.createElement('span'));
    health.textContent=age!==null&&age>3?'缓存过期':board.state==='cached'?(cache.watchdog_healthy?'正常':'异常'):board.state;
    if(board.state!=='cached'||!cache.watchdog_healthy||age>3) health.className='bad';
    const temp=cache.ams?.temperature_c;
    row.appendChild(document.createElement('span')).textContent=(temp==null?'':temp+' °C · ')+(age===null?'—':age.toFixed(1)+' s');
    return row;
  });
  if(!items.length){
    const row=document.createElement('span');
    row.className='muted';
    row.textContent=$('profile').value==='low'?'低带宽 · 展开查看缓存':'暂无板卡缓存';
    items.push(row);
  }
  $('boards').replaceChildren(...items);
}
function health(value) {
  const prior=status?.observation_id;
  status=value.backend;
  lastStatus=performance.now();
  publishIdentity(status);
  const state=status?.state||'—';
  if(prior&&catalog?.observation_id===prior&&status?.observation_id&&status.observation_id!==prior){
    catalog=null;
    identity='';
    clearData();
    updateSubscription(!paused&&tab!=='overview');
    if(tab==='overview') readDetails();
  }
  put('state',state);
  put('receiveState',state==='RECEIVING'?'接收中':state);
  const recording=status?.recording;
  put('recording',status?.writer_active===false?'未录制':recording?.recording_id||(recording?.state==='idle'?'未录制':recording?.state)||'—');
  put('blocks',status?.owned_blocks?.join(', ')||(finite(status?.block_count)?status.block_count+' 频块':'—'));
  const counts=receiveCounters(status);
  put('kernel',counts.kernel??'—');
  put('ring',counts.ring??'—');
  put('receiveLoss',`收包 ${counts.received??'—'} · 内核 ${counts.kernel??'—'} · 用户环 ${counts.ring??'—'}`);
  put('integrity',`重复 / 迟到 ${counts.duplicates??'—'} · 隔离 ${counts.quarantined??'—'} · 预声明预滚动 ${counts.preroll??'—'}`);
  const display=status?.display;
  put('displayLoss',`产品丢弃 ${display?.dropped_products??'—'} · 预览包丢弃 ${display?.dropped_packets??'—'}`);
  put('drops',`浏览器合并 ${localCoalesced} · 传输失败 ${value.transport_failures??0}`);
  if(!status?.valid_data||state!=='RECEIVING'){
    if (!paused&&!invalidated) { clearData(); invalidated=true; }
    connection(state,true);
    notice('当前无实时产品',true);
  } else if(tab==='overview') {
    connection('状态已连接');
    notice('节点状态每秒更新');
  }
  if(tab==='fengine') compactBoards(value.boards);
}
async function readDetails() {
  try{
    const response=await fetch('/api/monitor/v1/status',{cache:'no-store'});
    if(!response.ok) return;
    const value=await response.json();
    if($('boardDetails').open) put('boardDetailsData',JSON.stringify(value.boards,null,2));
    if(tab!=='overview') return;
    if(value.backend?.inputs?.length) populateInputs(value.backend.inputs);
    if(value.backend?.owned_blocks?.length) put('blocks',value.backend.owned_blocks.join(', '));
    if($('nodeDetails').open) put('details',JSON.stringify(value,null,2));
    if($('networkDetails').open) put('networkSummary',Object.entries(value.network||{}).map(([name,n])=>
      `${name} · 收包 ${n.rx_packets??'—'} · 字节 ${n.rx_bytes??'—'} · 丢弃 ${n.rx_dropped??'—'} · 错误 ${n.rx_errors??'—'} · 漏收 ${n.rx_missed_errors??'—'}`
    ).join('；')||'OS 网口累计尚不可用');
  } catch { notice('诊断详情暂不可用',true); }
}

const workerCode='onmessage=e=>{try{postMessage({value:JSON.parse(new TextDecoder().decode(e.data))})}catch{postMessage({error:true})}}';
const workerURL=URL.createObjectURL(new Blob([workerCode],{type:'text/javascript'}));
const parser=new Worker(workerURL);
URL.revokeObjectURL(workerURL);
function ready() {
  if(socket?.readyState===WebSocket.OPEN&&!paused&&!document.hidden) socket.send('{"type":"ready"}');
}
function parse(bytes) {
  workerBusy=true;
  parser.postMessage(bytes,[bytes]);
}
parser.onmessage=e=>{
  workerBusy=false;
  if(e.data.error) notice('显示解码失败',true);
  else accept(e.data.value);
  if(pending){
    const next=pending;
    pending=null;
    parse(next);
  } else ready();
};
parser.onerror=()=>{
  workerBusy=false;
  pending=null;
  notice('显示解码器不可用',true);
};
function connect(){
  clearTimeout(reconnect);
  const current=socket=new WebSocket(`${location.protocol==='https:'?'wss:':'ws:'}//${location.host}/api/monitor/v1/stream`);
  current.binaryType='arraybuffer';
  current.onopen=()=>{ connection('显示已连接');send(); };
  current.onmessage=e=>{
    if(current!==socket) return;
    if(typeof e.data==='string'){
      meters.bytes+=displayEncoder.encode(e.data).byteLength;
      let value;
      try {value=JSON.parse(e.data);} catch {return;}
      if(value.type==='status') health(value);
      else if(value.type==='catalog') configure(value.catalog);
      else if(value.type==='unavailable') notice(value.message,true);
      return;
    }
    meters.bytes+=e.data.byteLength;
    if(paused||document.hidden) return;
    if(workerBusy){
      if(pending) localCoalesced++;
      pending=e.data;
    } else parse(e.data);
  };
  current.onclose=()=>{
    if(current!==socket) return;
    pending=null;
    revision++;
    connection('显示断开',true);
    notice('正在重连 · 保留最后一帧',true);
    reconnect=setTimeout(connect,1500);
  };
  current.onerror=()=>current.close();
}

function readout(science) {
  updateFrequency();
  const cell=cellFor(selected.spectrum_target);
  put('phase',phaseText(oriented(cell,selected.reference,selected.spectrum_target)));
  put('coherence',coherenceText(cell?.coherence));
  put('count',cell?`${cell.count} / ${science.expected_spectra??'—'}`:'—');
  put('flags',cell?.flags??'—');
  put('window',`[${science.start_sample0}, ${science.end_sample0})${dataUTC(science.end_sample0,catalog)?' · UTC '+dataUTC(science.end_sample0,catalog):''}`);
  put('integration',`${science.duration_ms?.toFixed(6)??'—'} ms · ${science.integration_spectra??science.expected_spectra??'—'} 谱`);
  put('legend',`目标 ${selected.spectrum_target} − 参考 ${selected.reference}`);
}
function matrixPaint(science) {
  const mode=$('matrixMode').value,n=catalog.inputs.length;
  put('matrixTitle',frame.profile==='low'?'基线矩阵 · 聚焦':'基线矩阵');
  const cells=Array.from({length:n},()=>Array(n).fill(null));
  for(const p of science.matrix){
    for(const [reference,target] of [[p.i,p.j],[p.j,p.i]]){
      cells[reference][target]=mode==='phase'?oriented(p,reference,target):mode==='coherence'?p.coherence:quality(p,science.expected_spectra);
    }
  }
  matrix.draw(cells,mode==='phase'?'phase':'coverage',[0,1]);
  $('matrixColor').classList.toggle('coverage',mode!=='phase');
  put('matrixScaleMin',mode==='phase'?phaseText(-180):coherenceText(0));
  put('matrixScaleMax',mode==='phase'?phaseText(180):coherenceText(1));
  const outline=$('matrixSelection');
  outline.hidden=false;
  outline.style.cssText=`left:${100*selected.spectrum_target/n}%;top:${100*selected.reference/n}%;width:${100/n}%;height:${100/n}%`;
  const means=targetIds().map(target=>{
    const cell=cellFor(target);
    return cell?.mean?{...cell,target,mean:[cell.mean[0],cell.mean[1]*(target>selected.reference?-1:1)]}:null;
  });
  if($('phasor').offsetParent) phasor($('phasor'),means);
}
function xIsContiguous(before,after) {
  if(Math.abs(before-after)>2048) return false;
  for(let b=Math.min(before,after)+1;b<Math.max(before,after);b++){
    if(!ownedBins.has(b)) return false;
  }
  return true;
}
function series(bins, transform, index, input=selected.reference) {
  const points=(bins||[]).map((bin,i)=>({bin,x:freqValue(bin,input),y:transform(i)})).sort((a,b)=>a.x-b.x);
  for(let i=1;i<points.length;i++) points[i].break=!xIsContiguous(points[i-1].bin,points[i].bin);
  return {color:colors[index],points};
}
function spectrum(science) {
  const traces=science.traces||[], bins=science.bins||[];
  const amp=traces.map(trace=>series(bins,k=>finite(trace.real[k])&&finite(trace.imag[k])?amplitudeValue(Math.hypot(trace.real[k],trace.imag[k])):null,trace.target));
  const angle=traces.map(trace=>series(bins,k=>phaseValue(phase(trace.real[k],trace.imag[k])),trace.target));
  renderedSpectrum=amp[0]?.points||[];
  const x=cursorBin??selected.bin, axes={xlabel:freqUnit(),cursor:finite(x)?freqValue(x):null};
  const bounds=line($('amplitude'),amp,{...axes,ylabel:amplitudeUnit(),...amplitudeRange});
  if(lockAmplitude&&!amplitudeRange&&renderedSpectrum.length) amplitudeRange={min:bounds.min,max:bounds.max};
  line($('spectrumPhase'),angle,{...axes,min:-phaseLimit(),max:phaseLimit(),ylabel:phaseUnit()});
  const point=renderedSpectrum.find(p=>p.bin===x);
  const phasePoint=angle[0]?.points.find(p=>p.bin===x);
  put('cursor',point?`bin ${point.bin} · ${point.y?.toPrecision(4)??'—'} ${amplitudeUnit()} · ${phasePoint?.y?.toFixed(3)??'—'} ${phaseUnit()}`:'—');
}
function sciencePlot(science){
  readout(science);
  matrixPaint(science);
  switch(choices.science){
    case 'spectrum': spectrum(science);break;
    case 'trend': {
      const factor=timeFactor();
      line($('trend'),targetIds().map(t=>({color:colors[t],points:trend(histories.science.rows,selected.reference,t,selected.bin,$('unwrap').checked).map(p=>({...p,x:p.x*factor,y:phaseValue(p.y)}))})),{
        ...($('unwrap').checked?{}:{min:-phaseLimit(),max:phaseLimit()}),fixedX:[-300*factor,0],xlabel:'距最新数据 / '+$('timeUnit').value,ylabel:phaseUnit()
      });
      break;
    }
    case 'waterfall': {
      const id=$('fallMode').value==='phase'?'phaseWaterfall':'amplitudeWaterfall';
      falls[id].draw();
      break;
    }
  }
}
function table(fast,science) {
  const key=selected.targets;
  if(key!==phaseRowKey){
    phaseRowKey=key;
    phaseRows=new Map();
    $('phaseRows').replaceChildren(...targetIds().map(t=>{
      const tr=document.createElement('tr');
      const cells=Array.from({length:5},()=>tr.appendChild(document.createElement('td')));
      cells[0].textContent=String(t);
      cells[0].style.color=colors[t];
      phaseRows.set(t,cells);
      return tr;
    }));
  }
  for(const [target,cells] of phaseRows){
    const f=fast?.phases?.find(p=>p.target===target), s=cellFor(target);
    const values=[phaseText(f?.mean?phase(...f.mean):null),coherenceText(f?.coherence),f?`${f.count} / ${fast.window_spectra}`:'—',s?`${s.count} / ${science.expected_spectra}`:'—'];
    values.forEach((v,i)=>{if(cells[i+1].textContent!==v) cells[i+1].textContent=v;});
  }
}
function fPlot(science,fast){
  if(fast){
    put('fastWindow',`bin ${fast.focus_bin} · sample0 [${fast.start_sample0}, ${fast.end_sample0})`);
    let count=fast.phases?.find(p=>p.target===selected.spectrum_target)?.count;
    put('fastPhaseInfo',`共同有效谱 ${count??'—'} / ${fast.window_spectra??'—'} · 目标 − 参考`);
    if($('models').open) put('fastContexts',fast.contexts?JSON.stringify(fast.contexts,null,2):'等待模型详情 · 低带宽档仅送聚焦数据');
  }
  switch(choices.fengine){
    case 'fastSpectrum':
      line($('fastSpectrum'),(fast?.power||[]).map(p=>series(fast.bins,k=>powerValue(p.db[k]),p.input,p.input)),{ylabel:powerUnit(),xlabel:freqUnit()});
      break;
    case 'fastWaterfall': falls.fastWaterfall.draw();break;
    case 'fastTrend': {
      const end=histories.fast.rows.at(-1)?.end_sample0,factor=timeFactor();
      line($('fastTrend'),targetIds().map(t=>({color:colors[t],points:histories.fast.rows.map((r,i)=>{
        const p=r.phases.find(p=>p.target===t),previous=histories.fast.rows[i-1];
        return {x:relativeSeconds(r.end_sample0,end)*factor,y:p?.mean?phaseValue(phase(...p.mean)):null,break:!p?.count||Boolean(previous&&relativeSeconds(r.start_sample0,previous.start_sample0)>.05)};
      })})),{min:-phaseLimit(),max:phaseLimit(),fixedX:[-60*factor,0],xlabel:'距最新数据 / '+$('timeUnit').value,ylabel:phaseUnit()});
      break;
    }
    case 'autos':
      line($('autos'),(science?.auto_db||[]).map((values,i)=>series(science.bins,k=>powerValue(values[k]),i,i)),{ylabel:powerUnit(),xlabel:freqUnit()});
      break;
  }
  phasor($('fastPhasor'),fast?.phases||[]);
  table(fast,science);
  const coverage=science?.board_coverage||[],key=JSON.stringify([coverage,science?.expected_spectra]);
  if(key!==coverageKey){
    coverageKey=key;
    $('coverage').replaceChildren(...coverage.map(([board,block,count])=>{
      const span=document.createElement('span');
      span.textContent=`B${board} · ${block} · ${count}/${science.expected_spectra}`;
      span.classList.toggle('bad',BigInt(count)<BigInt(science.expected_spectra??0));
      return span;
    }));
  }
}
function draw(){
  if(tab==='overview') return false;
  if(tab==='science'&&frame?.science){ sciencePlot(frame.science);return true; }
  if(tab==='fengine'&&(frame?.fast||frame?.science)){ fPlot(frame.science,frame.fast);return true; }
  if(tab==='science') {
    matrix.draw([[null]],'phase');
    $('matrixSelection').hidden=true;
  }
  for(const id of ['amplitude','spectrumPhase','trend','autos','fastSpectrum','fastTrend']){
    if($(id).offsetParent) line($(id),[]);
  }
  return false;
}
let lastPaint=0;
function animate(now){
  requestAnimationFrame(animate);
  if(document.hidden||now-lastPaint<1000/30) return;
  lastPaint=now;
  const age=tab==='overview'?now-lastStatus:tab==='fengine'&&choices.fengine!=='autos'?now-lastFast:now-lastScience;
  const hasAge=tab==='overview'?lastStatus:tab==='fengine'&&choices.fengine!=='autos'?lastFast:lastScience;
  const stale=Boolean(hasAge&&age>(tab==='overview'?2500:tab==='fengine'&&choices.fengine!=='autos'?1700:scienceBudget()));
  const disconnected=!socket||socket.readyState!==WebSocket.OPEN;
  document.querySelectorAll('.chart').forEach(chart=>chart.classList.toggle('stale',stale||disconnected||pendingSelection));
  if(stale&&!paused&&!disconnected&&!invalidated&&!pendingSelection&&tab!=='overview'){
    connection('数据滞后',true);
    notice('数据滞后 · 保留最后一帧',true);
  }
  put('ageLabel',tab==='overview'?'状态年龄':'数据年龄');
  put('age',paused&&tab!=='overview'?'已冻结':hasAge?(age<1000?Math.round(Math.max(0,age))+' ms':(age/1000).toFixed(1)+' s'):'—');
  if(dirty){ if(draw()) meters.render++;dirty=false; }
  if(now-meters.at>=1000){
    const seconds=(now-meters.at)/1000;
    for(const [id,key] of [['productHz','science'],['fastHz','fast'],['fps','render']]){
      put(id,(meters[key]/seconds).toFixed(1)+(id==='fps'?' / 30 Hz':' Hz'));
    }
    put('bandwidth',(meters.bytes/seconds/1024).toFixed(1)+' KiB/s');
    Object.assign(meters,{at:now,render:0,science:0,fast:0,bytes:0});
  }
}
function choose(){
  if(!catalog) return;
  const targets=$('targets').value.split(',').map(v=>v.trim());
  if(targets.some(v=>!/^\d+$/.test(v)||Number(v)>=catalog.inputs.length)||new Set(targets.map(Number)).size!==targets.length){
    notice('请输入当前输入轴上的不同目标编号',true);
    return;
  }
  const range=$('range').value.trim();
  let bounds={};
  if(range){
    const match=range.match(/^(\d+)\s*[-:,]\s*(\d+)$/);
    if(!match||+match[2]>0xffffffff||+match[1]>+match[2]||!catalog.raw_bins.some(bin=>bin>=+match[1]&&bin<=+match[2])){
      notice('范围需包含节点分配的 bin，格式为 起始bin-结束bin',true);
      return;
    }
    bounds={from:+match[1],to:+match[2]};
  }
  const ids=targets.map(Number),candidate=Number($('spectrumTarget').value);
  selected={reference:Number($('reference').value),targets:ids.join(','),bin:Number($('bin').value),spectrum_target:ids.includes(candidate)?candidate:ids[0],...bounds};
  populateTargets(ids,selected.spectrum_target);
  if(!paused) clearData();
  updateFrequency();
  updateSubscription(!paused);
}
$('apply').onclick=choose;
for(const id of ['reference','spectrumTarget','bin']) $(id).onchange=choose;
$('targets').onchange=()=>{
  const values=$('targets').value.split(',').map(t=>t.trim());
  if(values.every(v=>/^\d+$/.test(v)&&Number(v)<(catalog?.inputs.length||0))) populateTargets(values.map(Number),selected.spectrum_target);
};
$('pause').onclick=()=>{
  paused=!paused;
  $('pause').textContent=paused?'恢复视图':'暂停视图';
  $('pause').setAttribute('aria-pressed',String(paused));
  for(const control of document.querySelectorAll('#selection input,#selection select,#selection button,[data-chart]')){
    control.disabled=paused;
  }
  updateSubscription(!paused&&tab!=='overview');
};
for(const button of document.querySelectorAll('[data-tab]')){
  button.onclick=()=>{
    if(tab===button.dataset.tab) return;
    tab=button.dataset.tab;
    for(const area of document.querySelectorAll('.workspace')) area.hidden=area.id!==tab;
    for(const other of document.querySelectorAll('[data-tab]')){
      other.classList.toggle('active',other===button);
      other.setAttribute('aria-pressed',String(other===button));
    }
    $('selection').hidden=tab==='overview';
    if(tab==='overview') readDetails();
    updateSubscription(!paused&&tab!=='overview');
    dirty=true;
  };
}
for(const button of document.querySelectorAll('[data-chart]')){
  button.onclick=()=>{
    const chart=button.dataset.chart;
    if(chart===choices[tab]) return;
    choices[tab]=chart;
    for(const sibling of button.parentElement.querySelectorAll('button')){
      sibling.classList.toggle('active',sibling===button);
      sibling.setAttribute('aria-pressed',String(sibling===button));
    }
    if(tab==='science'){
      for(const kind of ['spectrum','trend','waterfall']) $(kind+'View').hidden=chart!==kind;
    } else {
      for(const kind of ['fastSpectrum','fastWaterfall','fastTrend','autos']) $(kind).hidden=chart!==kind;
    }
    if(chart==='waterfall'){falls.amplitudeWaterfall.clear();falls.phaseWaterfall.clear();scienceSequence='';}
    if(chart==='fastWaterfall'){falls.fastWaterfall.clear();fastSequence='';}
    cursorBin=null;
    dirty=true;
    updateSubscription(!paused);
  };
}
function matrixPosition(event){
  const rect=$('matrix').getBoundingClientRect(),n=catalog.inputs.length;
  return [Math.min(n-1,Math.max(0,Math.floor((event.clientY-rect.top)/rect.height*n))),
    Math.min(n-1,Math.max(0,Math.floor((event.clientX-rect.left)/rect.width*n)))];
}
$('matrix').onpointermove=event=>{
  if(!catalog||!frame?.science) return;
  const [r,t]=matrixPosition(event),cell=cellFor(t,r);
  put('matrixLegend',`参考 ${r} → 目标 ${t} · ${phaseText(oriented(cell,r,t))} · ${cell?.count??'—'} 谱`);
};
$('matrix').onpointerleave=()=>put('matrixLegend','纵轴参考 · 横轴目标 · 灰色为空缺');
$('matrix').onclick=event=>{
  if(!catalog||paused) return;
  const [r,t]=matrixPosition(event);
  $('reference').value=r;
  $('targets').value=t;
  populateTargets([t],t);
  choose();
};
for(const id of ['amplitude','spectrumPhase']){
  const el=$(id);
  el.onpointermove=event=>{
    if(!renderedSpectrum.length) return;
    const rect=el.getBoundingClientRect();
    const ratio=Math.max(0,Math.min(1,(event.clientX-rect.left-58)/(rect.width-74)));
    const left=renderedSpectrum[0].x,right=renderedSpectrum.at(-1).x,target=left+ratio*(right-left);
    cursorBin=renderedSpectrum.reduce((best,point)=>Math.abs(point.x-target)<Math.abs(best.x-target)?point:best).bin;
    dirty=true;
  };
  el.onpointerleave=()=>{cursorBin=null;dirty=true;};
  el.onclick=()=>{
    if(cursorBin===null||paused) return;
    $('bin').value=cursorBin;
    choose();
  };
  el.onkeydown=event=>{
    if(!renderedSpectrum.length||paused||!['ArrowLeft','ArrowRight','Enter'].includes(event.key)) return;
    event.preventDefault();
    if(event.key==='Enter'){ el.click();return; }
    const at=renderedSpectrum.findIndex(p=>p.bin===(cursorBin??selected.bin));
    cursorBin=renderedSpectrum[Math.min(renderedSpectrum.length-1,Math.max(0,at+(event.key==='ArrowLeft'?-1:1)))].bin;
    dirty=true;
  };
}
$('scale').onclick=()=>{
  lockAmplitude=!lockAmplitude;amplitudeRange=null;
  $('scale').textContent=lockAmplitude?'解锁量程':'锁定量程';
  $('scale').setAttribute('aria-pressed',String(lockAmplitude));dirty=true;
};
$('matrixMode').onchange=$('unwrap').onchange=()=>{dirty=true;};
$('fallMode').onchange=()=>{
  $('phaseWaterfall').hidden=$('fallMode').value!=='phase';
  $('amplitudeWaterfall').hidden=!$('phaseWaterfall').hidden;
  Object.values(falls).forEach(f=>{f.changed=true;});dirty=true;
};
for(const el of document.querySelectorAll('details')){
  el.ontoggle=()=>{
    if(el.open) for(const other of document.querySelectorAll('details[open]')) if(other!==el) other.open=false;
    if(el.open&&['boardDetails','nodeDetails','networkDetails'].includes(el.id)) readDetails();
    if(el.id==='models'&&tab==='fengine') updateSubscription();
    dirty=true;
  };
}
window.addEventListener('resize',()=>{
  dirty=true;
  Object.values(falls).forEach(f=>{f.changed=true;});
});
document.addEventListener('visibilitychange',()=>updateSubscription(!document.hidden&&!paused&&tab!=='overview'));
window.addEventListener('pagehide',()=>{
  clearTimeout(reconnect);
  if(socket){socket.onclose=null;socket.close();}
  parser.terminate();
  for(const f of Object.values(falls)) f.dispose();
});
connect();
requestAnimationFrame(animate);
