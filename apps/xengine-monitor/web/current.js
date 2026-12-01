'use strict';
let previousPackets=null;
const $=id=>document.getElementById(id),colors=['#2469ba','#d67518','#248c65','#9253b4','#c34864','#5a899d','#9d873a','#56627e'];
let status=null,data=null,rate=320000000,center=200000000,busy=false,polling=false,lastReadModel=null,tableDirty=false;
const fmt=(x,n=2)=>typeof x==='number'&&Number.isFinite(x)?x.toFixed(n):'—';
const signed=(x,n=2)=>(typeof x==='number'&&x>0?'+':'')+fmt(x,n);
const wrap=x=>((x+180)%360+360)%360-180;
const esc=s=>String(s).replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
for(const id of ['reference','target'])for(let i=0;i<8;i++)$(id).append(new Option('CH'+i,i));$('target').value='1';
$('lanes').innerHTML=colors.map((c,i)=>`<div class="lane" style="--c:${c}"><b>CH${i}</b><small id="p${i}">等待数据</small><small id="s${i}">SNR —</small></div>`).join('');
const reference=()=>Number($('reference').value),target=()=>Number($('target').value);
function selection(){const f=$('frequencies').value.split(',').map(Number);if(f.length<1||f.length>8||f.some(x=>!Number.isFinite(x)))throw Error('请输入1～8个RF频率');const bins=f.map(x=>Math.round((x*1e6-center)/rate*4096));if(bins.some(x=>x< -2048||x>2047))throw Error('观察频率超出当前频带');return {reference:reference(),target:target(),bins:bins.map(x=>(x+4096)%4096).join(',')}}
function query(){return new URLSearchParams(selection()).toString()}
async function api(path,body,method){const r=await fetch(path,{method:method||(body===undefined?'GET':'POST'),headers:body===undefined?{}:{'Content-Type':'application/json'},body:body===undefined?undefined:JSON.stringify(body)});let value;try{value=await r.json()}catch{throw Error(`HTTP ${r.status}`)}if(!r.ok)throw Error(value.error||value.message||JSON.stringify(value));return value}
function notice(text,bad=false){$('notice').textContent=text;$('notice').classList.toggle('bad',bad)}
async function action(fn){if(busy)return;busy=true;buttons();try{await fn();notice('操作完成，正在等待实际数据确认。')}catch(e){notice(e.message,true)}finally{busy=false;buttons()}}
function leased(){return !status||status.backend?.available===false||status?.control_mode==='managed'||['starting','running'].includes(status?.qualification?.state)}
function managedWorkspace(){
 const managed=status?.control_mode==='managed';$('managedWorkspace').hidden=!managed;
 const url=new URL('http://192.168.99.119/');url.searchParams.set('tab','science');url.searchParams.set('workspace','monitor');
 if(managed&&status.observation_id)url.searchParams.set('observation',String(status.observation_id));
 $('hubHeader').href=url.href;$('hubTracking').href=url.href;
 $('managedObservation').textContent=managed&&status.observation_id?'当前观测 '+status.observation_id:'等待Hub选择观测';
 const rec=status?.recording||{};
 let seconds=null;if(rec.start_sample0&&rec.end_sample0)try{seconds=Number(BigInt(rec.end_sample0)-BigInt(rec.start_sample0))/320000000}catch{}
 $('managedRecording').textContent=rec.state==='recording'?`录制中 · ${rec.dump_ms||100} ms积分 · ${seconds===null?'':seconds+'秒数据时间 · '}全部4096 bin / 36项相关`:'录制状态：'+(rec.state||'未开始');
}
function formal(){return status?.recording?.mode==='formal'&&['armed','recording','draining'].includes(status.recording.state)}
function buttons(){for(const id of ['start','stop','read','baseline','recordStart','recordStop'])$(id).disabled=busy||leased();for(const id of ['apply','applyAll','zero'])$(id).disabled=busy||formal()||leased();$('start').disabled=busy||leased()||Boolean(status?.running);$('stop').disabled=busy||leased()||!status?.running}
function fillHardware(h,force=false){if(!h?.channels)return;const actual=h.channels.find(x=>x.adc===target());if(actual)$('actualTarget').textContent=`硬件 CH${target()}：延迟 ${fmt(actual.delay_ns,6)} ns，中心相位 ${fmt(actual.phase_deg,4)}°；粗 ${actual.coarse_samples} 样本 / 细 ${fmt(actual.fine_ns,6)} ns。`;const id=String(h.correction_id);if(!force&&id===lastReadModel)return;lastReadModel=id;const row=h.channels.find(x=>x.adc===target());if(row){$('delay').value=row.delay_ns;$('phase').value=row.phase_deg}if(!tableDirty||force){$('channelTable').innerHTML=h.channels.map(c=>`<tr><td>CH${c.adc}</td><td><input data-adc="${c.adc}" data-field="delay_ns" type="number" step="0.125" value="${c.delay_ns}"></td><td><input data-adc="${c.adc}" data-field="phase_deg" type="number" min="-180" max="180" value="${c.phase_deg}"></td><td>${c.coarse_samples} 样本 / ${fmt(c.fine_ns,6)} ns</td></tr>`).join('');tableDirty=false}}
async function apply(channels){const h=await api('/api/fengine/correction');const body={expected_board_id:h.board_id,expected_correction_id:String(h.correction_id),channels};$('requestedTarget').textContent='本次请求：'+channels.map(c=>`CH${c.adc} ${c.delay_ns} ns / ${c.phase_deg}°`).join('；');const v=await api('/api/fengine/correction',body);fillHardware(v,true)}
$('start').onclick=()=>action(()=>api('/api/observation/start',{}));$('stop').onclick=()=>action(()=>api('/api/observation/stop',{}));$('read').onclick=()=>action(async()=>fillHardware(await api('/api/fengine/correction'),true));
$('apply').onclick=()=>action(()=>apply([{adc:target(),delay_ns:Number($('delay').value),phase_deg:Number($('phase').value)}]));$('zero').onclick=()=>action(()=>apply(Array.from({length:8},(_,adc)=>({adc,delay_ns:0,phase_deg:0}))));
$('applyAll').onclick=()=>action(()=>apply(Array.from({length:8},(_,adc)=>({adc,delay_ns:Number(document.querySelector(`[data-adc="${adc}"][data-field="delay_ns"]`).value),phase_deg:Number(document.querySelector(`[data-adc="${adc}"][data-field="phase_deg"]`).value)}))));
$('channelTable').oninput=()=>{tableDirty=true};document.querySelectorAll('[data-phase]').forEach(b=>b.onclick=()=>{$('phase').value=b.dataset.phase;$('delay').value=b.dataset.delay});$('oneSample').onclick=()=>{$('phase').value=0;$('delay').value=1e9/rate};
$('baseline').onclick=()=>action(async()=>{const b=await api('/api/baseline',{bin:Number(selection().bins.split(',')[0])});$('baselineInfo').textContent=`已记录模型 ${b.model.correction_id} 的两秒真实基线。`});
$('recordStart').onclick=()=>action(()=>api('/api/record/start',{mode:$('recordMode').value,duration_seconds:Number($('duration').value),selection:{reference:reference(),target:target(),bins:selection().bins.split(',').map(Number)}}));$('recordStop').onclick=()=>action(()=>api('/api/record/stop',{}));
for(const id of ['reference','target'])$(id).onchange=()=>{fillHardware(status?.hardware,true);draw()};$('matrixMode').onchange=()=>drawMatrix();$('unwrap').onchange=()=>drawPhase();
function svgLine(points,color,width=2,extra=''){let d='',open=false;for(const p of points){if(!p||!p.every(Number.isFinite)){open=false;continue}d+=(open?'L':'M')+p[0].toFixed(2)+' '+p[1].toFixed(2);open=true}return `<path d="${d}" fill="none" stroke="${color}" stroke-width="${width}" ${extra}/>`}
function axes(w,h,xmin,xmax,ymin,ymax,xlabel,ylabel){const l=60,r=w-18,t=20,b=h-42;let s='';for(let i=0;i<=4;i++){let x=l+(r-l)*i/4,y=t+(b-t)*i/4;s+=`<path d="M${x} ${t}V${b}M${l} ${y}H${r}" fill="none" stroke="#e2e8ef"/><text x="${x}" y="${b+20}" text-anchor="middle" fill="#607488" font-size="12">${fmt(xmin+(xmax-xmin)*i/4,1)}</text><text x="${l-8}" y="${y+4}" text-anchor="end" fill="#607488" font-size="12">${fmt(ymax-(ymax-ymin)*i/4,1)}</text>`}s+=`<text x="${r}" y="${h-3}" text-anchor="end" font-size="12" fill="#607488">${xlabel}</text><text x="${l}" y="13" font-size="12" fill="#607488">${ylabel}</text>`;return {s,xy:(x,y)=>[l+(x-xmin)/(xmax-xmin)*(r-l),b-(y-ymin)/(ymax-ymin)*(b-t)]}}
function drawMatrix(){const m=data?.matrix;if(!m)return;const pairs=m.pairs,lookup=new Map(pairs.map((p,i)=>[p.join(','),i]));let html='<div></div>'+Array.from({length:8},(_,i)=>`<div class="label">CH${i}</div>`).join('');for(let a=0;a<8;a++){html+=`<div class="label">CH${a}</div>`;for(let b=0;b<8;b++){const k=lookup.get([Math.min(a,b),Math.max(a,b)].join(',')),n=m.n_valid[k],gamma=m.coherence[k],phase=Math.atan2((a<=b?1:-1)*m.imag[k],m.real[k])*180/Math.PI;const mode=$('matrixMode').value,v=mode==='phase'?phase:gamma;const color=!n?'#edf0f4':mode==='phase'?`hsl(${(phase+180)},65%,85%)`:`hsl(210,65%,${97-Math.min(1,gamma||0)*28}%)`;html+=`<div role="button" tabindex="0" class="cell ${a===target()&&b===reference()?'selected':''}" data-target="${a}" data-reference="${b}" style="background:${color}">${n?fmt(v,mode==='phase'?1:3):'—'}${mode==='phase'&&n?'°':''}</div>`}}$('matrix').innerHTML=html;$('matrix').querySelectorAll('.cell').forEach(c=>c.onclick=()=>{if(c.dataset.target===c.dataset.reference)return;$('target').value=c.dataset.target;$('reference').value=c.dataset.reference;fillHardware(status?.hardware,true);draw()});$('matrixCaption').textContent=`${fmt((center+(m.bin<2048?m.bin:m.bin-4096)*rate/4096)/1e6,6)} MHz · 原始bin ${m.bin} · 28对全部计算`}
function drawPhase(){const rows=data?.history||[];if(!rows.length)return;const last=BigInt(rows.at(-1).sample0_end),w=900,h=280,unwrapped=$('unwrap').checked;const series=[];let extrema=[];for(let k=0;k<(rows.at(-1).points?.length||0);k++){let prior=null,acc=0,model=null;const points=rows.map(r=>{const point=r.points[k],angle=point?.phase_deg;if(r.flags||r.invalid_frames||!point?.n_valid||angle===null){prior=null;return null}let a=angle;if(unwrapped){if(prior===null||model!==r.model.correction_id)acc=a;else acc+=wrap(a-prior);prior=a;model=r.model.correction_id;a=acc}extrema.push(a);return [Number(BigInt(r.sample0_end)-last)/320000000,a]});series.push(points)}let ymin=-180,ymax=180;if(unwrapped&&extrema.length){ymin=Math.floor((Math.min(...extrema)-10)/30)*30;ymax=Math.ceil((Math.max(...extrema)+10)/30)*30;if(ymin===ymax)ymax+=30}const a=axes(w,h,-60,0,ymin,ymax,'距最新数据 / s','目标相对参考 / °');let s=a.s;let previous=null;for(const r of rows){if(previous!==null&&r.model.correction_id!==previous){const x=Number(BigInt(r.sample0_start)-last)/320000000;if(x>=-60&&x<=0){const p=a.xy(x,0)[0];s+=`<path d="M${p} 20V238" stroke="#bd7b32" stroke-dasharray="4 4"/><text x="${p+4}" y="31" fill="#9b5d1b" font-size="11">模型${esc(r.model.correction_id)}</text>`}}previous=r.model.correction_id}series.forEach((p,k)=>s+=svgLine(p.map(v=>v&&v[0]>=-60?a.xy(...v):null),colors[k]));if(!unwrapped&&data.baseline?.phases?.[0]!=null){const y=a.xy(0,data.baseline.phases[0])[1];s+=`<path d="M60 ${y}H882" stroke="#9ba9b9" stroke-dasharray="5 4"/>`}$('phasePlot').innerHTML=`<svg viewBox="0 0 ${w} ${h}">${s}</svg>`}
function drawPhasor(){const p=data?.latest?.[0]?.measurement;if(!p)return;const angle=p.phase_deg*Math.PI/180,r=90*Math.min(1,p.coherence||0);let s='<circle cx="150" cy="130" r="90" fill="none" stroke="#cbd9e7"/><path d="M45 130H255M150 25V235" stroke="#dce5ee"/><text x="263" y="135" font-size="13" fill="#607488">0°</text><text x="150" y="20" text-anchor="middle" font-size="13" fill="#607488">+90°</text>';const base=data.baseline?.phases?.[0];if(base!=null){const a=base*Math.PI/180;s+=`<path d="M150 130L${150+90*Math.cos(a)} ${130-90*Math.sin(a)}" stroke="#9ba9b9" stroke-width="2" stroke-dasharray="5 4"/>`}if(p.n_valid){const x=150+r*Math.cos(angle),y=130-r*Math.sin(angle);s+=`<path d="M150 130L${x} ${y}" stroke="#2469ba" stroke-width="3"/><circle cx="${x}" cy="${y}" r="5" fill="#2469ba"/>`}$('phasor').innerHTML=`<svg viewBox="0 0 300 260">${s}</svg>`}
function drawSpectrum(){if(!data?.spectra)return;let ys=data.spectra.flat().filter(p=>p[1]>0).map(p=>10*Math.log10(p[1]));if(!ys.length)return;const ymin=Math.floor(Math.min(...ys)/10)*10,ymax=Math.ceil(Math.max(...ys)/10)*10;const a=axes(1300,280,(center-rate/2)/1e6,(center+rate/2)/1e6,ymin,ymax,'RF / MHz','功率 / dB(count²)');let s=a.s;data.spectra.forEach((row,k)=>s+=svgLine(row.map(p=>p[1]>0?a.xy(p[0],10*Math.log10(p[1])):null),colors[k],1.4));$('spectrum').innerHTML=`<svg viewBox="0 0 1300 280">${s}</svg>`}
function draw(){if(!data)return;const label=`CH${target()} 相对 CH${reference()}`;$('selectionLabel').textContent=label;$('phaseTitle').textContent=label+' · 实测相位';$('csv').href='/api/export.csv?'+query();drawMatrix();drawPhase();drawPhasor();drawSpectrum();const p=data.latest?.[0],c=p?.comparison,m=p?.measurement;$('theory').textContent=c?.theory_deg==null?'—':signed(c.theory_deg)+'°';$('measured').textContent=c?.measured_delta_deg==null?'—':signed(c.measured_delta_deg)+'°';$('error').textContent=c?.phase_error_deg==null?'—':signed(c.phase_error_deg,3)+'°';const verdict={PASS:'符合预期',FAIL:'超出门限',conditions_not_met:'数据条件不满足',baseline_required:'请记录两秒基线',waiting:'等待同模型有效数据'};$('verdict').textContent=data.ready?(verdict[c?.state]||'等待比较'):'数据已停止更新';$('verdict').className=c?.state==='PASS'&&data.ready?'positive':'negative';$('power').textContent=c?.power_target_change_db==null?'—':signed(c.power_target_change_db,3)+' dB';$('coherence').textContent='相干幅度 '+fmt(m?.coherence,6);if(c?.baseline_age_s!=null)$('baselineInfo').textContent=`基线模型 ${c.baseline_model.correction_id} · 已经过 ${fmt(c.baseline_age_s,1)} s；误差包含链路漂移。`;if(data.matrix)for(let i=0;i<8;i++){$('p'+i).textContent=fmt(data.matrix.power[i],0)+' count²';$('s'+i).textContent='SNR '+fmt(data.matrix.snr_db[i],1)+' dB'}}
function showIntegrity(counters){
const c=counters||{};
if(c.integrity_schema>=2){
 const fields=[['rx_missing_packets','接收缺包','包'],['missing_spectra','缺谱','帧'],['resync_events','重对齐','次'],['alignment_discarded_packets','对齐丢弃','包'],['kernel_packet_drops','内核丢包','包'],['kernel_freeze_events','内核缓冲耗尽','次'],['ring_drops','用户环丢包','包'],['parse_errors','解析错误','次'],['duplicates','重复包','包'],['gpu_errors','GPU错误','次']];
 const nonzero=fields.filter(([k])=>(c[k]||0)>0).length;
 $('errors').textContent=nonzero+'项累计异常指标';
 $('integritySummary').textContent=fields.filter(([k],i)=>i<3||(c[k]||0)>0).map(([k,name,unit])=>name+' '+(c[k]||0)+' '+unit).join(' · ');
 $('counterScope').textContent='本进程累计'+(c.process_started_unix_ms?' · 起于 '+new Date(Number(c.process_started_unix_ms)).toLocaleString():'')+'；包含历史增量，录制结果按各自窗口判定';
}else{
 const total=['parse_errors','kernel_drops','ring_drops','sequence_gaps','duplicates','gpu_errors'].reduce((n,k)=>n+(c[k]||0),0);
 $('errors').textContent=String(total);
 $('integritySummary').textContent='旧版综合gap '+(c.sequence_gaps||0)+'（混合计数，不能当作丢包数）';
 $('counterScope').textContent='旧版进程累计';
}}
function clearLive(message){
 data=null;
 for(const id of ['matrix','phasePlot','phasor','spectrum'])$(id).replaceChildren(document.createTextNode(message));
 for(const id of ['theory','measured','error','power'])$(id).textContent='—';
 $('coherence').textContent='相干幅度 —';$('validCount').textContent='有效谱数 —';
 $('baselineInfo').textContent='当前没有有效实时数据；历史基线不用于当前合格判断。';
 for(let i=0;i<8;i++){$('p'+i).textContent='无有效实时数据';$('s'+i).textContent='SNR —'}
}
function exportAvailability(available){for(const a of document.querySelectorAll('.record-controls a'))a.setAttribute('aria-disabled',String(!available))}
for(const a of document.querySelectorAll('.record-controls a'))a.addEventListener('click',e=>{if(a.getAttribute('aria-disabled')==='true')e.preventDefault()});
function offline(s){
 previousPackets=null;clearLive('无有效实时数据');buttons();exportAvailability(false);
 const stopped=s.state==='backend_stopped',message=s.backend?.message||s.error||'X-engine控制接口暂不可用';
 $('connection').textContent=stopped?'X-engine已停止':'X-engine不可用';$('connection').className='badge '+(stopped?'':'bad');
 $('coverage').textContent=stopped?'未接收 / 未计算':'运行状态未确认';$('age').textContent='数据年龄 —';$('pps').textContent='包速率 —';
 $('gpu').textContent='GPU状态不可用';$('errors').textContent='—';$('integritySummary').textContent='当前接收计数不可用';$('counterScope').textContent='不使用历史进程计数代替当前状态';
 $('model').textContent='—';$('applied').textContent='未确认硬件 / GPU模型';$('recordState').textContent='录制状态不可用';$('recordPath').textContent='服务停止期间不能录制或导出；已有记录保留。';
 $('actualTarget').textContent='硬件实际值未读取；当前仅显示服务状态。';$('channelTable').replaceChildren();lastReadModel=null;
 $('verdict').textContent='没有实时合格结论';$('verdict').className='negative';
 $('backendInfo').hidden=false;$('backendMessage').textContent=message;
 const names={inactive:'已停止',active:'运行中',failed:'失败',activating:'正在启动',deactivating:'正在停止'};
 const services=s.backend?.services||{};
 $('serviceStatus').textContent='面板运行正常 · X-engine：'+(names[services.xengine?.ActiveState]||'未知')+' · TIME接收：'+(names[services.time_receiver?.ActiveState]||'未知');
 const history=s.historical_failure;$('historicalFailure').hidden=!history;
 if(history){const at=history.recorded_at_unix_ms?new Date(Number(history.recorded_at_unix_ms)).toLocaleString():'时间未知';$('historicalFailureTitle').textContent='历史故障记录（非当前故障） · '+at;$('historicalFailureBody').textContent=JSON.stringify(history.details,null,2)}
 $('details').textContent=JSON.stringify(s,null,2);notice(message,!stopped);
}
async function poll(){
 if(polling)return;polling=true;
 try{
  status=await api('/api/status');managedWorkspace();
  if(status.backend?.available===false){offline(status);return}
  $('backendInfo').hidden=true;$('historicalFailure').hidden=true;exportAvailability(true);
  rate=status.rate_hz||rate;center=status.center_hz||center;fillHardware(status.hardware);
  const counters=status.counters||{},now=performance.now();
  if(previousPackets){const pps=((counters.packets_received||0)-previousPackets.count)*1000/(now-previousPackets.at);$('pps').textContent='包速率 '+fmt(pps/1e6,3)+' Mpps'}
  previousPackets={count:counters.packets_received||0,at:now};
  const age=status.age_ms,fresh=status.valid_data!==false&&status.running&&age<700&&(counters.backlog_ms||0)<700&&!status.error;
  if(!fresh){clearLive('数据已停止更新');$('verdict').textContent=status.state==='faulted'?'数据通路故障，不作合格判断':'数据已停止更新';$('verdict').className='negative'}
  $('connection').textContent=fresh?'实时数据正常':status.state==='idle'?'观察未启动':status.state||'等待';$('connection').className='badge '+(fresh?'ok':'bad');
  $('rate').textContent=(rate/1e6)+' MS/s';$('age').textContent='数据年龄 '+fmt(age,0)+' ms';
  $('coverage').textContent=fresh?'8路 / 28对':status.state==='faulted'?'计算故障':status.state==='starting'?'正在启动':status.state==='idle'?(leased()?'等待Hub启动观测':'观察未启动'):'等待新谱帧';
  $('gpu').textContent='GPU '+fmt((counters.gpu_batch_us||0)/1000,2)+' ms · 积压 '+fmt(counters.backlog_ms||0,1)+' ms';
  showIntegrity(counters);$('model').textContent=status.model?.correction_id||'—';
  $('applied').textContent=status.model?.correction_id!=null&&status.hardware?.correction_id===status.model.correction_id?'硬件与GPU模型一致':'等待硬件 / GPU一致';
  const rec=status.recording||{};
  $('recordState').textContent=({idle:'未录制',armed:'等待数据边界',recording:'录制中',draining:'正在封口',completed:'记录完成',failed:'记录失败'})[rec.state]||rec.state||'未录制';
  $('recordState').className='badge '+(rec.state==='failed'?'bad':'');$('recordPath').textContent=rec.directory?rec.directory+` · ${rec.dump_ms||100} ms积分（模型边界分段）及1 s汇总`+(rec.error?' · '+rec.error:''):'按实验保存全部频点的整数积累及1 s合并结果。';
  $('details').textContent=JSON.stringify(status,null,2);buttons();
  if(status.control_mode==='managed')notice('由 Center-HUB 托管；此页面仅监控，控制操作请返回 Hub。');
  else if(leased())notice('自动资格队列：'+(status.qualification.current||'准备中')+' · 调参已锁定');
  else notice('这里显示真实相关结果；快捷键只填写参数，应用才写硬件。');
  if(status.error)notice(status.error,true);
  if(rec.id&&['completed','failed'].includes(rec.state)){
   $('recordPath').replaceChildren(document.createTextNode((rec.directory||'')+' · '));
   for(const [ext,label]of [['json','导出本次JSON'],['csv','导出本次CSV'],['comparison','CSV对比']]){const a=document.createElement('a');a.href='/api/experiments/'+encodeURIComponent(rec.id)+(ext==='comparison'?'/comparison.csv':'/export.'+ext);a.textContent=label;a.download='';$('recordPath').append(a,document.createTextNode(' '))}
  }
  if(fresh){data=await api('/api/live?'+query());if(data.ready===false){clearLive('数据已停止更新');$('verdict').textContent='数据已停止更新';$('verdict').className='negative'}else{$('validCount').textContent='有效谱数 '+(data.latest?.[0]?.measurement?.n_valid??'—');draw()}}
 }catch(e){
  status=null;previousPackets=null;clearLive('无法取得实时数据');buttons();exportAvailability(false);
  $('connection').textContent='运行状态暂不可用';$('connection').className='badge bad';$('verdict').textContent='没有实时合格结论';$('verdict').className='negative';
  notice('暂时无法读取运行状态，请稍后重试或查看Center-HUB。',true);$('details').textContent=JSON.stringify({state:'monitor_request_failed',technical_error:e.message},null,2);
 }finally{polling=false}
}
buttons();exportAvailability(false);setInterval(poll,250);poll();
