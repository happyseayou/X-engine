#!/usr/bin/env python3
"""Fail-stop current single-board F-X qualification; no F-engine source imports."""
import argparse, copy, json, math, os, pathlib, subprocess, time, urllib.error, urllib.request, uuid
ERRORS=('parse_errors','kernel_drops','ring_drops','sequence_gaps','duplicates','gpu_errors','rx_missing_packets','missing_spectra','resync_events','alignment_discarded_packets','kernel_packet_drops','kernel_freeze_events')
PAIRS=[(a,b) for a in range(8) for b in range(a,8)]

def save(path,value):
    path=pathlib.Path(path); tmp=path.with_suffix(path.suffix+'.tmp');tmp.write_text(json.dumps(value,ensure_ascii=False,indent=2)+'\n');tmp.replace(path)
def circular(v): return (v+180)%360-180
class API:
    def __init__(self,url,token): self.url=url.rstrip('/');self.token=token
    def call(self,path,body=None,method=None):
        request_started=time.monotonic();log=path not in ('/api/status','/api/record/status') and not path.startswith('/api/products');
        if log:print(f'{method or ("GET" if body is None else "POST")} {path}',flush=True)
        req=urllib.request.Request(self.url+path,data=None if body is None else json.dumps(body).encode(),method=method or ('GET' if body is None else 'POST'),headers={'Content-Type':'application/json','X-Xengine-Qualification':self.token})
        try:
            with urllib.request.urlopen(req,timeout=240) as r:value=json.load(r)
            if log:print(f'{path} completed {time.monotonic()-request_started:.2f}s',flush=True)
            return value
        except urllib.error.HTTPError as e:
            text=e.read().decode();raise RuntimeError(f'{path}: HTTP{e.code} {text}') from None
    def wait(self,fn,timeout=120):
        end=time.monotonic()+timeout;last=None
        while time.monotonic()<end:
            last=fn()
            if last:return last
            time.sleep(.25)
        raise RuntimeError(f'condition timed out after {timeout}s; last={last}')

def summarize(rows):
    if len(rows)<20:raise RuntimeError('less than two seconds of valid data')
    sums=[0j]*36;counts=[0]*36;minimum_snr=float('inf');minimum_coherence=1.
    for row in rows:
        if row['flags'] or row['invalid_frames']:raise RuntimeError('invalid selected measurement')
        m=row['matrix']
        if any(v is None or not math.isfinite(v) for v in m['snr_db']+m['coherence']):raise RuntimeError('TEST_CONDITIONS_NOT_MET: non-finite SNR/coherence')
        minimum_snr=min(minimum_snr,*m['snr_db']);minimum_coherence=min(minimum_coherence,*m['coherence'])
        for k in range(36):
            n=m['n_valid'][k];sums[k]+=complex(m['real'][k],m['imag'][k])*n;counts[k]+=n
    if any(n==0 for n in counts):raise RuntimeError('zero valid count')
    values=[v/n for v,n in zip(sums,counts)];phase=[math.degrees(math.atan2(v.imag,v.real)) for v in values]
    powers=[values[PAIRS.index((a,a))].real for a in range(8)]
    if minimum_snr<30 or minimum_coherence<.99:raise RuntimeError(f'TEST_CONDITIONS_NOT_MET: SNR={minimum_snr}, coherence={minimum_coherence}')
    return dict(phase_deg=phase,power=powers,n_valid=counts,min_snr_db=minimum_snr,min_coherence=minimum_coherence,sample0_start=rows[0]['sample0_start'],sample0_end=rows[-1]['sample0_end'],model=rows[-1]['model'])

class Queue:
    def __init__(self,args,names=None):
        self.args=args;self.root=args.output;self.root.mkdir(parents=True,exist_ok=False);self.token=uuid.uuid4().hex;self.api=API(args.url,self.token);self.active=pathlib.Path('/var/lib/xengine/qualification/active.json');self.active.parent.mkdir(parents=True,exist_ok=True)
        if self.active.exists():
            old=json.loads(self.active.read_text())
            if old.get('state') in ('starting','running'):
                try:os.kill(old['pid'],0)
                except ProcessLookupError:pass
                else:raise RuntimeError('an existing qualification is alive; do not replace it')
        names=names or ['preflight','prepare320','smoke320','steps320','prepare160','smoke160','steps160','restore320','soak320','readback','ready']
        self.state=dict(state='running',armed=True,pid=os.getpid(),unit=args.unit,current='preflight',token=self.token,steps=[dict(name=n,state='pending') for n in names],experiments=[],cases=[],error=None)
        self.flush();self.source=None;self.bin=256;self.after=0
    def flush(self):save(self.root/'queue-state.json',self.state);save(self.active,self.state)
    def step(self,name,fn):
        self.state['current']=name;r=next(x for x in self.state['steps'] if x['name']==name);r['state']='running';self.flush()
        try:result=fn()
        except BaseException as e:
            r.update(state='FAIL',error=repr(e));self.flush();raise
        r['state']='PASS';r['result']=result;self.flush();return result
    def status(self):return self.api.call('/api/status')
    def source_status(self):return self.api.call('/api/fengine/status')
    def hardware(self):return self.api.call('/api/fengine/correction')
    def stop(self):
        s=self.status()
        if s['running'] or s['state'] in ('starting','faulted'):
            self.api.call('/api/observation/stop',{})
    def prepare(self,rate):
        self.stop();self.api.call('/api/fengine/stop',{})
        status=self.source_status()
        if status.get('core_version')!='0x00010038':raise RuntimeError('F-engine core identity mismatch')
        p=status.get('profile',{})
        if p.get('sample_rate_msps')!=rate or p.get('mode')!='spec_only' or abs(p.get('center_mhz',0)-200)>1e-6:
            cfg=json.loads(self.args.fengine_config.read_text());cfg.update(update_mode='clock_preserving',receiver_stream_accepting=False,board_id=1,clock_reference='onboard_tcxo');cfg['profile']=dict(sample_rate_msps=rate,mode='spec_only',center_mhz=200.)
            for endpoint in cfg['endpoints']:endpoint['enabled']=endpoint['stream']=='SPEC'
            self.api.call('/api/fengine/configure',cfg)
        self.api.call('/api/fengine/gain',dict(expected_board_id=1,receiver_stream_accepting=False,channels=[dict(adc=i,time_gain=1,spec_gain=1,dsa_db=0) for i in range(8)]))
        self.api.call('/api/fengine/dac',dict(expected_board_id=1,center_mhz=200,channels=[dict(channel=i,enabled=True,rf_frequency_mhz=220,amplitude_percent=25,phase_deg=0) for i in range(8)]),method='PUT')
        self.api.call('/api/observation/start',{})
        def running():
            s=self.status()
            if s['state']=='faulted':raise RuntimeError(s['error'])
            return s if s.get('latest_sequence') and s['age_ms']<700 and s['counters'].get('backlog_ms',0)<700 else None
        self.api.wait(running);self.apply([dict(adc=i,delay_ns=0,phase_deg=0) for i in range(8)])
        self.source=self.source_status();dac=self.source['dac']
        if dac['enable_mask']!=255:raise RuntimeError('all eight DACs must be enabled')
        channels=dac['channels'];freq=[r['rf_frequency_mhz']*1e6 for r in channels]
        if len(freq)!=8 or max(freq)-min(freq)>.01:raise RuntimeError('DAC frequencies differ')
        self.fbb=freq[0]-self.source['profile']['center_mhz']*1e6;self.bin=round(self.fbb/(rate*1e6)*4096)%4096
        self.after=self.status().get('latest_sequence') or 0
        h=self.hardware();self.collect(h)
        baseline=self.api.call('/api/baseline',{'bin':self.bin});save(self.root/f'{rate}-source.json',self.source);save(self.root/f'{rate}-initial-baseline.json',baseline)
        return dict(rate_msps=rate,bin=self.bin,dac_phase_epoch=dac['dac_phase_epoch'])
    def apply(self,channels):
        h=self.hardware();out=self.api.call('/api/fengine/correction',dict(expected_board_id=1,expected_correction_id=str(h['correction_id']),model_tag='0',channels=channels));return out
    def collect(self,h):
        wanted=str(h['correction_id']);rows=[];deadline=time.monotonic()+60
        while time.monotonic()<deadline:
            s=self.status()
            if s['state']=='faulted':raise RuntimeError(s['error'])
            values=self.api.call(f'/api/products?after={self.after}&bin={self.bin}')['rows']
            for r in values:
                self.after=r['sequence']
                if r['model']['correction_id']!=wanted or r['flags'] or r['invalid_frames']:
                    rows=[];continue
                if rows and r['sample0_start']!=rows[-1]['sample0_end']:rows=[]
                rows.append(r)
                if len(rows)==20:return rows
            time.sleep(.2)
        raise RuntimeError(f'valid-model two-second measurement timeout, model={wanted}')
    def capture(self,seconds,label):
        before=self.status()['counters'];started_at=time.monotonic();source0=self.source_status();started=self.api.call('/api/record/start',dict(mode='formal',duration_seconds=seconds,selection={'reference':0,'target':1,'bins':[self.bin]}))
        def done():
            r=self.api.call('/api/record/status')
            if r['state']=='failed':raise RuntimeError(r.get('error'))
            return r if r['state']=='completed' else None
        result=self.api.wait(done,seconds+120);after=self.status()['counters'];elapsed=time.monotonic()-started_at;source1=self.source_status()
        errors=[k for k in ERRORS if before[k]!=after[k]]
        if errors:raise RuntimeError('integrity counters changed: '+','.join(errors))
        if source1['dac']['dac_phase_epoch']!=source0['dac']['dac_phase_epoch']:raise RuntimeError('DAC phase reset during fixed capture')
        h=self.hardware()
        if any(h['saturation_by_adc']):raise RuntimeError('rotation saturation is nonzero')
        packet_rate=(after['packets_received']-before['packets_received'])/elapsed
        nominal=(rate:=self.source['profile']['sample_rate_msps'])*1e6/4096*16
        if not .95*nominal<=packet_rate<=1.08*nominal:raise RuntimeError(f'packet rate mismatch: {packet_rate} vs {nominal}')
        entry=dict(label=label,directory=result['directory'],id=result['id'],duration_seconds=seconds,mode='formal',before=before,after=after)
        self.state['experiments'].append(entry);self.flush();return entry
    def compare(self,h,baseline,baseline_hw,rows,name):
        m=summarize(rows);channels={c['adc']:c for c in h['channels']};old={c['adc']:c for c in baseline_hw['channels']};rotation={i:(channels[i]['phase_deg']-old[i]['phase_deg'])-360*self.fbb*(channels[i]['delay_ns']-old[i]['delay_ns'])/1e9 for i in range(8)}
        expected=[circular(rotation[a]-rotation[b]) for a,b in PAIRS];measured=[circular(a-b) for a,b in zip(m['phase_deg'],baseline['phase_deg'])];errors=[circular(a-b) for a,b in zip(measured,expected)];power=[10*math.log10(a/b) for a,b in zip(m['power'],baseline['power'])]
        source=self.source_status()
        if source['dac']['dac_phase_epoch']!=self.source['dac']['dac_phase_epoch']:raise RuntimeError('DAC phase epoch changed during correction steps')
        if max(map(abs,errors))>1 or max(map(abs,power))>.2:
            save(self.root/'failed-comparison.json',dict(operation=name,hardware=h,baseline=baseline,measurement=m,theory_phase_deg=expected,measured_delta_deg=measured,phase_error_deg=errors,power_change_db=power))
            raise RuntimeError(f'{name}: phase/power threshold failed; max_phase={max(map(abs,errors))}, max_power={max(map(abs,power))}')
        if any(h['saturation_by_adc']):raise RuntimeError('new rotation saturation')
        result=dict(operation=name,bin=self.bin,status='PASS',hardware=h,baseline_hardware=baseline_hw,baseline=baseline,measurement=m,theory_phase_deg=expected,measured_delta_deg=measured,phase_error_deg=errors,power_change_db=power,visibility_definition='Xi*conj(Xj)',pairs=PAIRS)
        index=len(self.state['cases']);save(self.root/f'case-{index:03}.json',result);self.state['cases'].append(dict(operation=name,rate_msps=h['sample_rate_msps'],max_abs_phase_error_deg=max(map(abs,errors)),max_abs_power_change_db=max(map(abs,power)),result=f'case-{index:03}.json'));self.flush();self.api.call('/api/event',{'type':'qualification_comparison','result':result});return result
    def sweep(self,rate):
        initial=self.hardware();self.after=self.status()['latest_sequence'];baseline=summarize(self.collect(initial));baseline_hw=initial
        recording=self.api.call('/api/record/start',dict(mode='interactive',duration_seconds=3600,selection={'reference':0,'target':1,'bins':[self.bin]}));before=self.status()['counters']
        for adc in range(8):
            for phase in (90,0):
                h=self.apply([dict(adc=adc,delay_ns=0,phase_deg=phase)]);self.compare(h,baseline,baseline_hw,self.collect(h),f'lane{adc}_phase{phase}')
        sample=1e3/rate
        operations=[('plus90',0,90),('minus90',0,-90),('plus_sample',sample,0),('minus_sample',-sample,0),('fine_1ns',1,0),('zero',0,0)]
        for repetition in range(1,4):
            for name,delay,phase in operations:
                h=self.apply([dict(adc=1,delay_ns=delay,phase_deg=phase)]);self.compare(h,baseline,baseline_hw,self.collect(h),f'repeat{repetition}_{name}')
        self.api.call('/api/record/stop',{})
        result=self.api.wait(lambda:(r if (r:=self.api.call('/api/record/status'))['state']in('completed','failed') else None),120)
        if result['state']!='completed':raise RuntimeError(result['error'])
        after=self.status()['counters']
        if any(before[k]!=after[k] for k in ERRORS):raise RuntimeError('transport/processing error during step sweep')
        entry=dict(label=f'steps{rate}',directory=result['directory'],id=result['id'],mode='interactive');self.state['experiments'].append(entry);self.flush();return dict(cases=34,directory=result['directory'])
    def readback(self):
        self.stop();results=[]
        for exp in self.state['experiments']:
            p=subprocess.run([str(self.args.binary),'--current-review',exp['directory']],stdout=subprocess.PIPE,stderr=subprocess.STDOUT,text=True)
            (self.root/(exp['id']+'-review.log')).write_text(p.stdout)
            if p.returncode:raise RuntimeError('independent product readback failed: '+p.stdout[-2000:])
            results.append(dict(directory=exp['directory'],status='PASS'))
        return results
    def ready(self):
        self.api.call('/api/observation/start',{})
        def healthy():
            s=self.status()
            if s['state']=='faulted':raise RuntimeError(s['error'])
            return s if s.get('latest_sequence') and s['age_ms']<700 else None
        self.api.wait(healthy);self.collect(self.hardware());return dict(url='http://192.168.100.162:8080/',rate_msps=320,manual_acceptance='pending')
    def run(self):
        try:
            self.step('preflight',lambda:dict(status=self.status(),release=json.loads((self.args.binary.parent.parent/'release.json').read_text())))
            self.step('prepare320',lambda:self.prepare(320));self.step('smoke320',lambda:self.capture(60,'smoke320'));self.step('steps320',lambda:self.sweep(320));self.step('prepare160',lambda:self.prepare(160));self.step('smoke160',lambda:self.capture(60,'smoke160'));self.step('steps160',lambda:self.sweep(160));self.step('restore320',lambda:self.prepare(320));self.step('soak320',lambda:self.capture(900,'soak320'));self.step('readback',self.readback);self.step('ready',self.ready)
            self.state.update(state='PASS',armed=False,current='complete');self.flush()
        except BaseException as e:
            self.state.update(state='FAIL',armed=False,error=repr(e));self.flush()
            try:save(self.root/'failure-source.json',self.source_status());save(self.root/'failure-xengine.json',self.status());self.stop()
            except Exception as cleanup:save(self.root/'failure-cleanup.json',{'error':repr(cleanup)})
            raise

def main():
    p=argparse.ArgumentParser();p.add_argument('--output',type=pathlib.Path,required=True);p.add_argument('--url',default='http://127.0.0.1:8080');p.add_argument('--binary',type=pathlib.Path,default=pathlib.Path('/opt/xengine/current/bin/xengine'));p.add_argument('--fengine-config',type=pathlib.Path,default=pathlib.Path('/opt/xengine/current/configs/fengine_workpoint.json'));p.add_argument('--unit',default='manual');a=p.parse_args();Queue(a).run()
if __name__=='__main__':main()
