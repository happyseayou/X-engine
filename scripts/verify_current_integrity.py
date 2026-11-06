#!/usr/bin/env python3
"""A complete fixed-model receive/record/readback queue; preserves F parameters."""
import argparse, datetime, hashlib, json, math, pathlib, subprocess, time, threading
from qualify_current import Queue, ERRORS, save, summarize

class IntegrityQueue(Queue):
    def __init__(self,args):
        self.started=time.time()
        self.monitor_error=None
        super().__init__(args,names=['preflight','observe320','soak320','readback','ready'])
    def preflight(self):
        release_path=self.args.binary.parent.parent/'release.json'
        release=json.loads(release_path.read_text())
        if release['gpu_gate']['status']!='PASS':raise RuntimeError('offline gate not passed')
        for name,digest in release['files'].items():
            if hashlib.sha256((release_path.parent/name).read_bytes()).hexdigest()!=digest:raise RuntimeError('installed file identity mismatch: '+name)
        status=self.status()
        if status['counters'].get('integrity_schema')!=2:raise RuntimeError('integrity schema 2 required')
        if status['recording']['state'] in ('armed','recording','draining'):raise RuntimeError('another experiment is active')
        source=self.source_status();h=self.hardware()
        if source['core_version']!='0x00010038' or h['board_id']!=1:raise RuntimeError('F identity mismatch')
        if source['clock']['clock_reference']!='onboard_tcxo':raise RuntimeError('onboard TCXO required; no automatic RF reconfiguration')
        profile=source['profile']
        if profile['sample_rate_msps']!=320 or profile['mode']!='spec_only' or abs(profile['center_mhz']-200)>1e-6:raise RuntimeError('320 SPEC-only / 200 MHz workpoint required')
        dac=source['dac']
        if dac['enable_mask']!=255 or len(dac['channels'])!=8:raise RuntimeError('eight DAC outputs required')
        for c in dac['channels']:
            if not c['enabled'] or abs(c['rf_frequency_mhz']-220)>1e-6 or abs(c['amplitude_percent']-25)>1e-6:raise RuntimeError('DAC workpoint mismatch')
        for c in source['gain']['channels']:
            if c['time_gain']!=1 or c['spec_gain']!=1 or c['dsa_db']!=0:raise RuntimeError('gain/attenuation mismatch')
        if h['valid']!=True or any(h['saturation_by_adc']):raise RuntimeError('invalid correction or rotation saturation')
        self.source=source;self.fbb=dac['channels'][0]['rf_frequency_mhz']*1e6-profile['center_mhz']*1e6;self.bin=round(self.fbb/(320e6)*4096)%4096
        save(self.root/'source-before.json',source);save(self.root/'correction-before.json',h)
        self.phase_epoch=dac['dac_phase_epoch']
        return dict(release=release,source_identity=dict(core_version=source['core_version'],phase_epoch=self.phase_epoch),counters=status['counters'])
    def observe(self):
        status=self.status()
        if not status['running']:self.api.call('/api/observation/start',{})
        def healthy():
            s=self.status()
            if s['state']=='faulted':raise RuntimeError(s['error'])
            return s if s.get('latest_sequence') and s['age_ms']<700 and s['counters']['backlog_ms']<700 else None
        s=self.api.wait(healthy)
        self.after=s['latest_sequence'];h=self.hardware();summary=summarize(self.collect(h))
        baseline=self.api.call('/api/baseline',{'bin':self.bin})
        if self.source_status()['dac']['dac_phase_epoch']!=self.phase_epoch:raise RuntimeError('DAC epoch changed')
        save(self.root/'baseline.json',baseline)
        return dict(model=h['correction_id'],measurement=summary,counters=self.status()['counters'])
    def capture_integrity(self):
        stop=threading.Event();ready=threading.Event()
        def monitor():
            try:
                with (self.root/'integrity-samples.jsonl').open('x') as output:
                    index=0;nic=None;nic_time=None
                    while not stop.is_set():
                        if index%5==0:
                            r=subprocess.run(['sudo','-n','ethtool','-S','enp1s0f0np0'],capture_output=True,text=True,timeout=5)
                            if r.returncode:raise RuntimeError('NIC diagnostics failed: '+r.stderr)
                            nic={}
                            for line in r.stdout.splitlines():
                                if ':' not in line:continue
                                name,value=line.strip().rsplit(':',1)
                                if any(key in name for key in ('discard','drop','error','crc','out_of_buffer','steer_missed','buffer_passed')):
                                    try:nic[name]=int(value.strip())
                                    except ValueError:pass
                            nic_time=str(time.time_ns()//1000000)
                        state=self.status()
                        softnet=[line.split() for line in pathlib.Path('/proc/net/softnet_stat').read_text().splitlines()]
                        row=dict(sample_unix_ms=str(time.time_ns()//1000000),state=state['state'],age_ms=state['age_ms'],counters=state['counters'],nic_sample_unix_ms=nic_time,nic=nic,softnet_dropped_by_cpu=[int(v[1],16) for v in softnet],softnet_time_squeeze_by_cpu=[int(v[2],16) for v in softnet])
                        output.write(json.dumps(row)+'\n');output.flush();ready.set();index+=1;stop.wait(1)
            except BaseException as e:
                self.monitor_error=repr(e);ready.set()
                try:self.api.call('/api/record/stop',{})
                except Exception:pass
        worker=threading.Thread(target=monitor,name='integrity-diagnostics',daemon=True);worker.start()
        try:
            if not ready.wait(10):raise RuntimeError('diagnostic monitor startup timed out')
            if self.monitor_error:raise RuntimeError(self.monitor_error)
            result=self.capture(900,'integrity320')
            if self.monitor_error:raise RuntimeError(self.monitor_error)
            return result
        finally:
            stop.set();worker.join(15)
            if worker.is_alive():raise RuntimeError('diagnostic monitor did not drain')
    def finish_ready(self):
        before=self.status()['counters']
        result=self.ready()
        after=self.status()['counters']
        if any(before[k]!=after[k] for k in ERRORS):raise RuntimeError('integrity counter changed during restored realtime startup')
        source=self.source_status()
        if source['dac']['dac_phase_epoch']!=self.phase_epoch:raise RuntimeError('DAC epoch changed during restart')
        save(self.root/'source-after.json',source);save(self.root/'realtime-after.json',self.status())
        return dict(**result,counters=after)
    def run(self):
        try:
            self.step('preflight',self.preflight)
            self.step('observe320',self.observe)
            self.step('soak320',self.capture_integrity)
            self.step('readback',self.readback)
            self.step('ready',self.finish_ready)
            self.state.update(state='PASS',armed=False,current='complete');self.flush()
        except BaseException as e:
            self.state.update(state='FAIL',armed=False,error=repr(e));self.flush()
            try:
                save(self.root/'failure-xengine.json',self.status());self.stop();save(self.root/'failure-source.json',self.source_status())
            except Exception as cleanup:save(self.root/'failure-cleanup.json',{'error':repr(cleanup)})
            raise
        finally:
            since=datetime.datetime.fromtimestamp(self.started).strftime('%Y-%m-%d %H:%M:%S')
            r=subprocess.run(['journalctl','-u','xengine.service','--since',since,'-o','json','--no-pager'],capture_output=True,text=True)
            (self.root/'data-plane-journal.jsonl').write_text(r.stdout)
            (self.root/'journal-stderr.txt').write_text(r.stderr)
            r=subprocess.run(['sudo','-n','ethtool','-S','enp1s0f0np0'],capture_output=True,text=True)
            (self.root/'nic-after.txt').write_text(r.stdout+r.stderr)
def main():
    p=argparse.ArgumentParser()
    p.add_argument('--output',type=pathlib.Path,required=True);p.add_argument('--url',default='http://127.0.0.1:8080');p.add_argument('--binary',type=pathlib.Path,default=pathlib.Path('/opt/xengine/current/bin/xengine'));p.add_argument('--unit',default='manual')
    IntegrityQueue(p.parse_args()).run()
if __name__=='__main__':main()
