#!/usr/bin/env python3
"""Fail-stop offline gate for node-contract/storage candidates; never deploys."""
import argparse,json,os,pathlib,subprocess,time,hashlib
ROOT=pathlib.Path(__file__).resolve().parents[1]
PLAN=[('node_storage',['cargo','test','-p','xengine-output','--test','node_observation','--','--test-threads=1']),
      ('protocol_core',['cargo','test','-p','xengine-protocol','-p','xengine-core','-p','xengine-config']),
      ('live_regression',['cargo','test','-p','xengine-live','--no-default-features','--lib','--','--test-threads=2']),
      ('candidate_cli',['cargo','check','-p','xengine'])]
def atomic(p,v):
 t=p.with_suffix('.tmp');t.write_text(json.dumps(v,ensure_ascii=False,indent=2)+'\n');os.replace(t,p)
def main():
 p=argparse.ArgumentParser();p.add_argument('--output',type=pathlib.Path,required=True);a=p.parse_args();out=a.output.resolve();out.mkdir(parents=True,exist_ok=False)
 files=[p for parent in ('crates','apps','scripts') for p in (ROOT/parent).rglob('*') if p.is_file() and p.suffix in ('.rs','.cu','.py','.toml')]
 hashes={str(p.relative_to(ROOT)):hashlib.sha256(p.read_bytes()).hexdigest() for p in files};atomic(out/'sources.json',hashes)
 state={'state':'RUNNING','pid':os.getpid(),'plan':[n for n,_ in PLAN],'completed':[],'scope':'offline only; no hardware, deployment or scientific qualification'};atomic(out/'progress.json',state)
 for name,cmd in PLAN:
  state['step']=name;state['started_at']=time.time();atomic(out/'progress.json',state)
  if any(hashlib.sha256((ROOT/n).read_bytes()).hexdigest()!=h for n,h in hashes.items()):
   state.update(state='FAIL',error='sources changed during gate');break
  with (out/(name+'.log')).open('w') as log:
   child=subprocess.Popen(cmd,cwd=ROOT,stdout=log,stderr=subprocess.STDOUT)
   state['child_pid']=child.pid;atomic(out/'progress.json',state);rc=child.wait()
  if rc:state.update(state='FAIL',error=f'{name} returned {rc}');break
  state['completed'].append(name)
 else:state['state']='PASS'
 atomic(out/'progress.json',state);atomic(out/'result.json',state)
 return 0 if state['state']=='PASS' else 1
if __name__=='__main__':raise SystemExit(main())
