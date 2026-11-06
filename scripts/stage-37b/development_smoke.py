#!/usr/bin/env python3
"""Short development check, explicitly not the full qualification queue."""
import importlib.util,json,pathlib,argparse,sys,types,time
here=pathlib.Path(__file__).resolve().parents[1]
spec=importlib.util.spec_from_file_location('qualify',here/'qualify_current.py');m=importlib.util.module_from_spec(spec);spec.loader.exec_module(m)
def main():
 p=argparse.ArgumentParser();p.add_argument('--output',type=pathlib.Path,required=True);a=p.parse_args();a.output.mkdir(parents=True,exist_ok=False)
 q=m.Queue.__new__(m.Queue);q.args=types.SimpleNamespace(fengine_config=pathlib.Path('/opt/xengine/current/configs/fengine_workpoint.json'));q.root=a.output;q.api=m.API('http://127.0.0.1:8080','');q.source=None;q.bin=256;q.after=0;q.state={'experiments':[],'cases':[]};q.flush=lambda:None
 try:
  prepared=q.prepare(320);result=q.capture(2,'development-320');m.save(a.output/'development.json',{'prepare':prepared,'recording':result,'status':q.status()});q.stop()
  import subprocess
  r=subprocess.run(['/opt/xengine/current/bin/xengine','--current-review',result['directory']],text=True,stdout=subprocess.PIPE,stderr=subprocess.STDOUT)
  (a.output/'review.log').write_text(r.stdout)
  if r.returncode:raise RuntimeError(r.stdout)
  m.save(a.output/'result.json',{'status':'PASS','qualification':'NOT_RUN','evidence':str(a.output)});print('Short development check PASS; full queue pending')
 except BaseException as e:
  m.save(a.output/'failure.json',{'error':repr(e),'status':q.status()})
  try:q.stop()
  except Exception:pass
  raise
if __name__=='__main__':main()
