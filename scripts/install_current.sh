#!/usr/bin/env bash
set -euo pipefail
package="${1:?usage: install_current.sh PACKAGE}"
python3 - "$package" <<'PY'
import json,hashlib,pathlib,sys
p=pathlib.Path(sys.argv[1]);m=json.loads((p/'release.json').read_text())
assert m['gpu_gate']['status']=='PASS'
assert m.get('control_mode') in ('standalone','managed')
assert m.get('protocol_version')==6 and 6 in m.get('supported_protocol_versions',[])
for n,h in m['files'].items():assert hashlib.sha256((p/n).read_bytes()).hexdigest()==h,n
PY
# First stop the existing receiver; no second reader may run at handoff.
sudo -n systemctl stop xengine.service
python3 - "$package/configs/current.yaml" "$package/release.json" <<'PYTHON'
import pathlib,sys,json,urllib.request,urllib.error,time
url=next(v.split(': ',1)[1].strip() for v in pathlib.Path(sys.argv[1]).read_text().splitlines() if v.startswith('board_agent_url:'))
mode=json.loads(pathlib.Path(sys.argv[2]).read_text())['control_mode']
if mode=='managed':
 with urllib.request.urlopen(url+'/api/v2/status',timeout=60) as response:
  value=json.load(response)
 value=value.get('result',value)
 assert value.get('streaming') is False and value.get('dac',{}).get('enable_mask')==0,'Hub must stop F and mute DAC before managed installation'
 print('Hub-controlled F stop/mute confirmed; managed installer performs no F write')
 raise SystemExit(0)
for attempt in range(8):
 try:
  with urllib.request.urlopen(urllib.request.Request(url+'/api/v2/stop',data=b'{}',headers={'Content-Type':'application/json'}),timeout=60) as r:
   value=json.load(r)
  break
 except urllib.error.HTTPError as e:
  value=json.load(e)
  if value.get('code')!='HARDWARE_BUSY':raise
  time.sleep([.5,1,2,4,8,8,8,8][attempt])
else:raise SystemExit('Agent busy during controlled handover; handover stopped without fallback')
print('F source stopped through existing Agent API')
PYTHON
sudo -n systemctl stop t510-time-rx.service
sudo -n systemctl stop xengine.service xengine-monitor.service
sudo -n mkdir -p /opt/xengine
sudo -n rm -rf -- /opt/xengine/.current.next
sudo -n cp -a "$package" /opt/xengine/.current.next
sudo -n rm -rf -- /opt/xengine/current
sudo -n mv /opt/xengine/.current.next /opt/xengine/current
sudo -n cp /opt/xengine/current/deploy/xengine.service /opt/xengine/current/deploy/xengine-monitor.service /etc/systemd/system/
sudo -n systemctl daemon-reload
sudo -n systemctl enable xengine.service xengine-monitor.service
sudo -n systemctl start xengine.service xengine-monitor.service
for _ in $(seq 1 30); do
 if curl --fail --silent http://127.0.0.1:8080/health/live >/dev/null &&
    curl --fail --silent http://127.0.0.1:50053/api/status >/dev/null; then
  echo 'Installed current X-engine and panel; no observation started'; exit 0
 fi
 sleep 1
done
echo 'Current startup failed; old receiver remains stopped; no automatic fallback' >&2
sudo -n systemctl stop xengine.service
exit 1
