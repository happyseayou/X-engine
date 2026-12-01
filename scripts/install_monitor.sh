#!/usr/bin/env bash
# Update only the independently running current panel. Never start a receiver.
set -euo pipefail
binary="${1:?usage: install_monitor.sh BINARY EXPECTED_SHA256 EVIDENCE_DIRECTORY}"
expected="${2:?expected SHA256 required}"
evidence="${3:?evidence directory required}"
current=/opt/xengine/current
test -f "$binary"
test -d "$current"
test ! -L "$current"
test -f "$current/release.json"
test "$(sha256sum "$binary" | cut -d ' ' -f 1)" = "$expected"
mkdir -p "$evidence"
test ! -f "$evidence/install-complete.json"
cp "$current/release.json" "$evidence/release-before.json"
cp "$current/bin/xengine-monitor" "$evidence/monitor-before"
sha256sum "$current/bin/xengine" > "$evidence/xengine-before.sha256"
systemctl show xengine.service t510-time-rx.service --property=Id,ActiveState,SubState,MainPID > "$evidence/receivers-before.txt"
published=0
failed() {
  local status=$?
  trap - ERR
  if [[ "$published" == 1 ]]; then sudo -n systemctl stop xengine-monitor.service || true; fi
  echo 'Panel update failed; evidence retained, receivers unchanged, no fallback.' >&2
  exit "$status"
}
trap failed ERR
sudo -n systemctl stop xengine-monitor.service
published=1
sudo -n install -m 0755 "$binary" "$current/bin/.xengine-monitor.next"
sudo -n mv "$current/bin/.xengine-monitor.next" "$current/bin/xengine-monitor"
sudo -n python3 - "$current" "$expected" <<'PY'
import datetime,hashlib,json,pathlib,sys
root=pathlib.Path(sys.argv[1]);expected=sys.argv[2]
assert hashlib.sha256((root/'bin/xengine-monitor').read_bytes()).hexdigest()==expected
path=root/'release.json';value=json.loads(path.read_text())
value['files']['bin/xengine-monitor']=expected
value['monitor_update']={'updated_at_utc':datetime.datetime.now(datetime.timezone.utc).isoformat(),
 'sha256':expected,'scope':'panel-only','backend_offline_status':True}
temporary=root/'.release.next';temporary.write_text(json.dumps(value,indent=2)+'\n');temporary.replace(path)
PY
sudo -n systemctl start xengine-monitor.service
for _ in $(seq 1 30); do
  if curl --fail --silent --max-time 2 http://127.0.0.1:8080/health/live > "$evidence/monitor-live.json"; then break; fi
  sleep 0.5
done
curl --fail --silent --show-error --max-time 5 http://127.0.0.1:8080/api/status > "$evidence/status-after.json"
sha256sum --check "$evidence/xengine-before.sha256"
systemctl show xengine.service t510-time-rx.service --property=Id,ActiveState,SubState,MainPID > "$evidence/receivers-after.txt"
cmp "$evidence/receivers-before.txt" "$evidence/receivers-after.txt"
python3 - "$evidence" "$current" "$expected" <<'PY'
import json,pathlib,sys
out=pathlib.Path(sys.argv[1]);root=pathlib.Path(sys.argv[2])
status=json.loads((out/'status-after.json').read_text())
assert json.loads((out/'monitor-live.json').read_text())['state']=='alive'
assert json.loads((root/'release.json').read_text())['files']['bin/xengine-monitor']==sys.argv[3]
if status.get('backend',{}).get('available') is False:
 assert status['valid_data'] is False and status['running'] is False
(out/'install-complete.json').write_text(json.dumps({'status':'PASS','scope':'panel-only',
 'receiver_services_unchanged':True,'xengine_binary_unchanged':True,'monitor_sha256':sys.argv[3],
 'panel_state':status['state']},indent=2)+'\n')
print('PASS panel update; receiver services and X-engine binary unchanged; state='+status['state'])
PY
trap - ERR
