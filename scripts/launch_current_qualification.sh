#!/usr/bin/env bash
set -euo pipefail
case "${1:-}" in
 "") prefix=xengine-qualification; script=qualify_current.py; expected_steps=11 ;;
 --integrity) prefix=xengine-integrity; script=verify_current_integrity.py; expected_steps=5 ;;
 *) echo 'usage: launch_current_qualification.sh [--integrity]' >&2; exit 2 ;;
esac
unit="$prefix-$(date -u +%Y%m%dT%H%M%SZ)"
output="/var/lib/xengine/qualification/$unit"
python3 - <<'PY'
import json,pathlib,os
p=pathlib.Path('/var/lib/xengine/qualification/active.json')
if p.exists():
 q=json.loads(p.read_text())
 if q.get('state') in ('starting','running'):
  try:os.kill(q['pid'],0)
  except ProcessLookupError:pass
  else:raise SystemExit('Original queue is still alive; inspect it, do not resubmit.')
PY
sudo -n systemd-run --unit="$unit" --uid=astrolab --gid=astrolab \
 --property=WorkingDirectory=/opt/xengine/current --property=Restart=no \
 --property=UMask=0027 --property=TimeoutStopSec=45 \
 /usr/bin/python3 "/opt/xengine/current/scripts/$script" --output "$output" --unit "$unit"
for _ in $(seq 1 30); do
 if python3 - "$output" "$unit" "$expected_steps" <<'PY'
import json,pathlib,sys,os
p=pathlib.Path(sys.argv[1])/'queue-state.json'
if not p.exists():raise SystemExit(1)
q=json.loads(p.read_text())
if q['state']=='FAIL':raise SystemExit(q.get('error','queue failed'))
os.kill(q['pid'],0)
assert q['armed'] and q['state']=='running' and len(q['steps'])==int(sys.argv[3])
print(json.dumps({'state':q['state'],'armed':q['armed'],'unit':sys.argv[2],'current':q['current'],'evidence':sys.argv[1]},ensure_ascii=False))
PY
 then
  echo 'Complete queue armed and healthy; stop polling and hand control back.'
  exit 0
 fi
 if ! systemctl is-active --quiet "$unit"; then
  journalctl -u "$unit" -n 30 --no-pager; exit 1
 fi
 sleep 1
done
echo "Queue startup could not be confirmed; inspect $unit without resubmitting" >&2
exit 1
