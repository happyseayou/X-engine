#!/usr/bin/env bash
# Run only after Hub has stopped/drained the receiver and Processor Agent has
# stopped xengine.service. No F writes or host network changes are performed.
set -euo pipefail
package="${1:?usage: install_current.sh PACKAGE EVIDENCE_DIRECTORY}"
evidence="${2:?immutable installation evidence directory required}"
python3 - "$package" <<'PY'
import json,hashlib,pathlib,sys,platform
p=pathlib.Path(sys.argv[1]);m=json.loads((p/'release.json').read_text())
if m.get('validation',{}).get('profile')=='live_preview':
 assert m['validation']['status']=='PASS' and m['managed_contract_version']==4 and m['science_schema']=='xengine.node-observation.v2'
 assert m['build_machine']==platform.machine()=='aarch64'
 for name in ['integer-gpu.log','integer-archive.log']:
  assert name in m['validation']['tests'] and '1 passed; 0 failed' in (p/'evidence'/name).read_text()
 for n,h in m['files'].items():assert hashlib.sha256((p/n).read_bytes()).hexdigest()==h,n
 assert hashlib.sha256((p/'config/contracts/current.json').read_bytes()).hexdigest()==m['component_contracts_sha256']
 sys.exit(0)
assert m['gpu_gate']['status']=='PASS' and m['gpu_gate']['schema']=='xengine.node-gpu-gate.v2'
assert m['build_machine']==platform.machine(),'package architecture differs from host'
gate=m['gpu_gate'];cfg=json.loads((p/'evidence/config.txt').read_text())
assert {(x['inputs'],x['blocks_per_node']) for x in gate['profiles']}=={(1,16),(8,16),(32,4),(64,2),(128,1)} and len(gate['profiles'])==5
assert all(x['exact_integer_oracle']=='PASS' for x in gate['profiles'])
assert all(x['status']=='PASS' and x['realtime_multiple']>=1.2 for x in gate['profiles'] if x['required'])
pipeline=m['pipeline_gate']
assert pipeline['schema']=='xengine.node-pipeline-gate.v2' and pipeline['memory_mode']==gate['memory_mode']
assert pipeline['record_dump_ms']==100,'capacity gate must use the fastest supported durable dump'
assert pipeline['archive_commit_ms']==1000
assert pipeline['compute_cpu']==cfg['requested_affinity']['gpu_cpu'] and pipeline['rx_cpus']==cfg['requested_affinity']['rx_cpus'] and pipeline['writer_cpu']==cfg['writer_cpu']
assert pipeline.get('prepare_cpu')==cfg['requested_affinity'].get('prepare_cpu') and pipeline['gpu_batch']==cfg['gpu_batch']
assert 'streaming_missing_data_matches_masked_cpu_reference ... ok' in (p/'evidence/streaming-missing.log').read_text()
assert 'streaming_empty_window_keeps_zero_joint_count_and_missing_flags ... ok' in (p/'evidence/streaming-empty.log').read_text()
assert pipeline['gpu_uuid']==gate['device']['uuid']
assert {(x['inputs'],x['channels']) for x in pipeline['profiles']}=={(1,4096),(8,4096),(16,2048),(32,1024),(64,512),(128,256)} and len(pipeline['profiles'])==6
assert all(x['exact_products']=='PASS' and x['recording']['acquisition_result']=='PASS' for x in pipeline['profiles'])
assert all(x['realtime_multiple']>=1.5 for x in pipeline['profiles'] if x['inputs']<=64)
assert cfg['gpu_memory_mode']=='auto' or cfg['gpu_memory_mode']==gate['memory_mode']
assert gate['device']['index']==cfg['gpu_device']
assert gate['thread_affinity']['requested_cpu']==cfg['requested_affinity']['gpu_cpu'] and gate['thread_affinity']['actual_cpus']==[cfg['requested_affinity']['gpu_cpu']]
assert m['control_mode']=='managed' and m['protocol_version']==6 and m['managed_contract_version']==3
assert hashlib.sha256((p/'config/contracts/current.json').read_bytes()).hexdigest()==m['component_contracts_sha256']
for n,h in m['files'].items():assert hashlib.sha256((p/n).read_bytes()).hexdigest()==h,n
PY
test "$(systemctl show xengine.service --property=ActiveState --value)" = inactive
test "$(systemctl show xengine.service --property=MainPID --value)" = 0
test "$(systemctl show t510-time-rx.service --property=ActiveState --value)" = inactive
test ! -e "$evidence"
mkdir -p "$evidence"
if test -e /var/lib/xengine/managed-v3-state.json; then
 python3 - <<'PY'
import json,pathlib
assert json.loads(pathlib.Path('/var/lib/xengine/managed-v3-state.json').read_text()).get('active') is False,'Hub stop/reconcile required'
PY
fi
if test -d /opt/xengine/current; then
 test ! -L /opt/xengine/current
 cp /opt/xengine/current/release.json "$evidence/release-before.json"
 cp -a /opt/xengine/current/configs "$evidence/configs-before"
fi
failed(){ status=$?;trap - ERR;sudo -n systemctl stop xengine.service || true;echo 'Current install failed; evidence retained; no automatic fallback.' >&2;exit "$status"; }
trap failed ERR
sudo -n systemctl stop xengine-monitor.service
sudo -n mkdir -p /opt/xengine
test ! -e /opt/xengine/.current.next
sudo -n cp -a "$package" /opt/xengine/.current.next
sudo -n rm -rf -- /opt/xengine/current
sudo -n mv /opt/xengine/.current.next /opt/xengine/current
sudo -n cp /opt/xengine/current/deploy/xengine.service /opt/xengine/current/deploy/xengine-monitor.service /etc/systemd/system/
sudo -n systemctl daemon-reload
sudo -n systemctl enable xengine.service xengine-monitor.service
# Hub/Processor Agent owns starting the service and the next receiver session.
sudo -n systemctl start xengine-monitor.service
cp /opt/xengine/current/release.json "$evidence/release-after.json"
printf '%s\n' '{"status":"PASS","receiver_started":false,"hardware_writes":false}' > "$evidence/install-complete.json"
trap - ERR
printf '%s\n' 'Installed current; receiver remains stopped. Hub/Processor Agent owns service start.'
