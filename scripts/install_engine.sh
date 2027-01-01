#!/usr/bin/env bash
# Hub maintenance must already own the board and have stopped the receiver.
# Replace the current engine and its verified wire contract; leave the independent panel available.
set -euo pipefail
binary="${1:?usage: install_engine.sh BINARY EXPECTED_SHA256 GPU_GATE EVIDENCE_DIRECTORY}"
expected="${2:?expected SHA256 required}"
gpu="${3:?GPU gate required}"
evidence="${4:?evidence directory required}"
contract="${5:-/opt/xengine/current/config/contracts/current.json}"
current=/opt/xengine/current
test -d "$current"
test ! -L "$current"
test "$(systemctl show xengine.service --property=ActiveState --value)" = inactive
test "$(systemctl show xengine.service --property=MainPID --value)" = 0
test "$(systemctl show t510-time-rx.service --property=ActiveState --value)" = inactive
test "$(sha256sum "$binary" | cut -d ' ' -f 1)" = "$expected"
python3 - "$gpu" "$current" "$expected" <<'PY'
import hashlib,json,pathlib,sys
gate=json.loads(pathlib.Path(sys.argv[1]).read_text())
assert gate['status']=='PASS'
if gate['schema']=='xengine.ring-residency-gate.v1':
    assert gate['candidate_sha256']==sys.argv[3]
    assert gate['baseline_sha256']==hashlib.sha256((pathlib.Path(sys.argv[2])/'bin/xengine').read_bytes()).hexdigest()
    assert gate['integer_window_diagnostics']=='PASS' and gate['integer_oracle']=='PASS'
    profiles=gate['pipeline_profiles']
    assert {(x['inputs'],x['channels']) for x in profiles}=={(1,4096),(8,4096),(16,2048),(32,1024),(64,512),(128,256)}
    assert len(profiles)==6
    assert all(x['realtime_multiple']>=1.5 and x['relative_to_baseline']>=0.9 for x in profiles if x['inputs']<=64)
elif gate['schema']=='xengine.window-order-gate.v1':
    assert gate['candidate_sha256']==sys.argv[3]
    assert gate['counter_regression']=='PASS' and gate['old_negative_control']=='EXPECTED_MISMATCH'
    assert gate['window_throughput']['realtime_multiple']>=1.2
    assert gate['window_throughput']['relative_to_baseline']>=0.9
    profiles=gate['pipeline_profiles']
    assert {(x['inputs'],x['channels']) for x in profiles}=={(1,4096),(8,4096),(16,2048),(32,1024),(64,512),(128,256)}
    assert len(profiles)==6
    assert all(x['realtime_multiple']>=1.5 and x['relative_to_baseline']>=0.9 for x in profiles if x['inputs']<=64)
elif gate['schema']=='xengine.node-gpu-gate.v2':
    profiles=gate['profiles']
    assert {(x['inputs'],x['blocks_per_node']) for x in profiles}=={(1,16),(8,16),(32,4),(64,2),(128,1)} and len(profiles)==5
    assert all(x['exact_integer_oracle']=='PASS' for x in profiles)
    assert all(x['required'] and x['status']=='PASS' and x['realtime_multiple']>=1.2 for x in profiles if x['inputs']<=64)
else:
    assert gate['schema']=='xengine.node-gpu-gate.v1'
p=pathlib.Path(sys.argv[2]);m=json.loads((p/'release.json').read_text())
assert m['control_mode']=='managed' and m['protocol_version'] in (7,8) and m['managed_contract_version'] in (3,4)
assert hashlib.sha256((p/'config/contracts/current.json').read_bytes()).hexdigest()==m['component_contracts_sha256']
for name,sha in m['files'].items():assert hashlib.sha256((p/name).read_bytes()).hexdigest()==sha,name
PY
mkdir -p "$evidence"
test ! -e "$evidence/install-complete.json"
"$binary" --current-config "$current/configs/current-managed.yaml" --validate-config > "$evidence/config-validation.json"
python3 - "$evidence/config-validation.json" "$current/release.json" "$contract" <<'PYTHON'
import hashlib,json,pathlib,sys
v,m=[json.loads(pathlib.Path(p).read_text()) for p in sys.argv[1:3]]
raw=pathlib.Path(sys.argv[3]).read_bytes()
data=json.loads(raw)['data']
assert v['protocol_version']==data['spec_version']==8 and data['core_version']=='0x0001003b'
assert v['component_contracts_sha256']==hashlib.sha256(raw).hexdigest() and v['contract_version']==m['managed_contract_version']
PYTHON
cp "$current/release.json" "$evidence/release-before.json"
sha256sum "$current/bin/xengine-monitor" > "$evidence/monitor-before.sha256"
published=0
failed() {
  status=$?
  trap - ERR
  if [[ "$published" == 1 ]]; then sudo -n systemctl stop xengine.service || true; fi
  echo 'Current engine update failed; evidence retained, no fallback.' >&2
  exit "$status"
}
trap failed ERR
published=1
sudo -n install -m 0755 "$binary" "$current/bin/.xengine.next"
sudo -n mv "$current/bin/.xengine.next" "$current/bin/xengine"
sudo -n install -m 0644 "$contract" "$current/config/contracts/.current.next"
sudo -n mv "$current/config/contracts/.current.next" "$current/config/contracts/current.json"
sudo -n python3 - "$current" "$expected" "$gpu" "$evidence/config-validation.json" <<'PY'
import datetime,hashlib,json,pathlib,sys
p=pathlib.Path(sys.argv[1]);sha=sys.argv[2]
assert hashlib.sha256((p/'bin/xengine').read_bytes()).hexdigest()==sha
path=p/'release.json';m=json.loads(path.read_text());m['files']['bin/xengine']=sha
v=json.loads(pathlib.Path(sys.argv[4]).read_text())
name='config/contracts/current.json'
assert hashlib.sha256((p/name).read_bytes()).hexdigest()==v['component_contracts_sha256']
m['files'][name]=m['component_contracts_sha256']=v['component_contracts_sha256']
m['protocol_version']=v['protocol_version']
m['supported_protocol_versions']=[v['protocol_version']]
gate=json.loads(pathlib.Path(sys.argv[3]).read_text())
if gate['schema']=='xengine.ring-residency-gate.v1' and gate.get('full_band_windows')=='PASS':
 m['full_band_update']={'updated_at_utc':datetime.datetime.now(datetime.timezone.utc).isoformat(),
  'sha256':sha,'scope':'route-major header checks, 512 KiB packet blocks, IQ hugepage hint, mapped coverage and IQ release after GPU sync',
  'science_qualification':'not_assessed','gate':gate}
elif gate['schema']=='xengine.ring-residency-gate.v1' and gate.get('visibility_outlets')=='unpaced':
 m['visibility_update']={'updated_at_utc':datetime.datetime.now(datetime.timezone.utc).isoformat(),
  'sha256':sha,'scope':'unpaced visibility UDP, bounded per-outlet queue',
  'science_qualification':'not_assessed','gate':gate}
elif gate['schema']=='xengine.ring-residency-gate.v1':
 m['ring_residency_update']={'updated_at_utc':datetime.datetime.now(datetime.timezone.utc).isoformat(),
  'sha256':sha,'scope':'explicit mlock, smaps admission and mapped batch diagnostics',
  'science_qualification':'not_assessed','gate':gate}
elif gate['schema']=='xengine.window-order-gate.v1':
 m['window_order_update']={'updated_at_utc':datetime.datetime.now(datetime.timezone.utc).isoformat(),
  'sha256':sha,'scope':'CUDA window metadata/carry ordering and first count mismatch diagnostics',
  'global_device_barrier_in_hot_path':False,'batch_and_integration_settings':'unchanged',
  'science_qualification':'not_assessed','gate':gate}
elif gate['schema']=='xengine.node-gpu-gate.v2':
 m['engine_update']={'updated_at_utc':datetime.datetime.now(datetime.timezone.utc).isoformat(),
  'sha256':sha,'managed_contract_version':m['managed_contract_version'],'science_schema':m['science_schema'],
  'science_qualification':'not_assessed','gpu_gate':gate}
else:
 m['engine_update']={'updated_at_utc':datetime.datetime.now(datetime.timezone.utc).isoformat(),
 'sha256':sha,'scope':'managed-v3-node','science_schema':'xengine.node-observation.v1',
 'completed_operations_by_id':True,
 'managed_operation_storage':'immutable_disk_receipts',
 'managed_operation_legacy_migration':False,
 'json_f64_roundtrip':True,
 'recording_plan_scope':'active_writer_only; managed observation history remains immutable',
 'writer_lifetime':'until_file_sealing_finishes',
 'recording_dump_ms':[100,500,1000],'recording_max_seconds':86400,
 'tracking_plan_max_segments':16384,
 'gpu_gate':gate}
temporary=p/'.release.next';temporary.write_text(json.dumps(m,indent=2)+'\n');temporary.replace(path)
PY
sha256sum --check "$evidence/monitor-before.sha256"
test "$(systemctl show xengine.service --property=ActiveState --value)" = inactive
python3 - "$evidence" "$expected" <<'PY'
import json,pathlib,sys
(pathlib.Path(sys.argv[1])/'install-complete.json').write_text(json.dumps({
 'status':'PASS','engine_sha256':sys.argv[2],'panel_unchanged':True,
 'receiver_started':False,'hardware_writes':False},indent=2)+'\n')
PY
trap - ERR
echo 'PASS current engine installed; Hub retains restart and observation control'
