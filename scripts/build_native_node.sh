#!/usr/bin/env bash
# One fail-stop candidate queue on SPARK. Build only: never install, start a
# service, open a capture socket or contact F. Invoke once from a frozen checkout.
set -euo pipefail
node_source="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd -P)"
hub_source="$(realpath "${1:?usage: build_native_node.sh FROZEN_HUB_SOURCE NEW_EVIDENCE_DIRECTORY}")"
node_evidence="$(realpath -m "${2:?new immutable evidence directory required}")"
test "$(uname -m)" = aarch64
test -f "$hub_source/crates/processor-agent/Cargo.toml"
test ! -e "$node_evidence"
mkdir -p "$node_evidence/bin"
export PATH="$HOME/.cargo/bin:/usr/local/cuda/bin:$PATH"
export CUDA_HOME="${CUDA_HOME:-/usr/local/cuda}"
export XENGINE_CUDA_ARCHITECTURES="${XENGINE_CUDA_ARCHITECTURES:-121}"
export XENGINE_CONTROL_MODE=managed
# Artifacts must come from these frozen native workspaces, never an inherited
# cross target or a different checkout's target directory.
unset CARGO_TARGET_DIR CARGO_BUILD_TARGET
stage=source-snapshot
failed() {
  result=$?
  trap - ERR
  python3 - "$node_evidence" "$stage" "$result" <<'PY'
import json,pathlib,sys
p=pathlib.Path(sys.argv[1]);(p/'status.json').write_text(json.dumps({'status':'FAIL','stage':sys.argv[2],'exit_code':int(sys.argv[3]),'deployed':False,'receiver_started':False})+'\n')
PY
  exit "$result"
}
trap failed ERR
python3 - "$node_source" "$hub_source" "$node_evidence" <<'PY'
import hashlib,json,pathlib,sys
x,h,e=map(pathlib.Path,sys.argv[1:])
assert (x/'config/contracts/current.json').read_bytes()==(h/'contracts/current.json').read_bytes(),'component registry differs between frozen X and Hub'
files={}
for root,dirs in [(x,['apps','crates','cuda','config','configs','deploy','scripts']), (h,['crates','contracts','proto'])]:
    candidates=[root/'Cargo.toml',root/'Cargo.lock']
    for name in dirs:
        if (root/name).exists():candidates.extend(p for p in (root/name).rglob('*') if p.is_file())
    for p in candidates:
        if p.is_file() and '__pycache__' not in p.parts and p.suffix!='.pyc':files[str(p)]=hashlib.sha256(p.read_bytes()).hexdigest()
(e/'source-inputs.json').write_text(json.dumps(files,sort_keys=True,indent=2)+'\n')
PY
stage=host-evidence
{
  uname -a
  rustc --version
  cargo --version
  "$CUDA_HOME/bin/nvcc" --version
  pkg-config --modversion hdf5 libbpf libelf
  nvidia-smi --query-gpu=name,uuid,compute_cap,driver_version --format=csv
  python3 -c 'import json,os;print(json.dumps({"allowed_cpus":sorted(os.sched_getaffinity(0))}))'
} > "$node_evidence/host.txt" 2>&1
stage=processor-agent-build
(
  cd "$hub_source"
  cargo build --locked --release -p processor-agent
) > "$node_evidence/processor-agent-build.log" 2>&1
cp "$hub_source/target/release/processor-agent" "$node_evidence/bin/processor-agent"
stage=xengine-build-and-gpu-gate
bash "$node_source/scripts/build_current.sh" > "$node_evidence/xengine-build.log" 2>&1
stage=source-and-artifact-verification
python3 - "$node_source" "$hub_source" "$node_evidence" <<'PY'
import hashlib,json,pathlib,platform,sys
x,h,e=map(pathlib.Path,sys.argv[1:])
for name,digest in json.loads((e/'source-inputs.json').read_text()).items():
    assert hashlib.sha256(pathlib.Path(name).read_bytes()).hexdigest()==digest,'frozen build input changed: '+name
p=x/'build/current';m=json.loads((p/'release.json').read_text())
assert m['gpu_gate']['status']=='PASS' and m['build_machine']==platform.machine()=='aarch64'
for name,digest in m['files'].items():assert hashlib.sha256((p/name).read_bytes()).hexdigest()==digest,name
agent=e/'bin/processor-agent'
result={'schema':'xengine.native-node-candidate.v1','status':'PASS','xengine_package':str(p),'processor_agent':str(agent),'processor_agent_sha256':hashlib.sha256(agent.read_bytes()).hexdigest(),'xengine_release_sha256':hashlib.sha256((p/'release.json').read_bytes()).hexdigest(),'component_contracts_sha256':m['component_contracts_sha256'],'gpu_gate':m['gpu_gate'],'source_snapshot_sha256':hashlib.sha256((e/'source-inputs.json').read_bytes()).hexdigest(),'deployed':False,'receiver_started':False,'network_qualified':False}
(e/'candidate.json').write_text(json.dumps(result,indent=2)+'\n')
(e/'status.json').write_text(json.dumps({'status':'PASS','stage':'candidate-ready','deployed':False,'receiver_started':False})+'\n')
PY
trap - ERR
printf 'Native node candidate ready: %s/candidate.json\n' "$node_evidence"
