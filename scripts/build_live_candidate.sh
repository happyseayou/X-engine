#!/usr/bin/env bash
# Native live-trial package: targeted correctness only, no capacity qualification.
set -euo pipefail
cd "$(dirname "$0")/.."
export PATH="$HOME/.cargo/bin:/usr/local/cuda/bin:$PATH"
export CUDA_HOME="${CUDA_HOME:-/usr/local/cuda}"
export XENGINE_CUDA_ARCHITECTURES="${XENGINE_CUDA_ARCHITECTURES:-121}"
export CARGO_TARGET_DIR="$PWD/target"
unset CARGO_BUILD_TARGET
evidence="$PWD/build/live-evidence"
mkdir -p "$evidence"
config="${XENGINE_CURRENT_CONFIG:-configs/current-managed.yaml}"
cargo test --locked -p xengine-output --test node_observation integer_spectrum_windows > "$evidence/integer-archive.log" 2>&1
cargo build --locked --release -p xengine -p xengine-monitor > "$evidence/build.log" 2>&1
target/release/xengine --current-config "$config" --validate-config > "$evidence/config.json"
export XENGINE_GPU_CHECK_CPU="$(python3 -c 'import json;print(json.load(open("build/live-evidence/config.json"))["requested_affinity"]["gpu_cpu"])')"
export XENGINE_GPU_CHECK_DEVICE="$(python3 -c 'import json;print(json.load(open("build/live-evidence/config.json"))["gpu_device"])')"
cargo test --locked --release -p xengine-live --lib node_v3::mapped_tests::integer_windows_gpu_exact_oracle -- --exact --ignored --nocapture > "$evidence/integer-gpu.log" 2>&1
python3 - "$config" <<'PY'
import pathlib,sys,json,hashlib,shutil,platform
r=pathlib.Path('.');p=r/'build/current';e=r/'build/live-evidence'
assert platform.machine()=='aarch64','live deployment must be native SPARK build'
for f in ['integer-gpu.log','integer-archive.log']:assert '1 passed; 0 failed' in (e/f).read_text(),f
assert not p.exists(),'candidate package already exists; inspect original queue'
for name in ['bin','configs','config/contracts','deploy','evidence']:(p/name).mkdir(parents=True,exist_ok=True)
for name in ['xengine','xengine-monitor']:shutil.copy2(r/'target/release'/name,p/'bin'/name)
shutil.copy2(sys.argv[1],p/'configs/current-managed.yaml')
shutil.copytree(r/'deploy',p/'deploy',dirs_exist_ok=True)
unit=p/'deploy/xengine.service';unit.write_text(unit.read_text().replace('configs/current.yaml','configs/current-managed.yaml'))
shutil.copy2(r/'config/contracts/current.json',p/'config/contracts/current.json')
shutil.copytree(e,p/'evidence',dirs_exist_ok=True)
files={str(f.relative_to(p)):hashlib.sha256(f.read_bytes()).hexdigest() for f in p.rglob('*') if f.is_file()}
m={'product':'xengine-current','build_machine':platform.machine(),'protocol_version':6,'managed_contract_version':4,'science_schema':'xengine.node-observation.v2','control_mode':'managed','component_contracts_sha256':files['config/contracts/current.json'],'validation':{'profile':'live_preview','status':'PASS','scope':'short segmented GPU/CPU integer oracle plus synthetic archive; no capacity, soak or hardware scientific qualification','tests':['integer-gpu.log','integer-archive.log']},'files':files}
(p/'release.json').write_text(json.dumps(m,indent=2)+'\n')
print(json.dumps({'status':'PASS','package':str(p),'validation':m['validation']}))
PY
