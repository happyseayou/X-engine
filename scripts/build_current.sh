#!/usr/bin/env bash
set -euo pipefail
root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$root"
export PATH="$HOME/.cargo/bin:/usr/local/cuda/bin:$PATH"
export CUDA_HOME="${CUDA_HOME:-/usr/local/cuda}"
export XENGINE_CUDA_ARCHITECTURES="${XENGINE_CUDA_ARCHITECTURES:-native}"
export XENGINE_CONTROL_MODE="${XENGINE_CONTROL_MODE:-managed}"
export XENGINE_CURRENT_CONFIG="${XENGINE_CURRENT_CONFIG:-configs/current-managed.yaml}"
export CARGO_TARGET_DIR="$root/target"
unset CARGO_BUILD_TARGET
case "$XENGINE_CONTROL_MODE" in managed) ;; *) echo 'invalid control mode' >&2;exit 1;; esac
mkdir -p build/current-evidence
cargo test --locked -p xengine-protocol -p xengine-core -p xengine-output -p xengine-xdp > build/current-evidence/core.log 2>&1
cargo test --locked -p xengine-gpu --no-default-features > build/current-evidence/memory-selection.log 2>&1
cargo test --locked -p xengine-live --no-default-features --lib > build/current-evidence/products.log 2>&1
cargo test --locked -p xengine-monitor > build/current-evidence/proxy.log 2>&1
cargo build --locked --release -p xengine -p xengine-monitor > build/current-evidence/build.log 2>&1
target/release/xengine --current-config "$XENGINE_CURRENT_CONFIG" --validate-config > build/current-evidence/config.txt
export XENGINE_GPU_CHECK_CPU="$(python3 -c 'import json;print(json.load(open("build/current-evidence/config.txt"))["requested_affinity"]["gpu_cpu"])')"
export XENGINE_GPU_CHECK_DEVICE="$(python3 -c 'import json;print(json.load(open("build/current-evidence/config.txt"))["gpu_device"])')"
export XENGINE_GPU_MEMORY_MODE="$(python3 -c 'import json;print(json.load(open("build/current-evidence/config.txt"))["gpu_memory_mode"])')"
export XENGINE_PREPARE_CPU="$(python3 -c 'import json;v=json.load(open("build/current-evidence/config.txt"))["requested_affinity"].get("prepare_cpu");print("" if v is None else v)')"
export XENGINE_GPU_BATCH="$(python3 -c 'import json;print(json.load(open("build/current-evidence/config.txt"))["gpu_batch"])')"
export XENGINE_PIPELINE_REPORT="$root/build/current-evidence/pipeline.json"
export XENGINE_WRITER_CPU="$(python3 -c 'import json;print(json.load(open("build/current-evidence/config.txt"))["writer_cpu"])')"
export XENGINE_RX_CPUS="$(python3 -c 'import json;print(json.dumps(json.load(open("build/current-evidence/config.txt"))["requested_affinity"]["rx_cpus"]))')"
target/release/xengine --current-gpu-check > build/current-evidence/gpu.json
cuda_test=node_v3::mapped_tests::node_ring_gpu_profiles
cargo test --locked --release -p xengine-live --lib node_v3::mapped::tests -- --nocapture > build/current-evidence/admission.log 2>&1
cargo test --locked --release -p xengine-live --lib "$cuda_test" -- --exact --ignored --nocapture > build/current-evidence/memory-backends.log 2>&1
cargo test --locked --release -p xengine-live --lib node_v3::mapped_tests::arbitrary_input_counts_match_both_memory_backends -- --exact --ignored --nocapture > build/current-evidence/arbitrary-inputs.log 2>&1
cargo test --locked --release -p xengine-live --lib node_v3::mapped_tests::streaming_missing_data_matches_masked_cpu_reference -- --exact --ignored --nocapture > build/current-evidence/streaming-missing.log 2>&1
cargo test --locked --release -p xengine-live --lib node_v3::mapped_tests::streaming_empty_window_keeps_zero_joint_count_and_missing_flags -- --exact --ignored --nocapture > build/current-evidence/streaming-empty.log 2>&1
# The GPU-only gate excludes admission, assembly, CPU copies and integration.
# Exercise the current packet path too; a candidate below real time must never
# reach package publication. This remains offline evidence, not NIC qualification.
cargo test --locked --release -p xengine-live --lib node_v3::tests::full_packet_pipeline_throughput -- --exact --ignored --nocapture > build/current-evidence/packet-pipeline.log 2>&1
bash -n scripts/validate_node_v3.sh
python3 - <<'PY'
import pathlib,json,hashlib,shutil,os,platform
r=pathlib.Path('.');p=r/'build/current';p.mkdir(exist_ok=True)
for d in ('bin','configs','config/contracts','scripts','deploy','evidence'): (p/d).mkdir(parents=True,exist_ok=True)
shutil.copy2(r/'config/contracts/current.json',p/'config/contracts/current.json')
# Remove only known retired build-package tools, never historical data/evidence.
for name in ('qualify_current.py','verify_current_integrity.py','launch_current_qualification.sh'):(p/'scripts'/name).unlink(missing_ok=True)
(p/'configs/fengine_workpoint.json').unlink(missing_ok=True)
for n in ('xengine','xengine-monitor'):shutil.copy2(r/'target/release'/n,p/'bin'/n)
for n in ('current.yaml','current-managed.yaml'):shutil.copy2(r/'configs'/n,p/'configs'/n)
for n in ('current-spark.yaml','current-discrete.yaml'):shutil.copy2(r/'configs'/n,p/'configs'/n)
shutil.copy2(r/os.environ['XENGINE_CURRENT_CONFIG'],p/'configs/current-managed.yaml')
for n in ('validate_node_v3.sh',):shutil.copy2(r/'scripts'/n,p/'scripts'/n)
for f in (r/'deploy').glob('*.service'):shutil.copy2(f,p/'deploy'/f.name)
mode=os.environ['XENGINE_CONTROL_MODE']
if mode=='managed':
 unit=p/'deploy/xengine.service';unit.write_text(unit.read_text().replace('configs/current.yaml','configs/current-managed.yaml'))
for f in (r/'build/current-evidence').iterdir():
 if f.is_file():shutil.copy2(f,p/'evidence'/f.name)
assert 'streaming_missing_data_matches_masked_cpu_reference ... ok' in (p/'evidence/streaming-missing.log').read_text()
assert 'streaming_empty_window_keeps_zero_joint_count_and_missing_flags ... ok' in (p/'evidence/streaming-empty.log').read_text()
files={str(f.relative_to(p)):hashlib.sha256(f.read_bytes()).hexdigest() for f in p.rglob('*') if f.is_file() and f.name!='release.json'}
(p/'release.json').write_text(json.dumps({'product':'xengine-current','build_machine':platform.machine(),'protocol_version':6,'supported_protocol_versions':[6],'managed_contract_version':3,'science_schema':'xengine.node-observation.v1','component_contracts_sha256':hashlib.sha256((p/'config/contracts/current.json').read_bytes()).hexdigest(),'control_mode':mode,'pfb_taps':8,'input_range':[1,256],'bins':4096,'baseline_definition':'Xi*conj(Xj)','gpu_gate':json.loads((p/'evidence/gpu.json').read_text()),'pipeline_gate':json.loads((p/'evidence/pipeline.json').read_text()),'files':files},indent=2)+'\n')
print('Current package ready:',p)
PY
