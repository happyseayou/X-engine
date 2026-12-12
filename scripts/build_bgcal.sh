#!/usr/bin/env bash
# Native software extension. Preserve the installed raw numeric qualification;
# no GPU arithmetic, capacity qualification, NIC settings or firmware changes.
set -euo pipefail
cd "$(dirname "$0")/.."
export PATH="$HOME/.cargo/bin:/usr/local/cuda/bin:$PATH"
export CUDA_HOME="${CUDA_HOME:-/usr/local/cuda}"
export XENGINE_CUDA_ARCHITECTURES="${XENGINE_CUDA_ARCHITECTURES:-121}"
baseline="${1:-/opt/xengine/current}"
test ! -e build/current
mkdir -p build/bgcal-evidence
cargo test --locked -p bgcal -p xengine-monitor > build/bgcal-evidence/tests.log 2>&1
cargo test --locked -p xengine-live --no-default-features --lib node_v3::visibility > build/bgcal-evidence/outlet-tests.log 2>&1
# Replay needs the writer's ordered model-load event positions.
MSWRITER_TEST_PYTHON="${MSWRITER_TEST_PYTHON:-$baseline/mswriter-python/bin/python}" \
  cargo test --locked -p mswriter --no-default-features --test loopback standalone_writer_seals_exact_hdf5_and_measurement_set > build/bgcal-evidence/writer-tests.log 2>&1
cargo build --locked --release -p xengine -p xengine-monitor -p bgcal -p mswriter > build/bgcal-evidence/build.log 2>&1
target/release/xengine --current-config /etc/xengine/current-managed.yaml --validate-config > build/bgcal-evidence/config.json
python3 - "$baseline" <<'PY'
import hashlib,json,pathlib,platform,shutil,sys
old=pathlib.Path(sys.argv[1]);p=pathlib.Path('build/current')
assert platform.machine()=='aarch64','native Spark build required'
m=json.loads((old/'release.json').read_text())
for n,h in m['files'].items():assert hashlib.sha256((old/n).read_bytes()).hexdigest()==h,n
shutil.copytree(old,p)
for n in ['xengine','xengine-monitor','bgcal','mswriter']:shutil.copy2(pathlib.Path('target/release')/n,p/'bin'/n)
shutil.copy2('config/contracts/bgcal-v1.json',p/'config/contracts/bgcal-v1.json')
shutil.copy2('config/contracts/visibility-v1.json',p/'config/contracts/visibility-v1.json')
shutil.copytree('build/bgcal-evidence',p/'evidence/bgcal',dirs_exist_ok=True)
assert (p/'configs/current-managed.yaml').read_bytes()==pathlib.Path('/etc/xengine/current-managed.yaml').read_bytes(),'receiver profile differs'
m['background_processor']={'schema':'bgcal.v1','status':'software_tests_passed','hardware_science_qualification':'not_assessed','raw_numeric_evidence':'retained; no GPU/kernel arithmetic changes','baseline_release_sha256':hashlib.sha256((old/'release.json').read_bytes()).hexdigest()}
m['files']={str(f.relative_to(p)):hashlib.sha256(f.read_bytes()).hexdigest() for f in p.rglob('*') if f.is_file() and f.name!='release.json'}
(p/'release.json').write_text(json.dumps(m,indent=2)+'\n')
print(json.dumps({'package':str(p),'status':'PASS','hardware_science_qualified':False}))
PY
