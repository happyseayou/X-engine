#!/usr/bin/env bash
set -euo pipefail
root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$root"
export PATH="$HOME/.cargo/bin:/usr/local/cuda/bin:$PATH"
export CUDA_HOME="${CUDA_HOME:-/usr/local/cuda}"
export XENGINE_CUDA_ARCHITECTURES="${XENGINE_CUDA_ARCHITECTURES:-121}"
mkdir -p build/current-evidence
cargo test -p xengine-protocol -p xengine-core > build/current-evidence/core.log 2>&1
cargo test -p xengine-live --no-default-features --lib > build/current-evidence/products.log 2>&1
cargo test -p xengine-monitor > build/current-evidence/proxy.log 2>&1
cargo build --release -p xengine -p xengine-monitor > build/current-evidence/build.log 2>&1
target/release/xengine --current-config configs/current.yaml --validate-config > build/current-evidence/config.txt
target/release/xengine --current-gpu-check > build/current-evidence/gpu.json
python3 -m py_compile scripts/qualify_current.py scripts/verify_current_integrity.py
python3 - <<'PY'
import pathlib,json,hashlib,shutil
r=pathlib.Path('.');p=r/'build/current';p.mkdir(exist_ok=True)
for d in ('bin','configs','scripts','deploy','evidence'): (p/d).mkdir(exist_ok=True)
for n in ('xengine','xengine-monitor'):shutil.copy2(r/'target/release'/n,p/'bin'/n)
for n in ('current.yaml','fengine_workpoint.json'):shutil.copy2(r/'configs'/n,p/'configs'/n)
for n in ('qualify_current.py','verify_current_integrity.py','launch_current_qualification.sh'):shutil.copy2(r/'scripts'/n,p/'scripts'/n)
for f in (r/'deploy').glob('*.service'):shutil.copy2(f,p/'deploy'/f.name)
for f in (r/'build/current-evidence').iterdir():
 if f.is_file():shutil.copy2(f,p/'evidence'/f.name)
files={str(f.relative_to(p)):hashlib.sha256(f.read_bytes()).hexdigest() for f in p.rglob('*') if f.is_file() and f.name!='release.json'}
(p/'release.json').write_text(json.dumps({'product':'xengine-current','protocol_version':4,'pfb_taps':8,'inputs':8,'bins':4096,'baseline_definition':'Xi*conj(Xj)','gpu_gate':json.loads((p/'evidence/gpu.json').read_text()),'files':files},indent=2)+'\n')
print('Current package ready:',p)
PY
