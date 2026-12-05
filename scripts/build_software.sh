#!/usr/bin/env bash
# Software-only build. Reuse numeric/GPU evidence only when its full source
# closure and deployed package are unchanged. Never run an implicit GPU suite.
set -euo pipefail
root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd -P)"
baseline="$(realpath "${1:?usage: build_software.sh BASELINE_SOURCE BASELINE_PACKAGE}")"
package="$(realpath "${2:?qualified baseline package required}")"
cd "$root"
export PATH="$HOME/.cargo/bin:/usr/local/cuda/bin:$PATH"
export CUDA_HOME="${CUDA_HOME:-/usr/local/cuda}"
export XENGINE_CUDA_ARCHITECTURES="${XENGINE_CUDA_ARCHITECTURES:-121}"
export CARGO_TARGET_DIR="$root/target"
unset CARGO_BUILD_TARGET
test ! -e build/current
mkdir -p build/software-evidence
python3 - "$root" "$baseline" "$package" <<'PY'
import hashlib,json,pathlib,sys
new,old,p=map(pathlib.Path,sys.argv[1:]);m=json.loads((p/'release.json').read_text())
assert m['gpu_gate']['status']=='PASS'
import subprocess
host=(old.parent/'native-evidence/host.txt').read_text()
assert subprocess.check_output(['rustc','--version'],text=True).strip() in host,'Rust toolchain changed'
for line in subprocess.check_output(['/usr/local/cuda/bin/nvcc','--version'],text=True).splitlines():assert line in host,'CUDA toolchain changed'
for n,sha in m['files'].items():assert hashlib.sha256((p/n).read_bytes()).hexdigest()==sha,n
def closure(root):
 result={}
 for directory in ['apps','crates','cuda','config/contracts']:
  for f in (root/directory).rglob('*'):
   if not f.is_file() or f.suffix=='.pyc' or '__pycache__' in f.parts:continue
   n=str(f.relative_to(root))
   if n.startswith('apps/xengine-monitor/') or n=='crates/xengine-live/src/node_v3/monitor.rs':continue
   result[n]=hashlib.sha256(f.read_bytes()).hexdigest()
 for n in ['Cargo.toml','Cargo.lock']:result[n]=hashlib.sha256((root/n).read_bytes()).hexdigest()
 return result
a,b=closure(new),closure(old)
assert a==b,'non-display compute inputs changed: full qualification must be explicitly selected'
v={'status':'PASS','scope':'unchanged compute source closure; no GPU tests rerun','source_closure':a,'baseline_release_sha256':hashlib.sha256((p/'release.json').read_bytes()).hexdigest(),'baseline_package':str(p)}
(new/'build/software-evidence/compute-reuse.json').write_text(json.dumps(v,indent=2)+'\n')
PY
cargo test --locked -p xengine-config -p xengine-monitor > build/software-evidence/control-tests.log 2>&1
cargo test --locked -p xengine-live --no-default-features --lib node_v3::monitor > build/software-evidence/display-tests.log 2>&1
cargo build --locked --release -p xengine -p xengine-monitor > build/software-evidence/build.log 2>&1
target/release/xengine --current-config "${XENGINE_CURRENT_CONFIG:-configs/current-managed.yaml}" --validate-config > build/software-evidence/config.txt
python3 - "$package" <<'PY'
import hashlib,json,pathlib,platform,shutil,sys
r=pathlib.Path('.');old=pathlib.Path(sys.argv[1]);p=r/'build/current';shutil.copytree(old,p)
m=json.loads((p/'release.json').read_text());assert m['build_machine']==platform.machine()
for n in ['xengine','xengine-monitor']:shutil.copy2(r/'target/release'/n,p/'bin'/n)
for f in (r/'build/software-evidence').iterdir():shutil.copy2(f,p/'evidence'/('software-'+f.name))
assert json.loads((p/'evidence/config.txt').read_text())==json.loads((p/'evidence/software-config.txt').read_text()),'GPU/NIC/performance configuration changed'
m['software_verification']={'status':'PASS','gpu_evidence':'reused for unchanged compute source closure','evidence':'evidence/software-compute-reuse.json','science_qualified':False}
m['files']={str(f.relative_to(p)):hashlib.sha256(f.read_bytes()).hexdigest() for f in p.rglob('*') if f.is_file() and f.name!='release.json'}
(p/'release.json').write_text(json.dumps(m,indent=2)+'\n')
print('Software package ready; unchanged compute qualification evidence explicitly retained')
PY
