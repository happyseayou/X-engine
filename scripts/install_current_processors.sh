#!/bin/bash
# Publish only bgcal and mswriter after Hub has drained their owner. No X service restart.
set -euo pipefail
script_dir=$(dirname "$(realpath "${BASH_SOURCE[0]}")")
package="$(realpath "${1:?candidate directory required}")"
expected="${2:?expected current release SHA256 required}"
case "${3:-}" in
  '') binaries=(bgcal mswriter) ;;
  --bgcal-only) binaries=(bgcal) ;;
  *) echo "expected optional --bgcal-only" >&2; exit 2 ;;
esac
current=/opt/xengine/current
exec 8>"$package/install.lock"
flock -n 8
cd "$package"
test ! -e installed.json
echo "$expected  $current/release.json" | sha256sum --check -
sha256sum --check binary.sha256
python3 - "$current" "${binaries[@]}" <<'CHECK'
import hashlib,json,pathlib,subprocess,sys,urllib.request
p=pathlib.Path(sys.argv[1])
x=json.load(urllib.request.urlopen('http://127.0.0.1:50053/api/managed/v4/status',timeout=5))
if x['state']!='IDLE' or x['running'] or x['writer_active'] or any(v['publisher_active'] for v in x['visibility_outputs']):
    sys.exit('receiver is not idle')
for name in ('bgcal','mswriter'):
    if subprocess.run(['pgrep','-x',name]).returncode!=1:
        sys.exit('processor not stopped: '+name)
session=pathlib.Path('/var/lib/xengine/bgcal/session.json')
# Fresh nodes have no session until bgcal has run for the first time.
try:
    state=json.loads(session.read_text())
except FileNotFoundError:
    if session.is_symlink(): raise
    state=None
if state is not None:
    sys.exit("unreconciled bgcal session")
manifest=json.loads((p/'release.json').read_text())
def sha(path):return hashlib.sha256(path.read_bytes()).hexdigest()
for name in ('bin/xengine','bin/xengine-monitor','bin/bgcal','bin/mswriter','config/contracts/visibility-v1.json','config/contracts/bgcal-v1.json'):
    if sha(p/name)!=manifest['files'][name]:sys.exit('current binary/contract mismatch: '+name)
if sha(pathlib.Path('/opt/mswriter/current/bin/mswriter'))!=manifest['files']['bin/mswriter']:
    sys.exit('independent writer differs')
contract=pathlib.Path('bgcal-v1.json')
if contract.exists():
    if not contract.is_file() or contract.is_symlink() or json.loads(contract.read_bytes())['schema']!='bgcal.v1':
        sys.exit('invalid bgcal contract')
    if sha(contract)+'  bgcal-v1.json' not in pathlib.Path('binary.sha256').read_text().splitlines():
        sys.exit('unverified bgcal contract')
for item in sys.argv[2:]:
    if not pathlib.Path(item).is_file() or pathlib.Path(item).is_symlink():sys.exit('missing candidate')
    if sha(pathlib.Path(item))+'  '+item not in pathlib.Path('binary.sha256').read_text().splitlines():sys.exit('unverified candidate: '+item)
    subprocess.run(['./'+item,'--help'],stdout=subprocess.DEVNULL,check=True)
CHECK
if [[ ${#binaries[@]} -gt 1 ]]; then
  bash "$script_dir/install_current_writer.sh" --check-python
fi
for binary in "${binaries[@]}"; do
  sudo -n install -o root -g root -m 755 "$binary" "$current/bin/.$binary.install"
  sudo -n mv -T "$current/bin/.$binary.install" "$current/bin/$binary"
  cmp "$binary" "$current/bin/$binary"
done
if [[ -f bgcal-v1.json ]]; then
  contract="$current/config/contracts/bgcal-v1.json"
  sudo -n install -o root -g root -m 644 bgcal-v1.json "$contract.install"
  sudo -n mv -T "$contract.install" "$contract"
  cmp bgcal-v1.json "$contract"
fi
sudo -n python3 - "$current" "$expected" "${binaries[@]}" <<'PUBLISH'
import hashlib,json,os,pathlib,sys
p=pathlib.Path(sys.argv[1])
path=p/'release.json'
raw=path.read_bytes()
if hashlib.sha256(raw).hexdigest()!=sys.argv[2]:sys.exit('concurrent release change')
r=json.loads(raw)
for item in sys.argv[3:]:
    r['files']['bin/'+item]=hashlib.sha256((p/'bin'/item).read_bytes()).hexdigest()
if pathlib.Path('bgcal-v1.json').exists():
    name='config/contracts/bgcal-v1.json'
    r['files'][name]=hashlib.sha256((p/name).read_bytes()).hexdigest()
r['processor_update']={'scope':', '.join(sys.argv[3:]),'previous_manifest_sha256':sys.argv[2],'hardware_science_qualification':'not_assessed'}
temp=p/'.release.processors'
with temp.open('x') as f:
    json.dump(r,f,indent=2);f.write('\n');f.flush();os.fsync(f.fileno())
temp.replace(path)
PUBLISH
sha=$(sha256sum "$current/release.json" | cut -d' ' -f1)
if [[ ${#binaries[@]} -gt 1 ]]; then
  bash "$script_dir/install_current_writer.sh" "$sha"
fi
printf '{"release_sha256":"%s","state":"INSTALLED"}\n' "$sha" > installed.json
