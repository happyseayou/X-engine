#!/usr/bin/env bash
# For a co-located independent mswriter launched by the Hub Processor Agent.
# The operator must first drain the Hub observation and release its claims.
set -euo pipefail
release="${1:?usage: install_current_writer.sh EXPECTED_X_RELEASE_SHA256}"
src=/opt/xengine/current
dst=/opt/mswriter/current
"$dst/python/bin/python" - <<'CHECK_UVW'
import casacore.tables, astropy.coordinates, importlib.metadata
from astropy_iers_data import IERS_A_FILE, IERS_LEAP_SECOND_FILE
from pathlib import Path
for name, version in {"numpy":"2.3.5", "pyerfa":"2.0.1.5", "astropy":"7.2.0",
                      "astropy-iers-data":"0.2026.11.2.0.34.55"}.items():
    if importlib.metadata.version(name) != version:
        raise SystemExit(f"mswriter requires {name}=={version}")
for file in (IERS_A_FILE, IERS_LEAP_SECOND_FILE):
    if not Path(file).is_file():
        raise SystemExit(f"missing UVW data: {file}")
CHECK_UVW
if [[ "$release" == --check-python ]]; then exit 0; fi
test -x "$dst/bin/mswriter"
test -x "$dst/python/bin/python"
test -f "$dst/visibility-v1.json"
test ! -L "$dst/bin/mswriter"
echo "$release  $src/release.json" | sha256sum --check -
python3 - "$src" <<'PY'
import hashlib,json,pathlib,subprocess,sys,urllib.request
p=pathlib.Path(sys.argv[1])
manifest=json.loads((p/'release.json').read_text())
for name in ['bin/mswriter','config/contracts/visibility-v1.json']:
    if hashlib.sha256((p/name).read_bytes()).hexdigest()!=manifest['files'][name]:
        sys.exit('release mismatch: '+name)
x=json.load(urllib.request.urlopen('http://127.0.0.1:50053/api/managed/v4/status',timeout=8))
if x['state']!='IDLE' or x['running'] or x['writer_active'] or any(v['publisher_active'] for v in x['visibility_outputs']):
    sys.exit('receiver is not idle')
if subprocess.run(['pgrep','-x','mswriter']).returncode!=1:
    sys.exit('independent writer has not stopped or process check failed')
PY
"$src/bin/mswriter" --help >/dev/null
sudo -n install -o root -g root -m 644 "$src/config/contracts/visibility-v1.json" "$dst/visibility-v1.json"
sudo -n install -o root -g root -m 755 "$src/bin/mswriter" "$dst/bin/mswriter"
cmp "$src/config/contracts/visibility-v1.json" "$dst/visibility-v1.json"
cmp "$src/bin/mswriter" "$dst/bin/mswriter"
sha256sum "$dst/visibility-v1.json" "$dst/bin/mswriter"
