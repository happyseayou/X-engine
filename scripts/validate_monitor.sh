#!/usr/bin/env bash
# Offline only. No NIC, F writes, service changes or Hub calls.
set -euo pipefail
root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$root"
evidence="${1:-build/monitor-validation}"
mkdir -p "$evidence"
cargo test --locked -p xengine-live -p xengine-monitor --no-default-features > "$evidence/rust-tests.log" 2>&1
cargo build --locked -p xengine-monitor > "$evidence/build.log" 2>&1
node --check apps/xengine-monitor/web/current.js
node --check apps/xengine-monitor/web/model.js
node --check apps/xengine-monitor/web/plots.js
node --check apps/xengine-monitor/web/performance.js
node --check apps/xengine-monitor/web/astro.js
node --check apps/xengine-monitor/web/obs3d.js
node tests/panel_model.cjs > "$evidence/model.log"
node tests/panel_astro.cjs > "$evidence/astro.log"
XENGINE_TEST_OUTPUT="$evidence/node" node tests/node_performance_browser.cjs > "$evidence/node.log" 2>&1
XENGINE_TEST_OUTPUT="$evidence/browser" node tests/panel_browser.cjs > "$evidence/browser.log" 2>&1
python3 - "$evidence" <<'PY'
import json,pathlib,re,sys
p=pathlib.Path(sys.argv[1]);counts=re.findall(r'test result: ok\. (\d+) passed;', (p/'rust-tests.log').read_text())
browser=json.loads((p/'browser/result.json').read_text())
assert browser['status']=='PASS' and browser['hardware_writes']==0
(p/'result.json').write_text(json.dumps({'status':'PASS','scope':'offline_display','rust_tests_passed':sum(map(int,counts)),'browser':browser,'deployed':False,'GPU_NIC_noninterference_qualified':False},indent=2)+'\n')
print('PASS offline display validation; native throughput and actual NIC qualification remain required.')
PY
