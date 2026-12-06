#!/usr/bin/env bash
# Short offline regression only: no NIC, services, CUDA device or F requests.
set -euo pipefail
root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$root"
mkdir -p build/node-v3-evidence
cargo test --locked -p mswriter -p xengine-config -p xengine-protocol -p xengine-core -p xengine-xdp -p xengine-output -p xengine-live -p xengine-monitor --no-default-features > build/node-v3-evidence/offline.log 2>&1
cargo check -p xengine --no-default-features > build/node-v3-evidence/check.log 2>&1
node --check apps/xengine-monitor/web/current.js
python3 - <<'PYTHON'
import hashlib,json,pathlib,re,subprocess
p=pathlib.Path('build/node-v3-evidence')
counts=[tuple(map(int,m)) for m in re.findall(r'test result: ok\. (\d+) passed; (\d+) failed; (\d+) ignored', (p/'offline.log').read_text())]
(p/'summary.json').write_text(json.dumps({'schema':'xengine.offline-evidence.v1','status':'PASS','tests_passed':sum(c[0] for c in counts),'tests_ignored':sum(c[2] for c in counts),'source_head':subprocess.check_output(['git','rev-parse','HEAD'],text=True).strip(),'working_tree':'modified','component_contracts_sha256':hashlib.sha256(pathlib.Path('config/contracts/current.json').read_bytes()).hexdigest(),'matrix':['1 board / 1 node / 1 input','1 board / 4 nodes','4 boards / 1 node','4 boards / 32 inputs / 4 nodes'],'gpu_verified':False,'nic_opened':False,'deployed':False,'logs':['offline.log','check.log']},indent=2)+'\n')
PYTHON
printf '%s\n' 'PASS: offline managed X and writer regression; GPU/NIC/throughput remain unqualified.'
