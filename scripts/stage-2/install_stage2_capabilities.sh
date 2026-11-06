#!/usr/bin/env bash
set -euo pipefail

# Run separately on spark-1 and spark-2. Copies data-plane binaries to local
# ext4 because NFS commonly rejects security.capability xattrs. This does not
# attach XDP or alter NIC settings.
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
DEST="/usr/local/lib/xengine-stage2"

cd "${ROOT}"
test -x target/release/xengine || { echo "build release xengine first" >&2; exit 1; }
test -x target/release/fengine-sim || { echo "build release fengine-sim first" >&2; exit 1; }

sudo install -d -m 0755 "${DEST}"
sudo install -m 0755 target/release/xengine "${DEST}/xengine"
sudo install -m 0755 target/release/fengine-sim "${DEST}/fengine-sim"
sudo setcap cap_bpf,cap_net_admin,cap_net_raw,cap_perfmon+eip "${DEST}/xengine"
sudo setcap cap_bpf,cap_net_admin,cap_net_raw,cap_perfmon+eip "${DEST}/fengine-sim"

getcap "${DEST}/xengine" "${DEST}/fengine-sim"
