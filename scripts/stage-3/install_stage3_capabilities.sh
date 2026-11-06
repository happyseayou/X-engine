#!/usr/bin/env bash
set -Eeuo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
DEST="/usr/local/lib/xengine-stage3"
for binary in xengine fengine-sim; do
  test -x "${ROOT}/target/release/${binary}" || {
    echo "missing target/release/${binary}; run build_and_test_stage3.sh" >&2
    exit 1
  }
done
sudo install -d -m 0755 "${DEST}"
sudo install -m 0755 "${ROOT}/target/release/xengine" "${DEST}/xengine"
sudo install -m 0755 "${ROOT}/target/release/fengine-sim" "${DEST}/fengine-sim"
git -C "${ROOT}" rev-parse HEAD | sudo tee "${DEST}/commit" >/dev/null
for binary in xengine fengine-sim; do
  sudo setcap cap_net_raw+ep "${DEST}/${binary}"
done
getcap "${DEST}/xengine" "${DEST}/fengine-sim"
