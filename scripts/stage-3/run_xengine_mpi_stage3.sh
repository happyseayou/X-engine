#!/usr/bin/env bash
set -Eeuo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
CLUSTER_CONFIG="${1:-${ROOT}/configs/cluster-stage3.yaml}"
XENGINE_BIN="${XENGINE_BIN:-/usr/local/lib/xengine-stage3/xengine}"
XENGINE_GIT_COMMIT="${XENGINE_GIT_COMMIT:-$(git -C "${ROOT}" rev-parse HEAD)}"
export XENGINE_BIN XENGINE_GIT_COMMIT RUST_LOG="${RUST_LOG:-info}"
test -x "${XENGINE_BIN}" || { echo "missing ${XENGINE_BIN}" >&2; exit 1; }

exec mpirun \
  --host 192.168.99.120:1,192.168.99.121:1 \
  --map-by ppr:1:node --bind-to none \
  --mca pml ob1 --mca btl self,tcp \
  --mca btl_tcp_if_include enp1s0f0np0 \
  --mca oob_tcp_if_include enp1s0f0np0 \
  -x XENGINE_BIN -x XENGINE_GIT_COMMIT -x RUST_LOG \
  --wdir "${ROOT}" \
  "${XENGINE_BIN}" --cluster-config "${CLUSTER_CONFIG}"
