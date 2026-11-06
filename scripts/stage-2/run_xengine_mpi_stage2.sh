#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
CLUSTER_CONFIG="${1:-${ROOT}/configs/cluster-stage2.yaml}"
export PATH="${HOME}/.cargo/bin:${PATH}"
export XENGINE_BPF_OBJECT="${ROOT}/build/bpf/xengine_redirect.bpf.o"
XENGINE_BIN="${XENGINE_BIN:-${ROOT}/target/release/xengine}"
export XENGINE_BIN
XENGINE_XDP_ATTACH_MODE="${XENGINE_XDP_ATTACH_MODE:-driver}"
export XENGINE_XDP_ATTACH_MODE

test -x "${XENGINE_BIN}" || {
  echo "XENGINE_BIN=${XENGINE_BIN} is missing; build or install the capability binary" >&2
  exit 1
}

exec mpirun \
  --host 192.168.99.120:1,192.168.99.121:1 \
  --map-by ppr:1:node --bind-to none \
  --mca pml ob1 --mca btl self,tcp \
  --mca btl_tcp_if_include enp1s0f0np0 \
  --mca oob_tcp_if_include enp1s0f0np0 \
  -x XENGINE_BPF_OBJECT -x XENGINE_BIN -x XENGINE_XDP_ATTACH_MODE -x RUST_LOG="${RUST_LOG:-info}" \
  --wdir "${ROOT}" \
  "${XENGINE_BIN}" --cluster-config "${CLUSTER_CONFIG}"
