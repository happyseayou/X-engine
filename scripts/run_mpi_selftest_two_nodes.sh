#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
OUTPUT="${1:-/home/xieyangfan/xengine-data/stage2-selftest}"
export PATH="${HOME}/.cargo/bin:${PATH}"
cargo build -p xengine-mpi-selftest
exec mpirun \
  --host 192.168.99.120:1,192.168.99.121:1 \
  --map-by ppr:1:node --bind-to none \
  --mca pml ob1 --mca btl self,tcp \
  --mca btl_tcp_if_include enp1s0f0np0 \
  --mca oob_tcp_if_include enp1s0f0np0 \
  --wdir "${ROOT}" \
  "${ROOT}/target/debug/xengine-mpi-selftest" --output "${OUTPUT}"
