#!/usr/bin/env bash
set -Eeuo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
TX=xengveth0
RX=xengveth1
cleanup() { sudo ip link del "${TX}" 2>/dev/null || true; }
trap cleanup EXIT
cleanup
sudo ip link add "${TX}" type veth peer name "${RX}"
sudo ip link set dev "${TX}" mtu 9000 up
sudo ip link set dev "${RX}" mtu 9000 up
cargo build -q -p xengine-packet-mmap-selftest
sudo "${ROOT}/target/debug/xengine-packet-mmap-selftest" \
  --tx-interface "${TX}" --rx-interface "${RX}"
