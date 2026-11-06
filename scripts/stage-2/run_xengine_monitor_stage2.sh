#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
export RUST_LOG="${RUST_LOG:-info}"
exec "${ROOT}/target/release/xengine-monitor" \
  --config "${1:-${ROOT}/configs/cluster-stage2.yaml}"
