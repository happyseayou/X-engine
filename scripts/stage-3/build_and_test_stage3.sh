#!/usr/bin/env bash
set -Eeuo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "${ROOT}"
export PATH="${HOME}/.cargo/bin:${PATH}"

mkdir -p build/bpf
clang -O2 -g -target bpf -D__TARGET_ARCH_arm64 \
  -I/usr/include/aarch64-linux-gnu -I/usr/include \
  -c bpf/xengine_redirect.bpf.c -o build/bpf/xengine_redirect.bpf.o
cargo fmt --all --check
cargo test --workspace --no-fail-fast
cargo clippy --workspace --all-targets -- -D warnings
cargo build --release -p xengine -p xengine-monitor -p fengine-sim \
  -p xengine-control-cli -p xengine-mpi-selftest -p xengine-gpu-soak
scripts/run_packet_mmap_selftest.sh

target/release/fengine-sim \
  --config configs/sim-spark-1-to-spark-2-stage3.yaml --dry-run
target/release/fengine-sim \
  --config configs/sim-spark-2-to-spark-1-stage3.yaml --dry-run
target/release/xengine \
  --cluster-config configs/cluster-stage3.yaml --validate-config
target/release/xengine-monitor \
  --config configs/cluster-stage3.yaml --validate-config
target/release/xengine-gpu-soak \
  --seconds 60 --required-spectra-per-second 288000
