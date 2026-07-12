#!/usr/bin/env bash
set -euo pipefail
export PATH="${HOME}/.cargo/bin:${PATH}"

h5pcc -showconfig | grep -E 'HDF5 Version|Parallel HDF5'
h5pcc -showconfig | grep -q 'Parallel HDF5: yes'
mkdir -p build/bpf
clang -O2 -g -target bpf -D__TARGET_ARCH_arm64 \
  -I/usr/include/aarch64-linux-gnu -I/usr/include \
  -c bpf/xengine_redirect.bpf.c -o build/bpf/xengine_redirect.bpf.o
cargo fmt --all --check
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings

OUTPUT="$(mktemp -d /tmp/xengine-stage2-mpi.XXXXXX)"
trap 'rm -rf "${OUTPUT}"' EXIT
cargo build -p xengine-mpi-selftest
mpirun -np 2 target/debug/xengine-mpi-selftest --output "${OUTPUT}"
mpirun -np 2 target/debug/xengine-mpi-selftest --output "${OUTPUT}" --partial
test -f "${OUTPUT}/mpi-selftest/observation-mpi-selftest-window-000000.h5"
test -f "${OUTPUT}/mpi-selftest/observation-mpi-selftest-window-000000.manifest.json"
PARTIAL="${OUTPUT}/mpi-selftest-partial/observation-mpi-selftest-partial-window-000000.h5"
test -f "${PARTIAL}"
h5dump -d /time/integration_present "${PARTIAL}" | grep -q '(0): 1, 1, 0'
