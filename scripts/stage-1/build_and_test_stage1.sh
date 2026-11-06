#!/usr/bin/env bash
set -euo pipefail

export PATH="${HOME}/.cargo/bin:${PATH}"
mkdir -p build/bpf
clang -O2 -g -target bpf -D__TARGET_ARCH_arm64 \
  -I/usr/include/aarch64-linux-gnu -I/usr/include \
  -c bpf/xengine_redirect.bpf.c -o build/bpf/xengine_redirect.bpf.o
cargo fmt --all --check
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings

