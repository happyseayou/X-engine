#!/usr/bin/env bash
set -euo pipefail

sudo apt-get update
sudo apt-get install -y \
  build-essential clang llvm cmake ninja-build pkg-config curl ca-certificates ripgrep \
  libelf-dev libbpf-dev zlib1g-dev linux-tools-common \
  openmpi-bin libopenmpi-dev libhdf5-openmpi-dev hdf5-tools protobuf-compiler

if ! h5pcc -showconfig | grep -q 'Parallel HDF5: yes'; then
  echo "error: h5pcc does not select a parallel HDF5 build" >&2
  exit 1
fi

if ! command -v rustup >/dev/null 2>&1; then
  curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh -s -- -y --profile minimal
fi
"${HOME}/.cargo/bin/rustup" toolchain install stable --profile minimal --component rustfmt --component clippy
