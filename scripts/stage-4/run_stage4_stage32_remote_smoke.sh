#!/usr/bin/env bash
set -Eeuo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cluster_160="${root}/configs/cluster-stage4-singleton.yaml"
cluster_320="${root}/configs/cluster-stage4-stage32-320-singleton.yaml"
sim_160="${root}/configs/sim-stage4-stage32-160-v3.yaml"
sim_320="${root}/configs/sim-stage4-stage32-320-v3-32input.yaml"
run_dir="${root}/run/stage4-stage32-smoke"
export CUDA_HOME="${CUDA_HOME:-/usr/local/cuda}"
export CUDAToolkit_ROOT="${CUDAToolkit_ROOT:-${CUDA_HOME}}"
export PATH="${HOME}/.cargo/bin:${CUDA_HOME}/bin:${PATH}"

if [[ "$(hostname)" != "spark-426d" ]]; then
  echo "Stage 32 smoke must run on spark-426d" >&2
  exit 2
fi
if [[ "$(uname -m)" != "aarch64" ]]; then
  echo "Stage 32 smoke requires the GB10 aarch64 host" >&2
  exit 2
fi

mkdir -p "${run_dir}" "${root}/build/bpf" /home/astrolab/xengine-runtime/stage4
cd "${root}"

cargo fmt --all -- --check
cargo test -p xengine-protocol
cargo test -p xengine-config
cargo test -p xengine-core
cargo test -p fengine-sim
cargo build --release \
  -p xengine \
  -p xengine-control-cli \
  -p fengine-sim \
  -p xengine-gpu-soak
cargo test --release -p xengine --bin xengine \
  runtime::telemetry_tests::cuda_32_input_reorder_matches_cpu_and_valid_counts \
  -- --exact

clang -O2 -g -target bpf -D__TARGET_ARCH_arm64 \
  -I/usr/include/aarch64-linux-gnu -I/usr/include \
  -c bpf/xengine_redirect.bpf.c \
  -o build/bpf/xengine_redirect.bpf.o

target/release/fengine-sim --config "${sim_160}" --dry-run
target/release/fengine-sim --config "${sim_320}" --dry-run

target/release/xengine-gpu-soak \
  --seconds 3 \
  --required-spectra-per-second 1 \
  --batch-spectra 64 \
  --inputs 8 \
  --channels 256 \
  --packed-board-major
target/release/xengine-gpu-soak \
  --seconds 3 \
  --required-spectra-per-second 1 \
  --batch-spectra 64 \
  --inputs 32 \
  --channels 256 \
  --packed-board-major

smoke_cluster() {
  local label="$1"
  local cluster="$2"
  local log="${run_dir}/${label}.log"
  local status="${run_dir}/${label}-status.txt"
  local metrics="${run_dir}/${label}-metrics.txt"
  local pid=""

  mpirun -n 1 --mca btl_tcp_if_include enp1s0f0np0 \
    target/release/xengine --cluster-config "${cluster}" >"${log}" 2>&1 &
  pid=$!
  cleanup_smoke() {
    if [[ -n "${pid}" ]] && kill -0 "${pid}" 2>/dev/null; then
      kill -INT "${pid}" 2>/dev/null || true
      wait "${pid}" || true
    fi
  }
  trap cleanup_smoke RETURN

  for _ in $(seq 1 60); do
    if target/release/xengine-control-cli \
      --endpoint http://127.0.0.1:50051 status >"${status}" 2>&1; then
      break
    fi
    if ! kill -0 "${pid}" 2>/dev/null; then
      echo "${label} control plane exited before becoming ready" >&2
      return 1
    fi
    sleep 1
  done
  target/release/xengine-control-cli \
    --endpoint http://127.0.0.1:50051 status >"${status}"
  curl --fail --silent http://127.0.0.1:9100/metrics >"${metrics}"
  rg -q '^xengine_state 1$' "${metrics}"
  rg -q '^xengine_frequency_block_start 0$' "${metrics}"
  rg -q '^xengine_frequency_block_count 16$' "${metrics}"
  rg -q '^xengine_channels_per_block 256$' "${metrics}"
  rg -q 'state=Idle' "${status}"
  rg -q 'logical_input_count=0' "${status}"
  rg -q 'owned_blocks=\[0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15\]' "${status}"
  rg -q 'channels_per_block=256' "${status}"
  rg -q 'stream_contract_json= locked_epoch_sample0=None sync_generation=0' "${status}"
  ss -lnt | rg -q ':50052\b'

  kill -INT "${pid}"
  wait "${pid}" || true
  pid=""
  trap - RETURN
  if ss -lnt | rg -q ':(50051|50052|9100)\b'; then
    echo "${label} left a Stage 4 control port listening" >&2
    return 1
  fi
}

target/release/xengine --cluster-config "${cluster_160}" --dry-run
target/release/xengine --cluster-config "${cluster_320}" --dry-run
smoke_cluster stage32-160 "${cluster_160}"
smoke_cluster stage32-320 "${cluster_320}"

echo "Stage 32 remote smoke passed on spark-426d; no UDP observation or XDP attach was started"
