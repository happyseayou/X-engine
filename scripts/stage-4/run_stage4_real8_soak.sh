#!/usr/bin/env bash
set -Eeuo pipefail

repo=/home/astrolab/X-engine
mode=${STAGE32_SPEC_SAMPLE_RATE_HZ:-160000000}
warmup_seconds=${STAGE4_WARMUP_SECONDS:-5}
rate_seconds=${STAGE4_RATE_SECONDS:-10}
post_gate_seconds=${STAGE4_POST_GATE_SECONDS:-50}
log="${repo}/run/stage4-stage32-real8-${mode}.log"

if [[ "$(hostname)" != "spark-426d" ]] || [[ "$(uname -m)" != "aarch64" ]]; then
  echo "Stage 32 real-stream validation must run on spark-426d (aarch64)" >&2
  exit 2
fi

case "${mode}" in
  160000000)
    cluster="${repo}/configs/cluster-stage4-singleton.yaml"
    observation="${repo}/configs/observation-stage4-real8.yaml"
    expected_rate=625000
    ;;
  320000000)
    cluster="${repo}/configs/cluster-stage4-stage32-320-singleton.yaml"
    observation="${repo}/configs/observation-stage4-stage32-320-real8.yaml"
    expected_rate=1250000
    ;;
  *)
    echo "STAGE32_SPEC_SAMPLE_RATE_HZ must be 160000000 or 320000000" >&2
    exit 2
    ;;
esac

lower_rate=$(awk -v expected="${expected_rate}" 'BEGIN { printf "%.0f", expected * 0.90 }')
upper_rate=$(awk -v expected="${expected_rate}" 'BEGIN { printf "%.0f", expected * 1.10 }')
mkdir -p "${repo}/run" "${repo}/build/bpf" /home/astrolab/xengine-runtime/stage4
cd "${repo}"
export CUDA_HOME="${CUDA_HOME:-/usr/local/cuda}"
export CUDAToolkit_ROOT="${CUDAToolkit_ROOT:-${CUDA_HOME}}"
export PATH="${HOME}/.cargo/bin:${CUDA_HOME}/bin:${PATH}"
export XENGINE_BPF_OBJECT="${repo}/build/bpf/xengine_redirect.bpf.o"
export XENGINE_XDP_ATTACH_MODE=skb
export XENGINE_XDP_DROP_TIME=1

clang -O2 -g -target bpf -D__TARGET_ARCH_arm64 \
  -I/usr/include/aarch64-linux-gnu -I/usr/include \
  -c bpf/xengine_redirect.bpf.c \
  -o "${XENGINE_BPF_OBJECT}"
cargo build --release -p xengine -p xengine-control-cli

sudo --preserve-env=PATH,CUDA_HOME,CUDAToolkit_ROOT,XENGINE_BPF_OBJECT,XENGINE_XDP_ATTACH_MODE,XENGINE_XDP_DROP_TIME \
  mpirun --allow-run-as-root -n 1 --mca btl_tcp_if_include enp1s0f0np0 \
  target/release/xengine --cluster-config "${cluster}" >"${log}" 2>&1 &
xengine_pid=$!
cleanup() {
  if kill -0 "${xengine_pid}" 2>/dev/null; then
    target/release/xengine-control-cli --endpoint http://127.0.0.1:50051 \
      stop --observation-id stage4-stage32-real8 >/dev/null 2>&1 || true
    kill -INT "${xengine_pid}" 2>/dev/null || true
    wait "${xengine_pid}" || true
  fi
}
trap cleanup EXIT

for _ in $(seq 1 60); do
  if curl --fail --silent http://127.0.0.1:9100/metrics >/dev/null; then
    break
  fi
  if ! kill -0 "${xengine_pid}" 2>/dev/null; then
    echo "X-engine exited before the Stage 32 control plane became ready" >&2
    exit 1
  fi
  sleep 1
done

target/release/xengine-control-cli --endpoint http://127.0.0.1:50051 \
  start-config --config "${observation}"
sleep "${warmup_seconds}"
before=$(curl --fail --silent http://127.0.0.1:9100/metrics |
  awk '/^xengine_packets_accepted_total / {print $2}')
sleep "${rate_seconds}"
after=$(curl --fail --silent http://127.0.0.1:9100/metrics |
  awk '/^xengine_packets_accepted_total / {print $2}')
rate=$(awk -v before="${before}" -v after="${after}" -v seconds="${rate_seconds}" \
  'BEGIN { print (after-before)/seconds }')
awk -v rate="${rate}" -v lower="${lower_rate}" -v upper="${upper_rate}" \
  'BEGIN { if (rate < lower || rate > upper) exit 1 }'
sleep "${post_gate_seconds}"

metrics=$(curl --fail --silent http://127.0.0.1:9100/metrics)
for name in \
  xengine_packets_invalid_total \
  xengine_sequence_gaps_total \
  xengine_assembler_timeouts_total \
  xengine_packet_mmap_drops \
  xengine_packet_mmap_freeze_queue \
  xengine_gpu_errors_total; do
  value=$(awk -v metric="${name}" '$1 == metric {print $2}' <<<"${metrics}")
  if [[ "${value:-missing}" != "0" ]]; then
    echo "${name} is ${value:-missing}; acceptance requires zero" >&2
    exit 1
  fi
done

target/release/xengine-control-cli --endpoint http://127.0.0.1:50051 \
  stop --observation-id stage4-stage32-real8
kill -INT "${xengine_pid}" 2>/dev/null || true
wait "${xengine_pid}" || true
trap - EXIT

echo "Stage 32 real-8 soak passed at ${mode} samples/s: ${rate} packets/s; HDF5 remained disabled"
