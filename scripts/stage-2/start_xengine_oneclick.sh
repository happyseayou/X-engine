#!/usr/bin/env bash
set -Eeuo pipefail

# Run on spark-1. Starts monitor + two-rank MPI X-engine + observation only.
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
BASE_CLUSTER="${ROOT}/configs/cluster-stage2.yaml"
OBSERVATION_ID="stage2-$(date +%Y%m%d-%H%M%S)"
INTEGRATION_FRAMES=30000
XDP_MODE=copy
XDP_ATTACH_MODE="${XENGINE_XDP_ATTACH_MODE:-}"
BUILD=0
CONFIGURE_NIC=0
WITH_MONITOR=1
LOG_DIR="${ROOT}/run/stage2-xengine"
MPI_PID=""
MONITOR_PID=""
STARTED=0

usage() {
  cat <<'EOF'
Usage: scripts/stage-2/start_xengine_oneclick.sh [options]
  --observation-id ID  observation identifier
  --integration-frames N
                        integration length; must divide 1,800,000 (default 30,000)
  --xdp-zero-copy      use production zero-copy configuration
  --build               build release xengine/monitor/control binaries
  --configure-nic       tune enp1s0f0np0 on both nodes (guarded)
  --no-monitor          do not start the Web monitor
  -h, --help            show help

Default is AF_XDP copy mode because the current mlx5 setup rejected zero-copy
bind. This script never starts an F-engine simulator.
EOF
}

while (($#)); do
  case "$1" in
    --observation-id) OBSERVATION_ID="$2"; shift 2 ;;
    --integration-frames) INTEGRATION_FRAMES="$2"; shift 2 ;;
    --xdp-zero-copy) XDP_MODE=zero-copy; shift ;;
    --build) BUILD=1; shift ;;
    --configure-nic) CONFIGURE_NIC=1; shift ;;
    --no-monitor) WITH_MONITOR=0; shift ;;
    -h|--help) usage; exit 0 ;;
    *) echo "unknown option: $1" >&2; usage >&2; exit 2 ;;
  esac
done

[[ "${INTEGRATION_FRAMES}" =~ ^[1-9][0-9]*$ ]] || {
  echo "integration frames must be a positive integer" >&2; exit 2;
}
(( 1800000 % INTEGRATION_FRAMES == 0 )) || {
  echo "integration frames must divide 1,800,000" >&2; exit 2;
}

cd "${ROOT}"
export PATH="${HOME}/.cargo/bin:${PATH}"
export XENGINE_BPF_OBJECT="${ROOT}/build/bpf/xengine_redirect.bpf.o"
export RUST_LOG="${RUST_LOG:-info}"
ulimit -l unlimited 2>/dev/null || true
if [[ -x /usr/local/lib/xengine-stage2/xengine && -z "${XENGINE_BIN:-}" ]]; then
  XENGINE_BIN=/usr/local/lib/xengine-stage2/xengine
else
  XENGINE_BIN="${XENGINE_BIN:-${ROOT}/target/release/xengine}"
fi
export XENGINE_BIN
if [[ -z "${XDP_ATTACH_MODE}" ]]; then
  # mlx5 driver-mode multi-buffer XDP exposes an empty packet head in this
  # installation.  Generic XDP + AF_XDP copy mode is the functional Stage 2
  # fallback; production zero-copy remains on native driver XDP.
  if [[ "${XDP_MODE}" == copy ]]; then XDP_ATTACH_MODE=skb; else XDP_ATTACH_MODE=driver; fi
fi
export XENGINE_XDP_ATTACH_MODE="${XDP_ATTACH_MODE}"
if ((BUILD)); then
  cargo build --release -p xengine -p xengine-monitor -p xengine-control-cli
  mkdir -p build/bpf
  clang -O2 -g -target bpf -D__TARGET_ARCH_arm64 -I/usr/include/aarch64-linux-gnu -I/usr/include \
    -c bpf/xengine_redirect.bpf.c -o "${XENGINE_BPF_OBJECT}"
  BUILD=0
fi
test -x "${XENGINE_BIN}" || { echo "XENGINE_BIN missing: ${XENGINE_BIN}" >&2; exit 1; }
for b in xengine-monitor xengine-control-cli; do
  test -x "${ROOT}/target/release/${b}" || { echo "release ${b} missing; use --build" >&2; exit 1; }
done
test -f "${XENGINE_BPF_OBJECT}" || { echo "BPF object missing" >&2; exit 1; }
ssh -o BatchMode=yes 192.168.99.121 'test -d /home/xieyangfan/X-engine' || { echo "SSH to spark-2 failed" >&2; exit 1; }

if ((${BUILD})); then
  cargo build --release -p xengine -p xengine-monitor -p xengine-control-cli
  mkdir -p build/bpf
  clang -O2 -g -target bpf -D__TARGET_ARCH_arm64 -I/usr/include/aarch64-linux-gnu -I/usr/include \
    -c bpf/xengine_redirect.bpf.c -o "${XENGINE_BPF_OBJECT}"
fi

mkdir -p "${LOG_DIR}"
RUNTIME_CLUSTER="${BASE_CLUSTER}"
if [[ "${XDP_MODE}" == copy ]]; then
  cp configs/spark-1.yaml "${LOG_DIR}/spark-1-copy.yaml"
  cp configs/spark-2.yaml "${LOG_DIR}/spark-2-copy.yaml"
  sed -i 's/mode: zero-copy/mode: copy/' "${LOG_DIR}/spark-1-copy.yaml" "${LOG_DIR}/spark-2-copy.yaml"
  cp "${BASE_CLUSTER}" "${LOG_DIR}/cluster-stage2-copy.yaml"
  sed -i -e "s#${ROOT}/configs/spark-1.yaml#${LOG_DIR}/spark-1-copy.yaml#" \
    -e "s#${ROOT}/configs/spark-2.yaml#${LOG_DIR}/spark-2-copy.yaml#" \
    "${LOG_DIR}/cluster-stage2-copy.yaml"
  RUNTIME_CLUSTER="${LOG_DIR}/cluster-stage2-copy.yaml"
fi

cleanup() {
  local rc=$?
  trap - EXIT INT TERM
  if ((${STARTED})); then
    "${ROOT}/target/release/xengine-control-cli" --endpoint http://192.168.99.120:50051 \
      stop --observation-id "${OBSERVATION_ID}" --drain >>"${LOG_DIR}/control.log" 2>&1 || true
  fi
  [[ -z "${MPI_PID}" ]] || kill "${MPI_PID}" 2>/dev/null || true
  [[ -z "${MONITOR_PID}" ]] || kill "${MONITOR_PID}" 2>/dev/null || true
  wait 2>/dev/null || true
  echo "xengine cleanup complete; logs: ${LOG_DIR}"
  exit "${rc}"
}
trap cleanup EXIT INT TERM

if ((${CONFIGURE_NIC})); then
  [[ "${I_UNDERSTAND_XDP_MANAGEMENT_LINK_RISK:-}" == yes ]] || { echo "set I_UNDERSTAND_XDP_MANAGEMENT_LINK_RISK=yes" >&2; exit 1; }
  I_UNDERSTAND_XDP_MANAGEMENT_LINK_RISK=yes scripts/stage-2/configure_node_stage2.sh enp1s0f0np0
  ssh 192.168.99.121 'cd /home/xieyangfan/X-engine && I_UNDERSTAND_XDP_MANAGEMENT_LINK_RISK=yes scripts/stage-2/configure_node_stage2.sh enp1s0f0np0'
fi

if ((${WITH_MONITOR})); then
  if ss -ltn 'sport = :8080' | grep -q ':8080'; then
    echo "monitor already listens on :8080; reusing it"
  else
    nohup "${ROOT}/target/release/xengine-monitor" --config "${RUNTIME_CLUSTER}" \
      >"${LOG_DIR}/monitor.log" 2>&1 &
    MONITOR_PID=$!
  fi
fi
nohup scripts/stage-2/run_xengine_mpi_stage2.sh "${RUNTIME_CLUSTER}" \
  >"${LOG_DIR}/mpi.log" 2>&1 &
MPI_PID=$!

ready=0
for _ in $(seq 1 60); do
  if "${ROOT}/target/release/xengine-control-cli" --endpoint http://192.168.99.120:50051 status \
      >"${LOG_DIR}/status.log" 2>&1; then ready=1; break; fi
  sleep 1
done
((ready)) || { echo "rank 0 gRPC not ready; see ${LOG_DIR}/mpi.log" >&2; exit 1; }

"${ROOT}/target/release/xengine-control-cli" --endpoint http://192.168.99.120:50051 start \
  --observation-id "${OBSERVATION_ID}" --config-version stage2-manual-v1 \
  --epoch-sample0 0 --sample0-stride-raw 8192 --integration-frames "${INTEGRATION_FRAMES}" --frequency-average 1 \
  >"${LOG_DIR}/control.log" 2>&1
STARTED=1
echo "X-engine running; mode=${XDP_MODE}; attach=${XDP_ATTACH_MODE}; integration=${INTEGRATION_FRAMES}; observation=${OBSERVATION_ID}"
echo "Web: http://192.168.99.120:8080/; logs: ${LOG_DIR}"
wait "${MPI_PID}"
