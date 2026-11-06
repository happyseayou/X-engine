#!/usr/bin/env bash
set -Eeuo pipefail

# Run on spark-1 only. Starts monitor, two-rank MPI X-engine, and low-rate
# simulators by default. It deliberately does not change NIC settings.
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
CLUSTER_CONFIG="${ROOT}/configs/cluster-stage2.yaml"
OBSERVATION_ID="stage2-$(date +%Y%m%d-%H%M%S)"
CONFIG_VERSION="stage2-manual-v1"
RATE_SCALE="0.001"
XDP_MODE="zero-copy"
WITH_SIM=1
BUILD=0
CONFIGURE_NIC=0
LOG_DIR="${ROOT}/run/stage2"
MPI_PID=""
MONITOR_PID=""
SIM1_PID=""
SIM2_PID=""
STARTED_OBSERVATION=0

usage() {
  cat <<'EOF'
Usage: scripts/stage-2/start_stage2_oneclick.sh [options]

Run on spark-1. Defaults to X-engine + monitor + low-rate F-engine simulators.

  --observation-id ID  observation identifier (default: timestamp)
  --rate-scale VALUE    simulator rate scale (default: 0.001)
  --xdp-copy            use AF_XDP copy mode for NICs without zero-copy support
  --no-sim              do not start either F-engine simulator
  --build               build release binaries before starting
  --configure-nic       run the guarded NIC tuning script on both nodes
  --no-configure-nic    accepted for symmetry; this is the default
  -h, --help            show this help

The script never enables full-rate traffic. Stop with Ctrl-C; cleanup drains
the active observation before terminating the MPI job.
EOF
}

while (($#)); do
  case "$1" in
    --observation-id) OBSERVATION_ID="$2"; shift 2 ;;
    --rate-scale) RATE_SCALE="$2"; shift 2 ;;
    --xdp-copy) XDP_MODE=copy; shift ;;
    --no-sim) WITH_SIM=0; shift ;;
    --build) BUILD=1; shift ;;
    --configure-nic) CONFIGURE_NIC=1; shift ;;
    --no-configure-nic) CONFIGURE_NIC=0; shift ;;
    -h|--help) usage; exit 0 ;;
    *) echo "unknown option: $1" >&2; usage >&2; exit 2 ;;
  esac
done

cd "${ROOT}"
export PATH="${HOME}/.cargo/bin:${PATH}"
export XENGINE_BPF_OBJECT="${ROOT}/build/bpf/xengine_redirect.bpf.o"
export RUST_LOG="${RUST_LOG:-info}"
if [[ -z "${XENGINE_BIN:-}" && -x /usr/local/lib/xengine-stage2/xengine ]]; then
  XENGINE_BIN=/usr/local/lib/xengine-stage2/xengine
else
  XENGINE_BIN="${XENGINE_BIN:-${ROOT}/target/release/xengine}"
fi
if [[ -z "${FENGINE_SIM_BIN:-}" && -x /usr/local/lib/xengine-stage2/fengine-sim ]]; then
  FENGINE_SIM_BIN=/usr/local/lib/xengine-stage2/fengine-sim
else
  FENGINE_SIM_BIN="${FENGINE_SIM_BIN:-${ROOT}/target/release/fengine-sim}"
fi
export XENGINE_BIN FENGINE_SIM_BIN
ulimit -l unlimited 2>/dev/null || true

command -v mpirun >/dev/null || { echo "mpirun not found" >&2; exit 1; }
command -v ssh >/dev/null || { echo "ssh not found" >&2; exit 1; }
if ((${BUILD})); then
  echo "[stage2] building release binaries"
  cargo build --release -p xengine -p xengine-monitor -p fengine-sim -p xengine-control-cli
  mkdir -p build/bpf
  clang -O2 -g -target bpf -D__TARGET_ARCH_arm64 \
    -I/usr/include/aarch64-linux-gnu -I/usr/include \
    -c bpf/xengine_redirect.bpf.c -o "${XENGINE_BPF_OBJECT}"
fi
test -x "${XENGINE_BIN}" || { echo "XENGINE_BIN=${XENGINE_BIN} missing" >&2; exit 1; }
for binary in xengine-monitor xengine-control-cli; do
  test -x "${ROOT}/target/release/${binary}" || { echo "target/release/${binary} missing; use --build" >&2; exit 1; }
done
if ((WITH_SIM)); then
  test -x "${FENGINE_SIM_BIN}" || {
    echo "FENGINE_SIM_BIN=${FENGINE_SIM_BIN} missing; use --build or --no-sim" >&2; exit 1;
  }
fi
test -f "${XENGINE_BPF_OBJECT}" || { echo "eBPF object missing" >&2; exit 1; }
[[ "${RATE_SCALE}" =~ ^[0-9]+([.][0-9]+)?$ ]] || {
  echo "rate scale must be numeric" >&2; exit 1;
}
awk "BEGIN { exit !(${RATE_SCALE} > 0 && ${RATE_SCALE} < 1) }" || {
  echo "rate scale must be greater than 0 and less than 1" >&2; exit 1;
}
ssh -o BatchMode=yes 192.168.99.121 \
  'test -d /home/xieyangfan/X-engine && hostname' >/dev/null || {
  echo "passwordless SSH to spark-2 failed" >&2; exit 1;
}

mkdir -p "${LOG_DIR}"
RUNTIME_CLUSTER_CONFIG="${CLUSTER_CONFIG}"
if [[ "${XDP_MODE}" == copy ]]; then
  echo "[stage2] preparing copy-mode cluster configuration"
  cp "${ROOT}/configs/spark-1.yaml" "${LOG_DIR}/spark-1-copy.yaml"
  cp "${ROOT}/configs/spark-2.yaml" "${LOG_DIR}/spark-2-copy.yaml"
  sed -i 's/mode: zero-copy/mode: copy/' "${LOG_DIR}/spark-1-copy.yaml" "${LOG_DIR}/spark-2-copy.yaml"
  cp "${CLUSTER_CONFIG}" "${LOG_DIR}/cluster-stage2-copy.yaml"
  sed -i \
    -e "s#${ROOT}/configs/spark-1.yaml#${LOG_DIR}/spark-1-copy.yaml#" \
    -e "s#${ROOT}/configs/spark-2.yaml#${LOG_DIR}/spark-2-copy.yaml#" \
    "${LOG_DIR}/cluster-stage2-copy.yaml"
  RUNTIME_CLUSTER_CONFIG="${LOG_DIR}/cluster-stage2-copy.yaml"
fi
echo "[stage2] xengine binary: ${XENGINE_BIN}"
echo "[stage2] fengine binary: ${FENGINE_SIM_BIN}"
echo "[stage2] AF_XDP mode: ${XDP_MODE}"
if ((${CONFIGURE_NIC})); then
  [[ "${I_UNDERSTAND_XDP_MANAGEMENT_LINK_RISK:-}" == yes ]] || {
    echo "--configure-nic requires I_UNDERSTAND_XDP_MANAGEMENT_LINK_RISK=yes" >&2; exit 1;
  }
  I_UNDERSTAND_XDP_MANAGEMENT_LINK_RISK=yes \
    scripts/stage-2/configure_node_stage2.sh enp1s0f0np0
  ssh 192.168.99.121 \
    'cd /home/xieyangfan/X-engine && I_UNDERSTAND_XDP_MANAGEMENT_LINK_RISK=yes scripts/stage-2/configure_node_stage2.sh enp1s0f0np0'
fi

cleanup() {
  local status=$?
  trap - EXIT INT TERM
  echo "[stage2] cleanup started"
  if ((${STARTED_OBSERVATION})); then
    "${ROOT}/target/release/xengine-control-cli" \
      --endpoint http://192.168.99.120:50051 stop \
      --observation-id "${OBSERVATION_ID}" --drain \
      >>"${LOG_DIR}/control.log" 2>&1 || true
  fi
  [[ -z "${SIM1_PID}" ]] || kill "${SIM1_PID}" 2>/dev/null || true
  [[ -z "${SIM2_PID}" ]] || \
    ssh 192.168.99.121 "kill ${SIM2_PID} 2>/dev/null || true" || true
  [[ -z "${MPI_PID}" ]] || kill "${MPI_PID}" 2>/dev/null || true
  [[ -z "${MONITOR_PID}" ]] || kill "${MONITOR_PID}" 2>/dev/null || true
  wait 2>/dev/null || true
  echo "[stage2] cleanup complete"
  exit "${status}"
}
trap cleanup EXIT INT TERM

echo "[stage2] starting monitor"
nohup "${ROOT}/target/release/xengine-monitor" \
  --config "${RUNTIME_CLUSTER_CONFIG}" >"${LOG_DIR}/monitor.log" 2>&1 &
MONITOR_PID=$!

echo "[stage2] starting two-rank MPI X-engine"
nohup scripts/stage-2/run_xengine_mpi_stage2.sh "${RUNTIME_CLUSTER_CONFIG}" \
  >"${LOG_DIR}/mpi.log" 2>&1 &
MPI_PID=$!

echo "[stage2] waiting for rank 0 gRPC"
ready=0
for _ in $(seq 1 60); do
  if "${ROOT}/target/release/xengine-control-cli" \
      --endpoint http://192.168.99.120:50051 status \
      >"${LOG_DIR}/status.log" 2>&1; then
    ready=1
    break
  fi
  sleep 1
done
((ready)) || { echo "rank 0 gRPC not ready; inspect ${LOG_DIR}/mpi.log" >&2; exit 1; }

echo "[stage2] starting observation ${OBSERVATION_ID}"
"${ROOT}/target/release/xengine-control-cli" \
  --endpoint http://192.168.99.120:50051 start \
  --observation-id "${OBSERVATION_ID}" \
  --config-version "${CONFIG_VERSION}" \
  --epoch-sample0 0 --sample0-stride-raw 8192 \
  --integration-frames 30000 --frequency-average 1 \
  >>"${LOG_DIR}/control.log" 2>&1
STARTED_OBSERVATION=1

if ((${WITH_SIM})); then
  echo "[stage2] starting low-rate simulator on spark-1"
  LOW1="/tmp/xengine-sim-spark-1-to-spark-2-low.yaml"
  sed -e "s/rate_scale: 1.0/rate_scale: ${RATE_SCALE}/" \
      -e 's/full_rate: true/full_rate: false/' \
      -e "s/mode: zero-copy/mode: ${XDP_MODE}/" \
      configs/sim-spark-1-to-spark-2.yaml >"${LOW1}"
  nohup "${FENGINE_SIM_BIN}" --config "${LOW1}" \
    >"${LOG_DIR}/fengine-spark-1.log" 2>&1 &
  SIM1_PID=$!

  echo "[stage2] starting low-rate simulator on spark-2"
  SIM2_PID=$(ssh 192.168.99.121 "
    set -e
    cd /home/xieyangfan/X-engine
    mkdir -p run/stage2
    sed -e 's/rate_scale: 1.0/rate_scale: ${RATE_SCALE}/' -e 's/full_rate: true/full_rate: false/' -e 's/mode: zero-copy/mode: ${XDP_MODE}/' \
      configs/sim-spark-2-to-spark-1.yaml >/tmp/xengine-sim-spark-2-to-spark-1-low.yaml
    nohup ${FENGINE_SIM_BIN} \
      --config /tmp/xengine-sim-spark-2-to-spark-1-low.yaml \
      >/home/xieyangfan/X-engine/run/stage2/fengine-spark-2.log 2>&1 &
    echo $!
  ")
fi

echo "[stage2] running"
echo "[stage2] web: http://192.168.99.120:8080/"
echo "[stage2] logs: ${LOG_DIR}"
echo "[stage2] press Ctrl-C to drain and stop everything"
wait "${MPI_PID}"
