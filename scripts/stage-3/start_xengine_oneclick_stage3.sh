#!/usr/bin/env bash
set -Eeuo pipefail

# Terminal 1: Stage3 monitor + two-rank X-engine + observation. It never starts
# an F-engine simulator. Ctrl-C drains the observation and restores both nodes.
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "${ROOT}"
OBSERVATION_ID="stage3-manual-$(date +%Y%m%d-%H%M%S)"
INTEGRATION_FRAMES=30000
CONFIGURE=1
WITH_MONITOR=1
FULL_RATE=0
WITH_HDF5=0
MPI_PID=""; MONITOR_PID=""; STARTED=0

usage() {
  cat <<'EOF'
Usage: scripts/stage-3/start_xengine_oneclick_stage3.sh [options]
  --observation-id ID       observation identifier
  --integration-frames N    must divide 1,800,000; default 30,000
  --full-rate               use the 100ms production writer deadline
  --with-hdf5               enable collective HDF5 output (default: disabled)
  --no-configure            assume both nodes are already Stage3-tuned
  --no-monitor              do not launch the Web monitor
  -h, --help

Without --full-rate the writer deadline is relaxed to one hour, which is useful
for manual low-rate preview. This script does not generate network traffic.
EOF
}
while (($#)); do
  case "$1" in
    --observation-id) OBSERVATION_ID="$2"; shift 2 ;;
    --integration-frames) INTEGRATION_FRAMES="$2"; shift 2 ;;
    --full-rate) FULL_RATE=1; shift ;;
    --with-hdf5) WITH_HDF5=1; shift ;;
    --no-configure) CONFIGURE=0; shift ;;
    --no-monitor) WITH_MONITOR=0; shift ;;
    -h|--help) usage; exit 0 ;;
    *) echo "unknown option: $1" >&2; usage >&2; exit 2 ;;
  esac
done
[[ "${INTEGRATION_FRAMES}" =~ ^[1-9][0-9]*$ ]] && \
  ((1800000 % INTEGRATION_FRAMES == 0)) || {
    echo "integration frames must be positive and divide 1,800,000" >&2; exit 2;
  }
if ((CONFIGURE)); then
  [[ "${I_UNDERSTAND_FULL_RATE_MANAGEMENT_LINK_RISK:-}" == yes ]] || {
    echo "set I_UNDERSTAND_FULL_RATE_MANAGEMENT_LINK_RISK=yes, or use --no-configure" >&2
    exit 2
  }
fi

LOG_DIR="${ROOT}/run/stage3-xengine/${OBSERVATION_ID}"
mkdir -p "${LOG_DIR}"
LOCAL_STATE="${LOG_DIR}/spark-1-network.state"
REMOTE_STATE="/tmp/${OBSERVATION_ID}-spark-2-network.state"
SESSION_FILE="${ROOT}/run/stage3/current-xengine.env"
SIM_SESSION_FILE="${ROOT}/run/stage3/current-sim.env"
mkdir -p "$(dirname "${SESSION_FILE}")"
if [[ -f "${SESSION_FILE}" ]] && \
    target/release/xengine-control-cli --endpoint http://192.168.99.120:50051 status 2>/dev/null | grep -q 'state=Running'; then
  echo "another Stage3 X-engine session is already Running" >&2
  exit 1
fi
rm -f "${SESSION_FILE}"

DEADLINE_MS=3600000
((FULL_RATE)) && DEADLINE_MS=100
OUTPUT_ENABLED=false
((WITH_HDF5)) && OUTPUT_ENABLED=true
sed -e "s/integration_deadline_ms: 100/integration_deadline_ms: ${DEADLINE_MS}/" \
    -e "s/enabled: false/enabled: ${OUTPUT_ENABLED}/" \
  configs/spark-1-stage3.yaml >"${LOG_DIR}/spark-1-stage3.yaml"
sed -e "s/integration_deadline_ms: 100/integration_deadline_ms: ${DEADLINE_MS}/" \
    -e "s/enabled: false/enabled: ${OUTPUT_ENABLED}/" \
  configs/spark-2-stage3.yaml >"${LOG_DIR}/spark-2-stage3.yaml"
sed -e "s#${ROOT}/configs/spark-1-stage3.yaml#${LOG_DIR}/spark-1-stage3.yaml#" \
    -e "s#${ROOT}/configs/spark-2-stage3.yaml#${LOG_DIR}/spark-2-stage3.yaml#" \
    configs/cluster-stage3.yaml >"${LOG_DIR}/cluster-stage3.yaml"
RUNTIME_CLUSTER="${LOG_DIR}/cluster-stage3.yaml"

cleanup() {
  rc=$?
  trap - EXIT INT TERM
  # Never restore the NIC while a simulator is still transmitting.
  if [[ -f "${SIM_SESSION_FILE}" ]]; then
    # shellcheck disable=SC1090
    source "${SIM_SESSION_FILE}"
    [[ -z "${SIM1_PID:-}" ]] || kill "${SIM1_PID}" 2>/dev/null || true
    [[ -z "${SIM2_PID:-}" ]] || timeout 8 ssh -n -o ConnectTimeout=3 192.168.99.121 \
      "kill ${SIM2_PID} 2>/dev/null || true" || true
    rm -f "${SIM_SESSION_FILE}"
  fi
  if ((STARTED)); then
    target/release/xengine-control-cli --endpoint http://192.168.99.120:50051 stop \
      --observation-id "${OBSERVATION_ID}" --drain >>"${LOG_DIR}/control.log" 2>&1 || true
  fi
  [[ -z "${MPI_PID}" ]] || kill "${MPI_PID}" 2>/dev/null || true
  [[ -z "${MONITOR_PID}" ]] || kill "${MONITOR_PID}" 2>/dev/null || true
  wait 2>/dev/null || true
  rm -f "${SESSION_FILE}"
  if ((CONFIGURE)); then
    [[ ! -f "${LOCAL_STATE}" ]] || scripts/stage-3/restore_node_stage3.sh "${LOCAL_STATE}" || true
    timeout 8 ssh -n -o ConnectTimeout=3 192.168.99.121 \
      "test ! -f '${REMOTE_STATE}' || { cd '${ROOT}' && scripts/stage-3/restore_node_stage3.sh '${REMOTE_STATE}'; }" || true
  fi
  echo "X-engine stopped; logs: ${LOG_DIR}"
  exit "${rc}"
}
trap cleanup EXIT INT TERM

EXPECTED_COMMIT="$(git rev-parse HEAD)"
for host in 192.168.99.120 192.168.99.121; do
  ssh -o BatchMode=yes "${host}" \
    "test -x /usr/local/lib/xengine-stage3/xengine; test \"\$(cat /usr/local/lib/xengine-stage3/commit)\" = ${EXPECTED_COMMIT}; test \"\$(cat /sys/class/net/enp1s0f0np0/speed)\" = 100000; test \"\$(cat /sys/class/net/enp1s0f0np0/mtu)\" -ge 9000"
done
test -x target/release/xengine-monitor
test -x target/release/xengine-control-cli

if ((CONFIGURE)); then
  scripts/stage-3/configure_node_stage3.sh enp1s0f0np0 "${LOCAL_STATE}"
  ssh 192.168.99.121 \
    "cd '${ROOT}' && I_UNDERSTAND_FULL_RATE_MANAGEMENT_LINK_RISK=yes scripts/stage-3/configure_node_stage3.sh enp1s0f0np0 '${REMOTE_STATE}' && test -f '${REMOTE_STATE}'"
fi

if ((WITH_MONITOR)); then
  if ss -ltn 'sport = :8080' | grep -q ':8080'; then
    echo "monitor already listens on :8080; reusing it"
  else
    nohup target/release/xengine-monitor --config "${RUNTIME_CLUSTER}" \
      >"${LOG_DIR}/monitor.log" 2>&1 & MONITOR_PID=$!
  fi
fi
nohup scripts/stage-3/run_xengine_mpi_stage3.sh "${RUNTIME_CLUSTER}" \
  >"${LOG_DIR}/mpi.log" 2>&1 & MPI_PID=$!

ready=0
for _ in $(seq 1 90); do
  if target/release/xengine-control-cli --endpoint http://192.168.99.120:50051 status \
      >"${LOG_DIR}/status.log" 2>&1; then ready=1; break; fi
  kill -0 "${MPI_PID}" 2>/dev/null || break
  sleep 1
done
((ready)) || { echo "X-engine gRPC not ready; inspect ${LOG_DIR}/mpi.log" >&2; exit 1; }

target/release/xengine-control-cli --endpoint http://192.168.99.120:50051 start \
  --observation-id "${OBSERVATION_ID}" --config-version stage3-t510-v2 \
  --epoch-sample0 0 --sample0-stride-raw 8192 \
  --integration-frames "${INTEGRATION_FRAMES}" --frequency-average 1 \
  >"${LOG_DIR}/control.log" 2>&1
STARTED=1
{
  printf 'OBSERVATION_ID=%q\n' "${OBSERVATION_ID}"
  printf 'XENGINE_LOG_DIR=%q\n' "${LOG_DIR}"
  printf 'FULL_RATE=%q\n' "${FULL_RATE}"
  printf 'WITH_HDF5=%q\n' "${WITH_HDF5}"
} >"${SESSION_FILE}"

echo "X-engine running: observation=${OBSERVATION_ID}, full_rate=${FULL_RATE}, hdf5=${WITH_HDF5}"
echo "Web: http://192.168.99.120:8080/"
echo "Now start terminal 2 with: scripts/stage-3/start_fengine_sim_oneclick_stage3.sh"
echo "Press Ctrl-C here only after stopping the simulator."
wait "${MPI_PID}"
