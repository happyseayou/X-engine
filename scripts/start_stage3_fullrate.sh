#!/usr/bin/env bash
set -Eeuo pipefail

[[ "${I_UNDERSTAND_FULL_RATE_MANAGEMENT_LINK_RISK:-}" == yes ]] || {
  echo "set I_UNDERSTAND_FULL_RATE_MANAGEMENT_LINK_RISK=yes" >&2
  exit 2
}
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "${ROOT}"
DURATION=600
RATE_SCALE=1.0
CONFIGURE=1
OBSERVATION_ID="stage3-$(date +%Y%m%d-%H%M%S)"
while (($#)); do
  case "$1" in
    --duration) DURATION="$2"; shift 2 ;;
    --rate-scale) RATE_SCALE="$2"; shift 2 ;;
    --observation-id) OBSERVATION_ID="$2"; shift 2 ;;
    --no-configure) CONFIGURE=0; shift ;;
    *) echo "unknown option: $1" >&2; exit 2 ;;
  esac
done
[[ "${DURATION}" =~ ^[0-9]+$ ]] && ((DURATION > 0))
awk "BEGIN{exit !(${RATE_SCALE}>0 && ${RATE_SCALE}<=1)}"

LOG_DIR="${ROOT}/run/stage3/${OBSERVATION_ID}"
mkdir -p "${LOG_DIR}"
RUNTIME_CLUSTER_CONFIG="${ROOT}/configs/cluster-stage3.yaml"
if [[ "${RATE_SCALE}" != 1 && "${RATE_SCALE}" != 1.0 ]]; then
  deadline_ms="$((DURATION * 1000 + 10000))"
  sed "s/integration_deadline_ms: 100/integration_deadline_ms: ${deadline_ms}/" \
    configs/spark-1-stage3.yaml >"${LOG_DIR}/spark-1-stage3.yaml"
  sed "s/integration_deadline_ms: 100/integration_deadline_ms: ${deadline_ms}/" \
    configs/spark-2-stage3.yaml >"${LOG_DIR}/spark-2-stage3.yaml"
  sed -e "s#${ROOT}/configs/spark-1-stage3.yaml#${LOG_DIR}/spark-1-stage3.yaml#" \
      -e "s#${ROOT}/configs/spark-2-stage3.yaml#${LOG_DIR}/spark-2-stage3.yaml#" \
      configs/cluster-stage3.yaml >"${LOG_DIR}/cluster-stage3.yaml"
  RUNTIME_CLUSTER_CONFIG="${LOG_DIR}/cluster-stage3.yaml"
fi
LOCAL_STATE="${LOG_DIR}/spark-1-network.state"
REMOTE_STATE="/tmp/${OBSERVATION_ID}-spark-2-network.state"
MPI_PID=""; MONITOR_PID=""; SIM1_PID=""; SIM2_PID=""; STARTED=0

cleanup() {
  rc=$?
  trap - EXIT INT TERM
  if ((STARTED)); then
    target/release/xengine-control-cli --endpoint http://192.168.99.120:50051 stop \
      --observation-id "${OBSERVATION_ID}" --drain >>"${LOG_DIR}/control.log" 2>&1 || true
  fi
  [[ -z "${SIM1_PID}" ]] || kill "${SIM1_PID}" 2>/dev/null || true
  [[ -z "${SIM2_PID}" ]] || timeout 8 ssh -n -o ConnectTimeout=3 192.168.99.121 \
    "kill ${SIM2_PID} 2>/dev/null || true" || true
  [[ -z "${MPI_PID}" ]] || kill "${MPI_PID}" 2>/dev/null || true
  [[ -z "${MONITOR_PID}" ]] || kill "${MONITOR_PID}" 2>/dev/null || true
  wait 2>/dev/null || true
  if ((CONFIGURE)); then
    [[ ! -f "${LOCAL_STATE}" ]] || scripts/restore_node_stage3.sh "${LOCAL_STATE}" || true
    timeout 8 ssh -n -o ConnectTimeout=3 192.168.99.121 \
      "test ! -f '${REMOTE_STATE}' || { cd '${ROOT}' && scripts/restore_node_stage3.sh '${REMOTE_STATE}'; }" || true
  fi
  exit "${rc}"
}
trap cleanup EXIT INT TERM

EXPECTED_COMMIT="$(git rev-parse HEAD)"
for host in 192.168.99.120 192.168.99.121; do
  ssh -o BatchMode=yes "${host}" \
    "test -x /usr/local/lib/xengine-stage3/xengine; test -x /usr/local/lib/xengine-stage3/fengine-sim; test \"\$(cat /usr/local/lib/xengine-stage3/commit)\" = ${EXPECTED_COMMIT}; test \"\$(cat /sys/class/net/enp1s0f0np0/speed)\" = 100000; test \"\$(cat /sys/class/net/enp1s0f0np0/mtu)\" -ge 9000; test \"\$(df --output=avail -B1 /home/xieyangfan/xengine-data | tail -1)\" -ge 53687091200"
done
chronyc tracking | grep -q 'Leap status.*Normal'
ssh 192.168.99.121 "chronyc tracking | grep -q 'Leap status.*Normal'"

if ((CONFIGURE)); then
  scripts/configure_node_stage3.sh enp1s0f0np0 "${LOCAL_STATE}"
  ssh 192.168.99.121 \
    "cd '${ROOT}' && I_UNDERSTAND_FULL_RATE_MANAGEMENT_LINK_RISK=yes scripts/configure_node_stage3.sh enp1s0f0np0 '${REMOTE_STATE}' && test -f '${REMOTE_STATE}'"
fi

nohup target/release/xengine-monitor --config "${RUNTIME_CLUSTER_CONFIG}" \
  >"${LOG_DIR}/monitor.log" 2>&1 & MONITOR_PID=$!
nohup scripts/run_xengine_mpi_stage3.sh "${RUNTIME_CLUSTER_CONFIG}" \
  >"${LOG_DIR}/mpi.log" 2>&1 & MPI_PID=$!
for _ in $(seq 1 90); do
  target/release/xengine-control-cli --endpoint http://192.168.99.120:50051 status \
    >"${LOG_DIR}/status.log" 2>&1 && break
  sleep 1
done
target/release/xengine-control-cli --endpoint http://192.168.99.120:50051 start \
  --observation-id "${OBSERVATION_ID}" --config-version stage3-t510-v2 \
  --epoch-sample0 0 --sample0-stride-raw 8192 --integration-frames 30000 \
  --frequency-average 1 >>"${LOG_DIR}/control.log" 2>&1
STARTED=1

START_NS="$(( $(date +%s%N) + 5000000000 ))"
SPECTRA_LIMIT="$(awk "BEGIN{printf \"%d\", ${DURATION} * 30000 * ${RATE_SCALE}}")"
FULL_RATE=true
[[ "${RATE_SCALE}" == 1 || "${RATE_SCALE}" == 1.0 ]] || FULL_RATE=false
SIM1="${LOG_DIR}/sim-spark-1.yaml"
sed -e "s/rate_scale: 1.0/rate_scale: ${RATE_SCALE}/" \
    -e "s/full_rate: true/full_rate: ${FULL_RATE}/" \
    -e "s/start_unix_ns: null/start_unix_ns: ${START_NS}/" \
    -e "s/spectra_limit: null/spectra_limit: ${SPECTRA_LIMIT}/" \
    configs/sim-spark-1-to-spark-2-stage3.yaml >"${SIM1}"
nohup /usr/local/lib/xengine-stage3/fengine-sim --config "${SIM1}" \
  >"${LOG_DIR}/sim-spark-1.log" 2>&1 & SIM1_PID=$!
SIM2_PID="$(ssh 192.168.99.121 "
  cd ${ROOT}; mkdir -p ${LOG_DIR}
  sed -e 's/rate_scale: 1.0/rate_scale: ${RATE_SCALE}/' \\
      -e 's/full_rate: true/full_rate: ${FULL_RATE}/' \\
      -e 's/start_unix_ns: null/start_unix_ns: ${START_NS}/' \\
      -e 's/spectra_limit: null/spectra_limit: ${SPECTRA_LIMIT}/' \\
      configs/sim-spark-2-to-spark-1-stage3.yaml >${LOG_DIR}/sim-spark-2.yaml
  nohup /usr/local/lib/xengine-stage3/fengine-sim --config ${LOG_DIR}/sim-spark-2.yaml \\
    >${LOG_DIR}/sim-spark-2.log 2>&1 & echo \$!")"

wait "${SIM1_PID}"
SIM1_PID=""
for _ in $(seq 1 1200); do
  ssh 192.168.99.121 "kill -0 ${SIM2_PID} 2>/dev/null" || break
  sleep 1
done
ssh 192.168.99.121 "kill -0 ${SIM2_PID} 2>/dev/null" && {
  echo "remote simulator did not finish its exact spectrum budget" >&2; exit 1;
}
SIM2_PID=""

EXPECTED_PACKETS="$((SPECTRA_LIMIT * 32))"
for _ in $(seq 1 120); do
  m1="$(curl -fsS http://192.168.99.120:9100/metrics)"
  m2="$(curl -fsS http://192.168.99.121:9100/metrics)"
  a1="$(awk '$1=="xengine_packets_accepted_total"{printf "%.0f",$2}' <<<"${m1}")"
  a2="$(awk '$1=="xengine_packets_accepted_total"{printf "%.0f",$2}' <<<"${m2}")"
  q1="$(awk '$1=="xengine_assembly_queue_depth"{printf "%.0f",$2}' <<<"${m1}")"
  q2="$(awk '$1=="xengine_assembly_queue_depth"{printf "%.0f",$2}' <<<"${m2}")"
  [[ "${a1}" == "${EXPECTED_PACKETS}" && "${a2}" == "${EXPECTED_PACKETS}" && \
     "${q1}" == 0 && "${q2}" == 0 ]] && break
  sleep 1
done
target/release/xengine-control-cli --endpoint http://192.168.99.120:50051 stop \
  --observation-id "${OBSERVATION_ID}" --drain >>"${LOG_DIR}/control.log" 2>&1
STARTED=0
curl -fsS http://192.168.99.120:9100/metrics >"${LOG_DIR}/spark-1.metrics"
curl -fsS http://192.168.99.121:9100/metrics >"${LOG_DIR}/spark-2.metrics"
target/release/xengine-control-cli --endpoint http://192.168.99.120:50051 status \
  >"${LOG_DIR}/final-status.log"
FULL_ACCEPTANCE=false
[[ "${RATE_SCALE}" == 1 || "${RATE_SCALE}" == 1.0 ]] && ((DURATION == 600)) && FULL_ACCEPTANCE=true
scripts/validate_stage3_run.sh "${LOG_DIR}" "${SPECTRA_LIMIT}" "${FULL_ACCEPTANCE}"
echo "Stage3 run complete: ${LOG_DIR}"
