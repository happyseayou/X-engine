#!/usr/bin/env bash
set -Eeuo pipefail

# Terminal 2: two cross-node Stage3 F-engine simulators only. X-engine and NIC
# lifecycle remain owned by start_xengine_oneclick_stage3.sh.
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "${ROOT}"
RATE_SCALE=0.01
DURATION=0
SIM_FULL_RATE=0
SIM1_PID=""; SIM2_PID=""
REMOTE_DONE=""

usage() {
  cat <<'EOF'
Usage: scripts/stage-3/start_fengine_sim_oneclick_stage3.sh [options]
  --rate-scale VALUE   0 < value <= 1; default 0.01
  --full-rate          shorthand for --rate-scale 1.0
  --duration SECONDS   exact wall-time spectrum budget; default runs until Ctrl-C
  -h, --help

Run this in terminal 2 after start_xengine_oneclick_stage3.sh is Running.
For full rate, start the X-engine script with --full-rate as well.
EOF
}
while (($#)); do
  case "$1" in
    --rate-scale) RATE_SCALE="$2"; shift 2 ;;
    --full-rate) RATE_SCALE=1.0; SIM_FULL_RATE=1; shift ;;
    --duration) DURATION="$2"; shift 2 ;;
    -h|--help) usage; exit 0 ;;
    *) echo "unknown option: $1" >&2; usage >&2; exit 2 ;;
  esac
done
awk "BEGIN{exit !(${RATE_SCALE}>0 && ${RATE_SCALE}<=1)}"
[[ "${DURATION}" =~ ^[0-9]+$ ]] || { echo "duration must be a non-negative integer" >&2; exit 2; }
[[ "${RATE_SCALE}" == 1 || "${RATE_SCALE}" == 1.0 ]] && SIM_FULL_RATE=1
if ((SIM_FULL_RATE)); then
  [[ "${I_UNDERSTAND_FULL_RATE_MANAGEMENT_LINK_RISK:-}" == yes ]] || {
    echo "full rate requires I_UNDERSTAND_FULL_RATE_MANAGEMENT_LINK_RISK=yes" >&2
    exit 2
  }
fi

XENGINE_SESSION="${ROOT}/run/stage3/current-xengine.env"
SIM_SESSION="${ROOT}/run/stage3/current-sim.env"
test ! -e "${SIM_SESSION}" || {
  echo "another simulator session file exists: ${SIM_SESSION}" >&2; exit 1;
}
test -f "${XENGINE_SESSION}" || {
  echo "Stage3 X-engine session not found; start terminal 1 first" >&2; exit 1;
}
# shellcheck disable=SC1090
source "${XENGINE_SESSION}"
STATUS="$(target/release/xengine-control-cli --endpoint http://192.168.99.120:50051 status)"
grep -q 'state=Running' <<<"${STATUS}" || { echo "X-engine is not Running: ${STATUS}" >&2; exit 1; }
if ((SIM_FULL_RATE)) && [[ "${FULL_RATE:-0}" != 1 ]]; then
  echo "X-engine was not started with --full-rate" >&2; exit 1
fi

EXPECTED_COMMIT="$(git rev-parse HEAD)"
for host in 192.168.99.120 192.168.99.121; do
  ssh -o BatchMode=yes "${host}" \
    "test -x /usr/local/lib/xengine-stage3/fengine-sim; test \"\$(cat /usr/local/lib/xengine-stage3/commit)\" = ${EXPECTED_COMMIT}"
done
chronyc tracking | grep -q 'Leap status.*Normal'
ssh 192.168.99.121 "chronyc tracking | grep -q 'Leap status.*Normal'"

RUN_ID="sim-$(date +%Y%m%d-%H%M%S)"
LOG_DIR="${ROOT}/run/stage3-sim/${RUN_ID}"
mkdir -p "${LOG_DIR}"
# Four 128 MiB PACKET_TX_RING mappings plus payload precomputation take more
# than five seconds on a busy Spark.  Leave enough arming time that all eight
# cross-node workers are waiting before the common epoch and synchronized ramp.
START_NS="$(( $(date +%s%N) + 20000000000 ))"
# Use the allocation-free packet template path at every requested rate.  The
# rate scale still controls pacing; this flag selects the production hot path
# and is safe because the one-click Stage3 profiles contain no impairments.
FULL_RATE_YAML=true
SPECTRA_LIMIT=null
if ((DURATION > 0)); then
  SPECTRA_LIMIT="$(awk "BEGIN{printf \"%d\", ${DURATION} * 30000 * ${RATE_SCALE}}")"
fi
REMOTE_DONE="${LOG_DIR}/spark-2.done"
rm -f "${REMOTE_DONE}"

cleanup() {
  rc=$?
  trap - EXIT INT TERM
  [[ -z "${SIM1_PID}" ]] || kill "${SIM1_PID}" 2>/dev/null || true
  [[ -z "${SIM2_PID}" ]] || timeout 8 ssh -n -o ConnectTimeout=3 192.168.99.121 \
    "kill ${SIM2_PID} 2>/dev/null || true" || true
  wait 2>/dev/null || true
  rm -f "${SIM_SESSION}"
  echo "F-engine simulators stopped; logs: ${LOG_DIR}"
  exit "${rc}"
}
trap cleanup EXIT INT TERM

sed -e "s/rate_scale: 1.0/rate_scale: ${RATE_SCALE}/" \
    -e "s/full_rate: true/full_rate: ${FULL_RATE_YAML}/" \
    -e "s/start_unix_ns: null/start_unix_ns: ${START_NS}/" \
    -e "s/spectra_limit: null/spectra_limit: ${SPECTRA_LIMIT}/" \
    configs/sim-spark-1-to-spark-2-stage3.yaml >"${LOG_DIR}/spark-1.yaml"
nohup scripts/stage-3/run_fengine_sim_guarded_stage3.sh "${LOG_DIR}/spark-1.yaml" \
  >"${LOG_DIR}/spark-1.log" 2>&1 & SIM1_PID=$!

SIM2_PID="$(ssh 192.168.99.121 "
  cd ${ROOT}; mkdir -p ${LOG_DIR}
  sed -e 's/rate_scale: 1.0/rate_scale: ${RATE_SCALE}/' \\
      -e 's/full_rate: true/full_rate: ${FULL_RATE_YAML}/' \\
      -e 's/start_unix_ns: null/start_unix_ns: ${START_NS}/' \\
      -e 's/spectra_limit: null/spectra_limit: ${SPECTRA_LIMIT}/' \\
      configs/sim-spark-2-to-spark-1-stage3.yaml >${LOG_DIR}/spark-2.yaml
  nohup scripts/stage-3/run_fengine_sim_guarded_stage3.sh ${LOG_DIR}/spark-2.yaml \
    http://192.168.99.120:50051 ${REMOTE_DONE} \\
    >${LOG_DIR}/spark-2.log 2>&1 & echo \$!")"
{
  printf 'SIM1_PID=%q\n' "${SIM1_PID}"
  printf 'SIM2_PID=%q\n' "${SIM2_PID}"
  printf 'SIM_LOG_DIR=%q\n' "${LOG_DIR}"
} >"${SIM_SESSION}"

echo "F-engine simulators armed: rate_scale=${RATE_SCALE}, start_ns=${START_NS}"
echo "Per direction at full rate: 960000pps / 64.404Gbps wire"
echo "Press Ctrl-C to stop both simulators."
wait "${SIM1_PID}"
SIM1_PID=""
if ((DURATION > 0)); then
  # Query the completion file on spark-2 itself.  The run directory is NFS,
  # and spark-1 can retain a negative lookup for the newly created file long
  # enough to exhaust the grace period even though the remote process exited.
  remote_rc="$(timeout "$((DURATION + 30))" ssh -n -o ConnectTimeout=5 \
    192.168.99.121 "
      while [[ ! -f '${REMOTE_DONE}' ]]; do sleep 1; done
      cat '${REMOTE_DONE}'
    ")" || {
    echo "remote simulator did not publish completion within grace period" >&2
    exit 1
  }
  [[ "${remote_rc}" == 0 ]] || {
    echo "remote simulator failed with status ${remote_rc}" >&2
    exit "${remote_rc}"
  }
  SIM2_PID=""
fi
