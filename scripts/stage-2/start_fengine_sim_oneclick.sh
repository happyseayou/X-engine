#!/usr/bin/env bash
set -Eeuo pipefail

# Run on spark-1 after start_xengine_oneclick.sh. Starts both low-rate
# simulators only; X-engine/MPI lifecycle is not touched.
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
RATE_SCALE=0.01
XDP_MODE=copy
BUILD=0
LOG_DIR="${ROOT}/run/stage2-sim"
SIM1_PID=""
SIM2_PID=""

usage() {
  cat <<'EOF'
Usage: scripts/stage-2/start_fengine_sim_oneclick.sh [options]
  --rate-scale VALUE    rate scale in (0,1), default 0.01 (~0.64 Gbps/direction)
  --xdp-zero-copy       use zero-copy simulator configuration
  --build               build the release simulator first
  -h, --help            show help

TX queues are 4..7, separated from X-engine RX queues 0..3.
Stop with Ctrl-C.
EOF
}

while (($#)); do
  case "$1" in
    --rate-scale) RATE_SCALE="$2"; shift 2 ;;
    --xdp-zero-copy) XDP_MODE=zero-copy; shift ;;
    --build) BUILD=1; shift ;;
    -h|--help) usage; exit 0 ;;
    *) echo "unknown option: $1" >&2; usage >&2; exit 2 ;;
  esac
done

cd "${ROOT}"
export PATH="${HOME}/.cargo/bin:${PATH}"
if [[ -x /usr/local/lib/xengine-stage2/fengine-sim && -z "${FENGINE_SIM_BIN:-}" ]]; then
  FENGINE_SIM_BIN=/usr/local/lib/xengine-stage2/fengine-sim
else
  FENGINE_SIM_BIN="${FENGINE_SIM_BIN:-${ROOT}/target/release/fengine-sim}"
fi
[[ "${RATE_SCALE}" =~ ^[0-9]+([.][0-9]+)?$ ]] || { echo "rate scale must be numeric" >&2; exit 1; }
awk "BEGIN { exit !(${RATE_SCALE} > 0 && ${RATE_SCALE} < 1) }" || { echo "rate scale must be >0 and <1" >&2; exit 1; }
if ((${BUILD})); then cargo build --release -p fengine-sim; fi
test -x "${FENGINE_SIM_BIN}" || { echo "FENGINE_SIM_BIN missing: ${FENGINE_SIM_BIN}" >&2; exit 1; }
ssh -o BatchMode=yes 192.168.99.121 'test -x /usr/local/lib/xengine-stage2/fengine-sim || test -x /home/xieyangfan/X-engine/target/release/fengine-sim' || { echo "spark-2 simulator binary missing" >&2; exit 1; }

combined_queues() {
  ethtool -l "$1" | awk '/Current hardware settings:/{current=1; next} current && /^Combined:/{print $2; exit}'
}
local_queues="$(combined_queues enp1s0f0np0)"
remote_queues="$(ssh 192.168.99.121 "ethtool -l enp1s0f0np0 | awk '/Current hardware settings:/{current=1; next} current && /^Combined:/{print \$2; exit}'")"
[[ "${local_queues}" =~ ^[0-9]+$ ]] && ((local_queues >= 8)) || {
  echo "spark-1 has ${local_queues:-unknown} combined queues; need >=8 for simulator TX 4..7" >&2; exit 1;
}
[[ "${remote_queues}" =~ ^[0-9]+$ ]] && ((remote_queues >= 8)) || {
  echo "spark-2 has ${remote_queues:-unknown} combined queues; need >=8 for simulator TX 4..7" >&2; exit 1;
}
rss_targets_xengine_queues() {
  ethtool -x "$1" | awk '
    /^[[:space:]]*[0-9]+:/ {
      found=1
      for (i = 2; i <= NF; i++) if ($i >= 4) bad=1
    }
    END { exit (!found || bad) }
  '
}
rss_targets_xengine_queues enp1s0f0np0 || {
  echo "spark-1 RSS must target only RX queues 0..3; run configure_node_stage2.sh after stopping X-engine" >&2; exit 1;
}
ssh 192.168.99.121 "ethtool -x enp1s0f0np0 | awk '
  /^[[:space:]]*[0-9]+:/ { found=1; for (i = 2; i <= NF; i++) if (\$i >= 4) bad=1 }
  END { exit (!found || bad) }
'" || {
  echo "spark-2 RSS must target only RX queues 0..3; run configure_node_stage2.sh after stopping X-engine" >&2; exit 1;
}

STATUS="$("${ROOT}/target/release/xengine-control-cli" --endpoint http://192.168.99.120:50051 status 2>&1)" || {
  echo "X-engine gRPC is not reachable; start start_xengine_oneclick.sh first" >&2; exit 1;
}
echo "${STATUS}" | grep -q 'state=Running' || { echo "X-engine is not Running: ${STATUS}" >&2; exit 1; }

mkdir -p "${LOG_DIR}"
LOW1="/tmp/xengine-sim-spark-1-low.yaml"
sed -e "s/rate_scale: 1.0/rate_scale: ${RATE_SCALE}/" \
    -e 's/full_rate: true/full_rate: false/' \
    -e "s/mode: zero-copy/mode: ${XDP_MODE}/" \
    configs/sim-spark-1-to-spark-2.yaml >"${LOW1}"

cleanup() {
  local rc=$?
  trap - EXIT INT TERM
  [[ -z "${SIM1_PID}" ]] || kill "${SIM1_PID}" 2>/dev/null || true
  [[ -z "${SIM2_PID}" ]] || ssh 192.168.99.121 "kill ${SIM2_PID} 2>/dev/null || true" || true
  wait 2>/dev/null || true
  echo "simulator cleanup complete; logs: ${LOG_DIR}"
  exit "${rc}"
}
trap cleanup EXIT INT TERM

nohup "${FENGINE_SIM_BIN}" --config "${LOW1}" \
  >"${LOG_DIR}/spark-1.log" 2>&1 &
SIM1_PID=$!

SIM2_PID=$(ssh 192.168.99.121 "
  set -e
  cd /home/xieyangfan/X-engine
  mkdir -p run/stage2-sim
  sed -e 's/rate_scale: 1.0/rate_scale: ${RATE_SCALE}/' \
      -e 's/full_rate: true/full_rate: false/' \
      -e 's/mode: zero-copy/mode: ${XDP_MODE}/' \
      configs/sim-spark-2-to-spark-1.yaml >/tmp/xengine-sim-spark-2-low.yaml
  nohup ${FENGINE_SIM_BIN} --config /tmp/xengine-sim-spark-2-low.yaml \
    >/home/xieyangfan/X-engine/run/stage2-sim/spark-2.log 2>&1 &
  echo \$!
")
echo "F-engine simulators running at rate_scale=${RATE_SCALE}, mode=${XDP_MODE}"
echo "logs: ${LOG_DIR}; press Ctrl-C to stop both"
wait "${SIM1_PID}"
