#!/usr/bin/env bash
set -Eeuo pipefail

CONFIG="${1:?usage: run_fengine_sim_guarded_stage3.sh CONFIG [CONTROL_ENDPOINT]}"
ENDPOINT="${2:-http://192.168.99.120:50051}"
DONE_FILE="${3:-}"
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
SIM_BIN="${FENGINE_SIM_BIN:-/usr/local/lib/xengine-stage3/fengine-sim}"
CONTROL_BIN="${XENGINE_CONTROL_BIN:-${ROOT}/target/release/xengine-control-cli}"
SIM_PID=""

cleanup() {
  rc=$?
  trap - EXIT INT TERM
  [[ -z "${SIM_PID}" ]] || kill "${SIM_PID}" 2>/dev/null || true
  [[ -z "${SIM_PID}" ]] || wait "${SIM_PID}" 2>/dev/null || true
  [[ -z "${DONE_FILE}" ]] || printf '%s\n' "${rc}" >"${DONE_FILE}"
  exit "${rc}"
}
trap cleanup EXIT INT TERM

"${SIM_BIN}" --config "${CONFIG}" &
SIM_PID=$!
failures=0
while kill -0 "${SIM_PID}" 2>/dev/null; do
  status="$(timeout 3 "${CONTROL_BIN}" --endpoint "${ENDPOINT}" status 2>/dev/null || true)"
  if grep -q 'state=Running' <<<"${status}"; then
    failures=0
  else
    failures=$((failures + 1))
    if ((failures >= 3)); then
      echo "X-engine closed-loop health check failed three times; stopping simulator" >&2
      exit 75
    fi
  fi
  sleep 1
done
wait "${SIM_PID}"
SIM_PID=""
