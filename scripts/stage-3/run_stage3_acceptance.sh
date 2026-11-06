#!/usr/bin/env bash
set -Eeuo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "${ROOT}"
[[ "${I_UNDERSTAND_FULL_RATE_MANAGEMENT_LINK_RISK:-}" == yes ]] || {
  echo "set I_UNDERSTAND_FULL_RATE_MANAGEMENT_LINK_RISK=yes" >&2
  exit 2
}
for rate in 0.01 0.10 0.25 0.50 0.75; do
  I_UNDERSTAND_FULL_RATE_MANAGEMENT_LINK_RISK=yes \
    scripts/stage-3/start_stage3_fullrate.sh --duration 30 --rate-scale "${rate}" \
      --observation-id "stage3-ramp-${rate/./p}-$(date +%Y%m%d-%H%M%S)"
done
I_UNDERSTAND_FULL_RATE_MANAGEMENT_LINK_RISK=yes \
  scripts/stage-3/start_stage3_fullrate.sh --duration 600 --rate-scale 1.0 \
    --observation-id "stage3-acceptance-$(date +%Y%m%d-%H%M%S)"
