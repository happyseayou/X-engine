#!/usr/bin/env bash
# Current owns no F control and must not start a second qualification controller.
set -euo pipefail
printf '%s\n' 'Retired: start the managed v3 qualification queue through Center-HUB.' >&2
printf '%s\n' 'Offline source checks: scripts/validate_node_v3.sh. Build/CUDA gate: scripts/build_current.sh.' >&2
exit 2
