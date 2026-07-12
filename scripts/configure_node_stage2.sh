#!/usr/bin/env bash
set -euo pipefail

if [[ "${I_UNDERSTAND_XDP_MANAGEMENT_LINK_RISK:-}" != "yes" ]]; then
  echo "Refusing to alter the management NIC. Set I_UNDERSTAND_XDP_MANAGEMENT_LINK_RISK=yes during the coordinated Stage 2 window." >&2
  exit 2
fi

interface="${1:-enp1s0f0np0}"
combined_queues="${2:-8}"
[[ "${combined_queues}" =~ ^[0-9]+$ ]] && ((combined_queues >= 8)) || {
  echo "combined queue count must be at least 8 (RX 0..3, simulator TX 4..7)" >&2
  exit 2
}
sudo ip link set dev "${interface}" mtu 9000
sudo ethtool -L "${interface}" combined "${combined_queues}"
# Keep all incoming X-engine UDP flows on RX 0..3, which are the only XSKMAP
# entries owned by this rank. Combined queues 4..7 remain available for the
# local simulator's TX-only AF_XDP sockets.
sudo ethtool -X "${interface}" equal 4
sudo ethtool -G "${interface}" rx 8192 tx 8192
sudo sysctl -w net.core.rmem_max=536870912
sudo sysctl -w net.core.wmem_max=536870912
ulimit -l unlimited
