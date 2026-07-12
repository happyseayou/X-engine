#!/usr/bin/env bash
set -Eeuo pipefail

STATE="${1:-/tmp/xengine-stage3-network.state}"
test -f "${STATE}" || { echo "missing state file: ${STATE}" >&2; exit 2; }
# shellcheck disable=SC1090
source "${STATE}"
sudo iptables -t raw -D PREROUTING -p udp --dport 4308:4323 \
  -m comment --comment xengine-stage3 -j DROP 2>/dev/null || true
sudo ethtool -C "${INTERFACE}" adaptive-rx "${ADAPTIVE_RX}" \
  rx-usecs "${RX_USECS}" rx-frames "${RX_FRAMES}" || true
sudo ethtool -L "${INTERFACE}" combined "${COMBINED}" || true
[[ -z "${RSS_QUEUES:-}" || "${RSS_QUEUES}" == 0 ]] || \
  sudo ethtool -X "${INTERFACE}" equal "${RSS_QUEUES}" || true
sudo ip link set dev "${INTERFACE}" mtu "${MTU}" || true
if [[ -n "${GOVERNOR}" ]]; then
  for governor_path in /sys/devices/system/cpu/cpu*/cpufreq/scaling_governor; do
    [[ -e "${governor_path}" ]] || continue
    echo "${GOVERNOR}" | sudo tee "${governor_path}" >/dev/null || true
  done
fi
if [[ -f "${IRQ_STATE:-}" ]]; then
  while read -r irq affinity; do
    echo "${affinity}" | sudo tee "/proc/irq/${irq}/smp_affinity_list" >/dev/null || true
  done <"${IRQ_STATE}"
  rm -f "${IRQ_STATE}"
fi
rm -f "${STATE}"
echo "Stage3 node network settings restored"
