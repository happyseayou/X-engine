#!/usr/bin/env bash
set -Eeuo pipefail

STATE="${1:-/tmp/xengine-stage3-network.state}"
test -f "${STATE}" || { echo "missing state file: ${STATE}" >&2; exit 2; }
# shellcheck disable=SC1090
source "${STATE}"
sudo iptables -t raw -D PREROUTING -p udp --dport 4308:4323 \
  -m comment --comment xengine-stage3 -j DROP 2>/dev/null || true
if [[ "${CLSACT_ADDED:-0}" == 1 ]]; then
  sudo tc filter del dev "${INTERFACE}" egress pref 49152 2>/dev/null || true
  sudo tc qdisc del dev "${INTERFACE}" clsact 2>/dev/null || true
fi
for location in $(seq 1000 1015); do
  sudo ethtool -N "${INTERFACE}" delete "${location}" 2>/dev/null || true
done
[[ "${NTUPLE:-off}" == on ]] || sudo ethtool -K "${INTERFACE}" ntuple off || true
sudo ethtool -C "${INTERFACE}" adaptive-rx "${ADAPTIVE_RX}" \
  rx-usecs "${RX_USECS}" rx-frames "${RX_FRAMES}" || true
sudo ethtool -L "${INTERFACE}" combined "${COMBINED}" || true
[[ -z "${RSS_QUEUES:-}" || "${RSS_QUEUES}" == 0 ]] || \
  sudo ethtool -X "${INTERFACE}" equal "${RSS_QUEUES}" || true
if [[ -f "${XPS_STATE:-}" ]]; then
  while read -r queue mask; do
    path="/sys/class/net/${INTERFACE}/queues/${queue}/xps_cpus"
    [[ -e "${path}" ]] || continue
    echo "${mask}" | sudo tee "${path}" >/dev/null || true
  done <"${XPS_STATE}"
  rm -f "${XPS_STATE}"
fi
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
[[ "${IRQBALANCE_ACTIVE:-}" != active ]] || sudo systemctl start irqbalance || true
rm -f "${STATE}"
echo "Stage3 node network settings restored"
