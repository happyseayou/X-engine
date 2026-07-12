#!/usr/bin/env bash
set -Eeuo pipefail

[[ "${I_UNDERSTAND_FULL_RATE_MANAGEMENT_LINK_RISK:-}" == yes ]] || {
  echo "refusing Stage3 NIC changes; set I_UNDERSTAND_FULL_RATE_MANAGEMENT_LINK_RISK=yes" >&2
  exit 2
}

INTERFACE="${1:-enp1s0f0np0}"
STATE="${2:-/tmp/xengine-stage3-network.state}"
test ! -e "${STATE}" || { echo "state file already exists: ${STATE}" >&2; exit 2; }
command -v bpftool >/dev/null
command -v iptables >/dev/null

speed="$(cat "/sys/class/net/${INTERFACE}/speed" 2>/dev/null || true)"
[[ "${speed}" == 100000 ]] || { echo "${INTERFACE} is not at 100GbE: ${speed:-unknown}" >&2; exit 2; }

link_details="$(ip -d link show dev "${INTERFACE}")"
xdp_id="$(awk '
  !found && /prog\/xdp id/ {
    for(i=1;i<=NF;i++)if($i=="id"){print $(i+1);found=1;break}
  }' <<<"${link_details}")"
xdp_detached=0
xdp_mode=""
if [[ -n "${xdp_id}" ]]; then
  xdp_name="$(sudo bpftool prog show id "${xdp_id}" | awk '
    !found {for(i=1;i<=NF;i++)if($i=="name"){print $(i+1);found=1;break}}')"
  [[ "${xdp_name}" == xengine_redirect ]] || {
    echo "unknown XDP program ${xdp_name:-?} id=${xdp_id}; refusing to detach" >&2
    exit 2
  }
  if grep -qw xdpgeneric <<<"${link_details}"; then
    xdp_mode=xdpgeneric
  elif grep -qw xdpoffload <<<"${link_details}"; then
    xdp_mode=xdpoffload
  else
    xdp_mode=xdpdrv
  fi
  xdp_detached=1
fi

mtu="$(cat "/sys/class/net/${INTERFACE}/mtu")"
combined="$(ethtool -l "${INTERFACE}" | awk '
  /Current hardware settings:/{on=1;next} on&&!found&&/^Combined:/{print $2;found=1}')"
rx_usecs="$(ethtool -c "${INTERFACE}" | awk '!found&&/^rx-usecs:/{print $2;found=1}')"
rx_frames="$(ethtool -c "${INTERFACE}" | awk '!found&&/^rx-frames:/{print $2;found=1}')"
adaptive_rx="$(ethtool -c "${INTERFACE}" | awk '!found&&/^Adaptive RX:/{print $3;found=1}')"
governor="$(cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_governor 2>/dev/null || true)"
rss_queues="$(ethtool -x "${INTERFACE}" | awk '
  /^[[:space:]]*[0-9]+:/ {for(i=2;i<=NF;i++)if($i+1>max)max=$i+1}
  END{print max+0}')"
irq_state="${STATE}.irqs"
: >"${irq_state}"
while read -r irq; do
  [[ -n "${irq}" ]] || continue
  affinity="$(cat "/proc/irq/${irq}/smp_affinity_list" 2>/dev/null || true)"
  [[ -n "${affinity}" ]] && printf '%s %s\n' "${irq}" "${affinity}" >>"${irq_state}"
done < <(awk -v iface="${INTERFACE}" '$0~iface {gsub(":","",$1); print $1}' /proc/interrupts)

{
  printf 'INTERFACE=%q\n' "${INTERFACE}"
  printf 'MTU=%q\n' "${mtu}"
  printf 'COMBINED=%q\n' "${combined}"
  printf 'RX_USECS=%q\n' "${rx_usecs}"
  printf 'RX_FRAMES=%q\n' "${rx_frames}"
  printf 'ADAPTIVE_RX=%q\n' "${adaptive_rx}"
  printf 'GOVERNOR=%q\n' "${governor}"
  printf 'RSS_QUEUES=%q\n' "${rss_queues}"
  printf 'IRQ_STATE=%q\n' "${irq_state}"
  printf 'XDP_DETACHED=%q\n' "${xdp_detached}"
  printf 'XDP_MODE=%q\n' "${xdp_mode}"
} >"${STATE}"
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
trap '"${ROOT}/scripts/restore_node_stage3.sh" "${STATE}" >/dev/null 2>&1 || true' ERR

if ((xdp_detached)); then
  sudo ip link set dev "${INTERFACE}" "${xdp_mode}" off
  if ip -d link show dev "${INTERFACE}" | grep -q 'prog/xdp id'; then
    echo "failed to detach ${xdp_mode} program id=${xdp_id}" >&2
    false
  fi
fi

sudo ip link set dev "${INTERFACE}" mtu 9000
if ((combined < 8)); then sudo ethtool -L "${INTERFACE}" combined 8; fi
sudo ethtool -X "${INTERFACE}" equal 8
sudo ethtool -G "${INTERFACE}" rx 8192 tx 8192
sudo ethtool -C "${INTERFACE}" adaptive-rx off rx-usecs 32 rx-frames 128
irq_cpu=14
while read -r irq _; do
  echo "${irq_cpu}" | sudo tee "/proc/irq/${irq}/smp_affinity_list" >/dev/null || true
  irq_cpu=$((irq_cpu + 1))
  ((irq_cpu <= 17)) || irq_cpu=14
done <"${irq_state}"
for governor_path in /sys/devices/system/cpu/cpu*/cpufreq/scaling_governor; do
  [[ -e "${governor_path}" ]] || continue
  echo performance | sudo tee "${governor_path}" >/dev/null
done
if ! sudo iptables -t raw -C PREROUTING -p udp --dport 4308:4323 \
    -m comment --comment xengine-stage3 -j DROP 2>/dev/null; then
  sudo iptables -t raw -A PREROUTING -p udp --dport 4308:4323 \
    -m comment --comment xengine-stage3 -j DROP
fi
trap - ERR
echo "Stage3 node configured; restore with scripts/restore_node_stage3.sh ${STATE}"
