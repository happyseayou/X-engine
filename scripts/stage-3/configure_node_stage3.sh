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
command -v tc >/dev/null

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
max_combined="$(ethtool -l "${INTERFACE}" | awk '
  /Pre-set maximums:/{on=1;next} /Current hardware settings:/{on=0}
  on&&!found&&/^Combined:/{print $2;found=1}')"
((max_combined >= 12)) || {
  echo "${INTERFACE} needs at least 12 combined queues, has ${max_combined:-0}" >&2
  exit 2
}
rx_usecs="$(ethtool -c "${INTERFACE}" | awk '!found&&/^rx-usecs:/{print $2;found=1}')"
rx_frames="$(ethtool -c "${INTERFACE}" | awk '!found&&/^rx-frames:/{print $2;found=1}')"
adaptive_rx="$(ethtool -c "${INTERFACE}" | awk '!found&&/^Adaptive RX:/{print $3;found=1}')"
governor="$(cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_governor 2>/dev/null || true)"
rss_queues="$(ethtool -x "${INTERFACE}" | awk '
  /^[[:space:]]*[0-9]+:/ {for(i=2;i<=NF;i++)if($i+1>max)max=$i+1}
  END{print max+0}')"
irq_state="${STATE}.irqs"
: >"${irq_state}"
xps_state="${STATE}.xps"
: >"${xps_state}"
pci_address="$(basename "$(readlink -f "/sys/class/net/${INTERFACE}/device")")"
mapfile -t original_irq_pairs < <(awk -v pci="${pci_address}" '
  $NF ~ ("^mlx5_comp[0-9]+@pci:" pci "$") {
    irq=$1; sub(":$", "", irq)
    name=$NF; sub("^mlx5_comp", "", name); sub("@.*$", "", name)
    print name, irq
  }' /proc/interrupts | sort -n)
for pair in "${original_irq_pairs[@]}"; do
  read -r _ irq <<<"${pair}"
  affinity="$(cat "/proc/irq/${irq}/smp_affinity_list" 2>/dev/null || true)"
  [[ -n "${affinity}" ]] && printf '%s %s\n' "${irq}" "${affinity}" >>"${irq_state}"
done
for xps_path in /sys/class/net/"${INTERFACE}"/queues/tx-*/xps_cpus; do
  [[ -e "${xps_path}" ]] || continue
  printf '%s %s\n' "$(basename "$(dirname "${xps_path}")")" "$(cat "${xps_path}")" \
    >>"${xps_state}"
done
irqbalance_active="$(systemctl is-active irqbalance 2>/dev/null || true)"
ntuple="$(ethtool -k "${INTERFACE}" | awk '/^ntuple-filters:/{print $2}')"
ntuple_rules="$(ethtool -n "${INTERFACE}" 2>/dev/null | awk '/^Total /{print $2}')"
[[ "${ntuple_rules:-0}" == 0 ]] || {
  echo "${INTERFACE} already has ${ntuple_rules} ntuple rules; refusing to replace them" >&2
  exit 2
}
if tc qdisc show dev "${INTERFACE}" | grep -qw clsact; then
  echo "${INTERFACE} already has a clsact qdisc; refusing to replace its filters" >&2
  exit 2
fi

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
  printf 'XPS_STATE=%q\n' "${xps_state}"
  printf 'IRQBALANCE_ACTIVE=%q\n' "${irqbalance_active}"
  printf 'NTUPLE=%q\n' "${ntuple}"
  printf 'CLSACT_ADDED=%q\n' 1
  printf 'XDP_DETACHED=%q\n' "${xdp_detached}"
  printf 'XDP_MODE=%q\n' "${xdp_mode}"
} >"${STATE}"
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
trap '"${ROOT}/scripts/stage-3/restore_node_stage3.sh" "${STATE}" >/dev/null 2>&1 || true' ERR

if ((xdp_detached)); then
  sudo ip link set dev "${INTERFACE}" "${xdp_mode}" off
  if ip -d link show dev "${INTERFACE}" | grep -q 'prog/xdp id'; then
    echo "failed to detach ${xdp_mode} program id=${xdp_id}" >&2
    false
  fi
fi

sudo ip link set dev "${INTERFACE}" mtu 9000
# RX remains on queues 0..7 while TX uses independent completion queues 8..11.
# Sharing mlx5 completion queues made full-rate receive starve TX descriptor
# reclamation and produced a self-reinforcing one-way traffic imbalance.
stage_combined="${combined}"
((stage_combined >= 12)) || stage_combined=12
[[ "${combined}" == "${stage_combined}" ]] || \
  sudo ethtool -L "${INTERFACE}" combined "${stage_combined}"
sudo ethtool -X "${INTERFACE}" equal 8
mapfile -t stage_irq_pairs < <(awk -v pci="${pci_address}" '
  $NF ~ ("^mlx5_comp([0-9]|1[01])@pci:" pci "$") {
    irq=$1; sub(":$", "", irq)
    name=$NF; sub("^mlx5_comp", "", name); sub("@.*$", "", name)
    print name, irq
  }' /proc/interrupts | sort -n)
((${#stage_irq_pairs[@]} == 12)) || {
  echo "expected 12 mlx5 completion IRQs for ${pci_address}, found ${#stage_irq_pairs[@]}" >&2
  false
}
# Ordinary host traffic is forced to queue 0 below.  Raw Stage27j traffic is
# emitted on the 3.9GHz performance CPUs 15..18, whose exclusive XPS mappings
# select TX queues 8..11.  CPUs 10..13 are lower-capacity efficiency CPUs on
# this heterogeneous Spark SoC and cannot each sustain the required 240kpps.
for xps_path in /sys/class/net/"${INTERFACE}"/queues/tx-*/xps_cpus; do
  echo 0 | sudo tee "${xps_path}" >/dev/null
done
for queue_cpu in '8 15' '9 16' '10 17' '11 18'; do
  read -r queue cpu <<<"${queue_cpu}"
  printf -v mask '%x' "$((1 << cpu))"
  echo "${mask}" | sudo tee "/sys/class/net/${INTERFACE}/queues/tx-${queue}/xps_cpus" >/dev/null
done
[[ "${ntuple}" == on ]] || sudo ethtool -K "${INTERFACE}" ntuple on
for block in $(seq 0 15); do
  sudo ethtool -N "${INTERFACE}" flow-type udp4 dst-port "$((4308 + block))" \
    action "$((block % 8))" loc "$((1000 + block))"
done
sudo ethtool -G "${INTERFACE}" rx 8192 tx 8192
sudo ethtool -C "${INTERFACE}" adaptive-rx off rx-usecs 32 rx-frames 128
[[ "${irqbalance_active}" != active ]] || sudo systemctl stop irqbalance
# RX completion work remains on the previously validated CPU set.  TX
# completion queues 8..11 run on the same performance CPUs as their TX
# workers, keeping descriptor reclamation out of the RX NAPI queues.
irq_cpus=(0 1 2 3 4 5 6 19 15 16 17 18)
for pair in "${stage_irq_pairs[@]}"; do
  read -r index irq <<<"${pair}"
  irq_cpu="${irq_cpus[index]}"
  echo "${irq_cpu}" | sudo tee "/proc/irq/${irq}/smp_affinity_list" >/dev/null || true
done
for governor_path in /sys/devices/system/cpu/cpu*/cpufreq/scaling_governor; do
  [[ -e "${governor_path}" ]] || continue
  echo performance | sudo tee "${governor_path}" >/dev/null
done
# PACKET_QDISC_BYPASS is required by the full-rate simulator, but it can fill
# the same hardware TX queue selected for SSH, NFS, and hpc-monitor.  Raw
# PACKET_TX_RING frames bypass clsact; ordinary host traffic crosses this rule
# and is kept on queue 0, while the Stage27j flows remain on queues 8..11.
sudo tc qdisc add dev "${INTERFACE}" clsact
sudo tc filter add dev "${INTERFACE}" egress pref 49152 protocol all \
  matchall action skbedit queue_mapping 0
if ! sudo iptables -t raw -C PREROUTING -p udp --dport 4308:4323 \
    -m comment --comment xengine-stage3 -j DROP 2>/dev/null; then
  sudo iptables -t raw -A PREROUTING -p udp --dport 4308:4323 \
    -m comment --comment xengine-stage3 -j DROP
fi
trap - ERR
echo "Stage3 node configured; restore with scripts/stage-3/restore_node_stage3.sh ${STATE}"
