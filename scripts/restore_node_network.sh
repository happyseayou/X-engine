#!/usr/bin/env bash
set -euo pipefail
interface="${1:-enp1s0f0np0}"
sudo ethtool -L "${interface}" combined 20
sudo ethtool -G "${interface}" rx 1024 tx 1024
sudo ip link set dev "${interface}" mtu 9000
