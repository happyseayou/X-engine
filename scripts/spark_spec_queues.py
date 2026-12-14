#!/usr/bin/env python3
"""Inspect or install the two-board Spark SPEC flow table on idle data ports."""
import argparse
import json
from pathlib import Path
import re
import subprocess
import time
import urllib.request

# Board, physical port, permanent port address, PCI function, first SPEC rule.
PORTS = [(1, "enp1s0f0np0", "4c:bb:47:2b:42:6e", "0000:01:00.0", 8),
         (130, "enP2p1s0f1np1", "4c:bb:47:2b:42:73", "0002:01:00.1", 0)]
LITTLE = (0, 1, 2, 3, 4, 10, 11, 12, 13, 14)


def require(condition, detail):
    if not condition:
        raise RuntimeError(detail)


def command(*args):
    return subprocess.check_output(args, timeout=10, text=True)


def initial_queues(board):
    return {b: LITTLE[(b + (5 if board == 130 else 0)) % len(LITTLE)] for b in range(16)}


def per_cluster(board):
    # Contract order is 8..15,0..7. One port per cluster. Each worker
    # consumes a single socket, fed by three independent NIC queues.
    groups = ((1, 1, 2, 2, 9, 9), (3, 3, 0, 0, 7), (4, 4, 8, 8, 6)) if board == 1 else (
        (11, 11, 12, 12, 17, 17), (13, 13, 10, 10, 18), (14, 14, 16, 16, 19))
    return {(8 + i) % 16: groups[i % 3][i // 3] for i in range(16)}


def split_prepare_queues(board):
    table = per_cluster(board)
    if board == 1:
        table[3] = 15
    return table


def six_worker_queues(board):
    table = per_cluster(board)
    if board == 1:
        table.update({5: 15, 6: 17})
    return table


def stats(dev):
    counters = re.findall(r"^\s*(\w+): (\d+)", command("ethtool", "-S", dev), re.M)
    return {k: int(v) for k, v in counters if re.fullmatch(
        r"rx(\d+_packets|_packets_phy|_bytes_phy|_out_of_buffer|_discards_phy|_crc_errors_phy)"
        r"|outbound_pci_stalled_(rd|wr)_events", k)}


def inspect_port(board, dev, mac, pci, base):
    path = Path("/sys/class/net") / dev
    require((path / "address").read_text().strip() == mac and
            (path / "device").resolve().name == pci, f"unexpected physical port {dev}")
    addresses = json.loads(command("ip", "-j", "address", "show", "dev", dev))[0]
    require(addresses["mtu"] == 9000 and addresses["operstate"] == "UP" and
            "10.0.1.16" in {a["local"] for a in addresses["addr_info"] if a["family"] == "inet"},
            f"unexpected data addresses or link state on {dev}")
    interrupts = Path("/proc/interrupts").read_text()
    irq_map = {}
    for q in (*LITTLE, 5, 6, 7, 8, 9, 15, 16, 17, 18, 19):
        match = re.search(r"^\s*(\d+):.*mlx5_comp" + str(q) + "@" + re.escape("pci:" + pci) + r"\s*$",
                          interrupts, re.M)
        require(match, f"missing completion queue {q} on {dev}")
        irq = match[1]
        actual = Path(f"/proc/irq/{irq}/effective_affinity_list").read_text().strip()
        require(actual == str(q), f"queue {dev}/{q} IRQ goes to {actual}")
        irq_map[q] = {"irq": irq, "cpu": int(actual)}
    table = command("ethtool", "-n", dev)
    sections = {int(k): body.strip() for k, body in
                re.findall(r"^Filter: (\d+)\n(.*?)(?=^Filter: |\Z)", table, re.M | re.S)}
    mapping = {}
    for b in range(16):
        entry = sections[base + b]
        for key, value in [("Rule Type", "UDP over IPv4"), ("Src IP addr", "10.0.1.1 mask: 0.0.0.0"),
                           ("Dest IP addr", "10.0.1.16 mask: 0.0.0.0"), ("TOS", "0x0 mask: 0xff"),
                           ("Src port", f"{4008+b} mask: 0x0"), ("Dest port", f"{4308+b} mask: 0x0")]:
            require(f"{key}: {value}" in [line.strip() for line in entry.splitlines()],
                    f"unexpected match field {dev}/{b}/{key}")
        mapping[b] = int(re.search(r"Direct to queue (\d+)", entry)[1])
    return dict(board=board, pci=pci, addresses=addresses, rules=table, queues=mapping,
                interrupts=irq_map, rings=command("ethtool", "-g", dev), counters=stats(dev))


def snapshot():
    routes = json.loads(command("ip", "-j", "route", "show", "table", "all"))
    for entry in routes:
        require(entry.get("dst") != "default" or entry.get("dev") not in [p[1] for p in PORTS],
                "data port has a default route")
    return {"ports": {p[1]: inspect_port(*p) for p in PORTS}, "routes": routes}


def verify_idle():
    with urllib.request.urlopen("http://127.0.0.1:50053/api/managed/v4/status", timeout=5) as r:
        x = json.load(r)
    require(x["state"] == "IDLE" and not x["running"] and not x["writer_active"] and
            not any(o["publisher_active"] for o in x["visibility_outputs"]), "X has an active workload")
    before = {p[1]: stats(p[1])["rx_packets_phy"] for p in PORTS}
    time.sleep(1)
    for dev, n in before.items():
        require(0 <= stats(dev)["rx_packets_phy"] - n < 100, f"traffic still active on {dev}")


def apply(directory, *, full_band):
    verify_idle()
    config = json.loads(command("/opt/xengine/current/bin/xengine", "--current-config",
                                "/etc/xengine/current-managed.yaml", "--validate-config"))
    placement = config["requested_affinity"]
    target = six_worker_queues if full_band else initial_queues
    workers, prepare = ([5, 15, 7, 18, 6, 19], 8) if full_band else ([5, 6, 7, 8], 15)
    require(placement["rx_cpus"] == workers and placement["rx_workers_per_cpu"] == 1
            and placement["prepare_cpu"] == prepare and placement["gpu_cpu"] == 16,
            "requested SPEC steering does not match the installed CPU preset")
    before = snapshot()
    with (directory / "nic-before.json").open("x") as f:
        json.dump(before, f, indent=2)
    changes = []
    for board, dev, _, _, base in PORTS:
        old = before["ports"][dev]["queues"]
        require(old in (initial_queues(board), split_prepare_queues(board), per_cluster(board), six_worker_queues(board)),
                f"unknown flow table on {dev}")
        for b, q in target(board).items():
            if old[b] != q:
                changes.append(["sudo", "-n", "ethtool", "-N", dev, "flow-type", "udp4",
                                "src-ip", "10.0.1.1", "dst-ip", "10.0.1.16", "src-port", str(4008+b),
                                "dst-port", str(4308+b), "action", str(q), "loc", str(base+b)])
    with (directory / "nic-changes.json").open("x") as f:
        json.dump(changes, f, indent=2)
    try:
        for args in changes:
            command(*args)
    finally:
        after = snapshot()
        with (directory / "nic-after.json").open("x") as f:
            json.dump(after, f, indent=2)
    for board, dev, *_ in PORTS:
        require(after["ports"][dev]["queues"] == target(board), f"readback failed for {dev}")
    print(json.dumps({dev: v["queues"] for dev, v in after["ports"].items()}))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    options = parser.add_mutually_exclusive_group()
    for mode in ("full", "half"):
        options.add_argument(f"--apply-{mode}-band", type=Path, metavar="EVIDENCE_DIRECTORY",
                             help=f"apply the {mode}-band SPEC queues after Hub stops both boards and all consumers")
    args = parser.parse_args()
    directory = args.apply_full_band or args.apply_half_band
    if directory is not None:
        apply(directory, full_band=args.apply_full_band is not None)
    else:
        print(json.dumps(snapshot()))
