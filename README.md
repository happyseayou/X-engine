# X-engine

Stage 3 implementation of the distributed, frequency-sharded X-engine described
in `reports/docs/stage27j_distributed_xengine_architecture_v0_2.html`.

The workspace contains a strict T510 Stage 27j protocol, out-of-order packet
assemblers, CUDA correlation, MPI orchestration, collective Parallel-HDF5,
gRPC control, Prometheus metrics, 10 Hz telemetry, a Web monitor and an
F-engine traffic simulator. The T510 v2 128-byte SPEC header is pinned to
F-engine commit `3db07526e04b60dfee00a07421dea8942e7268b1`.

The Stage 3 production transport is TPACKET_V3/PACKET_FANOUT on receive and a
PACKET_TX_RING simulator. Each Spark node sends four logical boards and eight
frequency blocks to the other node: 960,000 packets/s, 63.898 Gbps T510 UDP
payload and 64.404 Gbps on-medium wire rate in each direction. AF_XDP remains
available for Stage 2 regression and low-rate diagnosis.

Validate code and GPU capacity with:

```bash
scripts/build_and_test_stage3.sh
```

Install local capability binaries on both nodes with
`scripts/install_stage3_capabilities.sh`. The destructive full-rate run is
guarded and must only be used in a maintenance window:

```bash
export I_UNDERSTAND_FULL_RATE_MANAGEMENT_LINK_RISK=yes
scripts/run_stage3_acceptance.sh
```

This executes 1%, 10%, 25%, 50%, 75% ramps followed by an exact 600-second
full-rate run. Node tuning, firewall rules and CPU governors are restored after
every run. Unknown pre-existing XDP programs are never detached.

For a manual two-terminal run, start X-engine first and the simulators second:

```bash
# Terminal 1
export I_UNDERSTAND_FULL_RATE_MANAGEMENT_LINK_RISK=yes
scripts/start_xengine_oneclick_stage3.sh

# Terminal 2 (safe low-rate default)
scripts/start_fengine_sim_oneclick_stage3.sh
```

For full rate, pass `--full-rate` to both scripts. Stop terminal 2 first, then
terminal 1; terminal 1 owns NIC restoration and will also stop a still-running
simulator as a safety fallback.

See `reports/stage3_fullrate_closed_loop.md` for implemented gates and the
current distinction between offline validation and hardware acceptance.

## Stage 2 compatibility

The previous baseline is tagged `stage2`. Its configs and launchers remain in
place. Validate it with `scripts/build_and_test_stage2.sh`; run its MPI-IO probe
with `scripts/run_mpi_selftest_two_nodes.sh`. The Stage 2 AF_XDP launchers remain
limited to low-rate functional diagnosis on the management/NFS interface.
