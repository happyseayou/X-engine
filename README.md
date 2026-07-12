# X-engine

Stage 2 implementation of the distributed, frequency-sharded X-engine described
in `reports/docs/stage27j_distributed_xengine_architecture_v0_2.html`.

The workspace contains the temporary Stage 27j protocol, an out-of-order packet
assembler, CPU reference and CUDA correlators, an AF_XDP multi-buffer transport,
MPI orchestration, collective Parallel-HDF5 output, gRPC control, Prometheus
metrics, a 10 Hz telemetry service, a standalone Web monitor, and an F-engine
traffic simulator.

Validate with `scripts/build_and_test_stage2.sh`. Run the two-rank functional
MPI-IO probe with `scripts/run_mpi_selftest_two_nodes.sh`. The science process and
monitor have separate launchers; the monitor never joins `MPI_COMM_WORLD`.

For separate lifecycle control from spark-1, use
`scripts/start_xengine_oneclick.sh` for monitor + MPI X-engine only, then
`scripts/start_fengine_sim_oneclick.sh` for the two simulators. The simulator
script defaults to `rate_scale=0.01` (about 10x the previous test rate) and
`--rate-scale` can raise it further below full rate. The older
`scripts/start_stage2_oneclick.sh` still starts all components together.
The NIC must have at least 8 combined queues: X-engine uses RX 0..3 and the
simulator uses TX 4..7. Its RSS indirection table must still target only RX
0..3, otherwise XDP passes simulator packets that arrive on 4..7.
If AF_XDP bind reports `Operation not supported` with the production zero-copy
configuration, use `--xdp-copy` for a functional low-rate validation run.
If the kernel rejects BPF/AF_XDP with `Operation not permitted`, run
`scripts/install_stage2_capabilities.sh` once on each node and set
`XENGINE_BIN=/usr/local/lib/xengine-stage2/xengine` and
`FENGINE_SIM_BIN=/usr/local/lib/xengine-stage2/fengine-sim` when launching.

This stage still does not authorize an XDP attach or full-rate traffic on the
management/NFS interface. See `reports/stage2_mpi_parallel_hdf5_monitor.md`.
