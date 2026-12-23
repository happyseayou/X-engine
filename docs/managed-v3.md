# Integer-spectrum candidate (managed v4)

The current recording entry point is the independent [mswriter Processor](mswriter.md).
This document describes the earlier node-local recording flow. Current receiver and
integration writes use managed v4. Consult `GET /api/managed/v4/capabilities` for the current outlet contract.


The new candidate uses `integration_spectra` as a decimal string (1..4294967295), default 8192. This is an exact IQ16/int64 bound, not a preferred-length list. The spectrum stride remains 4096 raw ticks at 320 MS/s and 8192 at 160 MS/s; the shared raw clock remains 320 MHz. Default duration is 104.8576 ms at 320 MS/s.

The managed API is `/api/managed/v4`. POST `integration` schedules an owner-fenced, idempotent change with `integration_spectra`, optional `expected_integration_revision` and optional `effective_frame`. Default scheduling selects the next complete window beyond queued GPU work. The receipt states the exact effective sample0; `status` distinguishes pending and applied revisions. IQ descriptors have no frozen integration grid. GPU segmentation assigns them to windows during serialized consumption. Short windows share a kernel launch; long windows retain device sums across batches.

Recordings inherit current scientific windows. `record/start` supports exact `start_sample0` and `end_sample0`; stop preserves an explicitly truncated tail. Output v2 preserves integer arrays, valid runs, requested/span frame counts, revision and closure reason. Commit thresholds are independent of science duration (one second or 64 MiB). Read-only v3 status aliases remain for reconciliation; v3 writes are retired. Historical v1 files retain their original interpretation.

`scripts/build_live_candidate.sh` creates an explicitly limited native live-trial package, with a short segmented GPU/CPU oracle and synthetic archive check. It does not confer capacity, soak or hardware scientific qualification. The complete Hub-owned deployment and live-handoff queue is `Center-HUB/scripts/deploy_integration.py`; it starts no archive recording.

The following sections document the previous v3 implementation and historical qualification.

# Current managed v3 node API

Current is a Hub-controlled node process, started by Processor Agent through
`xengine.service`. One process owns one CUDA device. It never sends requests to
Board Agent. The HTTP API binds loopback; the separate monitor proxies GET only.
Legacy control writes are retired. Deployment uses `scripts/install_current.sh`
after the current package passes its native qualification gates.

Every mutation carries `observation_id`, decimal-string `owner_generation`, and
unique `operation_id`. A durable intent precedes each effect. Responses are
`{operation_id, request_sha256, state, result}`. States are DONE, FAILED, UNKNOWN,
NOT_FOUND. The request hash is SHA256 of canonical serde_json serialization of
`{operation:<suffix>,body:<original-body>}`. An identical operation ID returns its
original receipt; a changed body is rejected. Pending intents after restart are
UNKNOWN and never replayed. Original-owner stop reconciles the local receiver;
startup never resumes acquisition. Requests are bounded at 32 MiB.

| Method /api/managed/v3/… | Additional body or result |
| --- | --- |
| POST prepare | `contract`, `approvals`, optional `evidence` |
| POST approve | complete historical approval prefix plus append; optional `evidence` |
| GET probing | `ready,stride,probe_sha256,evidence[]` |
| POST bind_grid | decimal `origin_sample0`, exact `probe_sha256` |
| POST record/start | `recording_id,duration_seconds,dump_ms,start_sample0,metadata` |
| POST record/stop | seal accepted complete base products; receiver continues |
| POST stop | stop RX, drain accepted packets, seal writer; preserve partial-base tail diagnosis |
| GET status | `state,running,writer_active,recording,origin_sample0,latest_sample0,missing_boards` |
| GET live | query `reference,target,bins` (at most 8 raw bins); latest 100 ms product |
| GET operations/{id} | durable receipt; UNKNOWN is never permission to replay |

States are IDLE, PROBING, RECEIVING, DRAINING, FAULT. Only IDLE with running=false
and writer_active=false is proof of idle. A process restart with an owned receiver
enters FAULT/reconciliation. Each writer records a separate `recording_id`.

## Frozen topology and semantic approval

`xengine_config::node::Contract` is authoritative: version 3; node/instance/owner;
1..256 selected ADC inputs; 1..32 boards; 1..16 distinct selected blocks; selected
block assignments across nodes; all 16 explicit endpoint routes per board.
Routes match board ID, block index, source IP/port and destination IP/port exactly.
Ports need not be consecutive; different boards/blocks may share a destination
port. All selected instances of one frequency block reach one node. Unselected
outputs remain enabled on F but never enter this node's assembler. Every input
maps a unique antenna/polarization to one board ADC. Node IDs are safe file IDs.

`data_origin` is hardware, simulator or replay, independent of `time_kind`
(relative, simulated, tai). The live service rejects replay, requires SPEC7/core3a,
and matches contract origin against its local configured origin. Current real
multi-board and measured TAI operation are closed until independent common-time
qualification exists; a caller-supplied boolean cannot qualify hardware. Simulator
relative common grids are permitted and remain marked simulator.

`science` must carry `interface`, numeric `gpu_device`, `receiver_session_id` and
Hub scientific provenance. The local interface and GPU must match configuration.
The actual CUDA name, UUID, PCI address and selected index are read in the compute
thread and saved as `science.compute`; offline CPU evidence explicitly differs.

RX has `min(boards * owned_blocks, rx_cpus.len() * rx_workers_per_cpu)` workers,
assigned round-robin to the configured `rx_cpus`. `rx_workers_per_cpu` defaults to
one and permits one through four. This can give each frequency route its own
packet socket while retaining an explicitly selected CPU set. The compute worker
uses `gpu_cpu`. Before opening the NIC, the configured CPU list must be unique,
disjoint from preparation/compute/writer and allowed by the host. Each worker applies `sched_setaffinity`, reads
back the actual singleton mask, and repeats the readback once per second. Any
failure or changed mask faults the receiver. `status.thread_affinity.threads`
maps `prepare`, `compute` and `rx-N` to `{tid,requested_cpu,actual_cpus,verified_at_unix_ms}`.
IDs and timestamps are decimal strings. These are last successful kernel
readbacks, not a claim that stopped threads are alive. Each recording stores a
snapshot inside `science.compute.thread_affinity`. Worker startup failures stop
and join the workers already created before returning a failed prepare receipt.

### Spark receive backend

The managed Spark preset selects `rx_backend: verbs_raw`. An omitted key selects
`packet_mmap`. Both builds require libibverbs development files. Raw mode needs
CAP_NET_RAW, sufficient locked memory, a single RDMA device per selected NIC,
port 1, and a CUDA device supporting mapped host memory. Startup failures are
reported to Hub without a backend change. Use a separate explicit managed
configuration to select packet sockets.

For F1 and F130 interleaved in block order 0–15, CPUs 5 and 6 handle even
blocks on F1 and F130 respectively. CPUs 7 and 8 handle odd blocks in that
order. CPU 15 prepares work and CPU 16 dispatches CUDA. Each RX worker
uses one completion queue per ingress and a RAW_PACKET QP per route with
8192 posted receives. Hardware matches IPv4 and UDP endpoints. Software
checks the board, block and approved SPEC7 headers.

Each route reserves `ring_slots` **physical packets**, plus 8192 posted
buffers, 4096 reorder reserves and 64 spare cells. The 8960-byte cell places
the first IQ byte at offset 768 for untagged Ethernet/IPv4/UDP. Each packet
contains 1, 2 or 4 logical spectra. A GPU-visible index table maps published
packet positions to cells. Reordering retains indices. The final logical
spectrum must retire before the receiver can post that cell again.
This path uses registered host memory shared by the NIC and GPU.

Check `receive_startup[].rx_backend`, `compute.raw_iq_oracle` and `verbs`
on the managed status API. The latter is keyed by board-block. Posted counts
track software replenishment, including the minimum after polling, and
cannot measure unseen completions. Compare physical port discard deltas,
sequence gaps and rolling coverage alongside queue counters. Kernel packet
socket counters apply only to `packet_mmap`. The following legacy packet
socket sizing and fanout details describe that backend.

The optional `service_cpus` list selects a shared pool for X HTTP, Tokio,
display and diagnostics. X checks the launch mask before narrowing the main
thread to this pool and creating the runtime. An empty list preserves the
inherited mask. On Spark the pool uses CPUs 0–4 and 10–14. The monitor and
Processor Agent have their own systemd affinity settings for the same pool.
Hub sets bgcal's CPU to 17. The Agent drop-in
[`spark-processor-affinity.conf`](../deploy/spark-processor-affinity.conf)
sets [mswriter](mswriter.md) storage to CPU 9, UDP to CPU 18 and MS to CPU 19.
CPUs 18 and 19 remain available to the OS. Check the node overview for measured
thread masks, including idle processors. A fixed mask alone provides no evidence
of active background correction or recording.

For the two-board half-band contract, both ports still receive all 16 SPEC
flows. The packet filters admit blocks 8–15 on each port. The 16 IQ rings
lock 16 GiB in total. Each packet socket uses 512 KiB TPACKET_V3 blocks in
a 512 MiB ring. Check IRQ affinity with `scripts/spark_spec_queues.py`.
With both boards stopped and X idle, `--apply-half-band DIR` restores the
small-core queue assignment and saves before/after evidence. The separate
[full-band layout](spark-full-band-20261214.md) documents the six-worker
profile, queue assignments, measured throughput and CPU headroom limits.

The SPARK preset runs CPU preparation and GPU consumption as separate workers,
linked by a bounded descriptor queue. CPU preparation reserves absolute ring
slots; only completed GPU consumption releases IQ for reuse. Batches contain up
to 4096 spectra and retain every model/validity/100 ms boundary. The default
131072-slot route rings cover ~1.68 s at 320 MS/s; eight prepared descriptors and
the configured `pipeline_lag_ms` allowance absorb scheduling jitter. Preparation waits
for each route's progress before using the explicit lateness bound to close
missing input. `status.compute.pipeline` reports actual batch sizes, per-stage
timings, queue occupancy and route high-water marks once per second. Synthetic
startup warmup is excluded. See [streaming design](streaming-runtime.md).

Each board approval contains receiver session/time mapping/anchor, time quality,
configuration CRC32, payload format, scale ID/mode/FFT shift, receiver segments and optional source
epoch/intervals. Every 64-bit identity/time is a decimal string. Segments specify
revision ID, segment ID and local `[reference_sample0,valid_until_sample0)`.
Source intervals independently specify model ID and local validity. Approval
extensions cannot change identity or rewrite historical prefixes. Actual model
effective time is observed and bounded by the approved interval.

PROBING records no scientific arrays. Startup packets not satisfying prior
approval and validity are counted as rejected, never used to create an approval.
Every board and owned selected block must provide two valid consecutive spectrum
times. Evidence freezes as `{board_id,block_index,first_sample0,second_sample0,
first_common_sample0,second_common_sample0,execution_identity}`. Hub compares all
nodes and explicitly binds a common congruent origin using each node's frozen
hash. Safe-route packets older than the bound origin are late diagnostics; future
unapproved identities fault. The 100 ms grid is relative to this bound origin.

## Continuous computation and recording

One GPU computation produces exact i64 sums/u64 counts at 100 ms. Live reads and
all recordings share those products. A separate bounded queue carries products
to one writer; overflow or disk failure faults the receiver, never drops science.

Each ingress creates packet sockets only for RX workers that own a route on
that ingress. An explicit ingress-local CBPF owner map preserves the global
(board, block) SPSC ring ownership. With two disjoint 100G board ingresses and
16 RX workers, this uses 16 useful sockets instead of 32 half-idle sockets;
each worker can service its active ingress directly. Startup admission and
kernel loss during declared science and bounded-ring overflow still stop capture.

After two approved consecutive spectra establish each route's probe, consumers
bulk-discard only packets earlier than the already declared common start. The
start, epoch and phase reference are never moved.
Kernel loss counters are sampled at most every 10 ms during receive and flushed
again when RX stops. Clean deltas do not acquire the shared status lock. A
sampling interval spanning the declared science start is conservatively charged
to science once a science frame has been observed; sampling never excuses a loss.
Excluded packet counts and kernel drop/freeze counters remain visible in
`receive_integrity`; they are
never reset by binding or recording. Kernel loss before a worker's first
observed declared-science frame is retained as pre-science transport evidence.
Loss after that frame still faults. A lost boundary packet must still be
detected by sequence/time and scientific valid counts; excluding transport
setup does not grant a missing sample or change file acceptance thresholds.

The grid can be bound while its declared origin is still in the future. The
first-product deadline includes the remaining raw-clock lead to that origin
plus three seconds; after the first product the original three-second progress
timeout applies. Stopped input still has a finite wall-clock deadline. Early
binding never moves the origin, drops approved future data or changes phase.

Kernel packet-ring mappings populate their CPU page tables during setup.
Before RX admission the mapped data plane runs one zero-validity CUDA warmup,
allocating its pinned output/staging buffers and loading its kernel without
reading or crediting payload. The real received-IQ integer oracle still runs.
Binding also allocates the live integration row before its future origin.

Coverage verification reconstructs expected counts and flags once per frequency
block and baseline, then compares every channel's full baseline vector. All
scalar cells remain checked; no table lookup is repeated for each of 256 bins.

CPU packet headers occupy their own contiguous array. The CUDA-visible ring
contains only page-aligned IQ slots; publication and reuse still use the same
SPSC Release/Acquire cursors, with reuse only after CUDA finishes. Managed startup
prefaults and explicitly locks the writable CPU header and IQ pages with
`mlock` on the compute thread. It registers IQ with CUDA, warms the device,
then checks every address range against `/proc/self/smaps` before RX admission.
The covering VMAs must have `lo` set and full `Rss` and `Locked` coverage.
Startup fails if the lock budget, CUDA registration or readback fails.
The service needs sufficient `LimitMEMLOCK` for IQ plus headers. Unmapping
the rings releases the locks. Registration by itself is insufficient evidence
on host-page-table GPUs. These allocations grant no execution approvals.

The managed status field `compute.host_pages` reports registration,
`iq_locked_bytes`, `iq_resident_bytes` and `header_locked_bytes` separately.
The former constant `iq_pinned_by_cuda` is retired. No IQ or virtual addresses
are included. Readback describes admission only.

Both fixed-time and integer-spectrum paths populate cumulative
`compute.pipeline.timing.gpu_ms` with wall time inside the synchronous CUDA
accumulation call, including submission and stream synchronization.
`integration_ms` covers host integration and metadata, including window readback
and publication, excluding that accumulation call. Subtract two readings
and divide by the difference in completed batches to estimate mean batch
latency. This metric includes device waits and cannot isolate kernel time.

`compute.diagnostics` updates about once per second on the managed node.
`last_batch` includes preparation work, time waiting for a ready batch,
the CUDA and host times, directly measured view-lock waits, inter-release
time and maximum route depth just before release. Preparation can overlap
device work, and waiting for a ready batch can include waiting for input.
Lock waits overlap their enclosing host stage. The first inter-release
interval is null. `latest_sample` reports route depths and deltas from
process, cgroup v2 and shared UVM bottom-half counters. Missing counters or
a change of UVM task produce null deltas. A UVM counter alone cannot identify
a specific device access or establish causality.

An independent worker receives bounded, nonblocking telemetry. During
science reception a rising peak depth above one quarter of a route ring,
or an increase in user ring drops, triggers an atomic snapshot under
`<data_root>/diagnostics/ring/<observation digest>/`. Each incident includes
up to 2048 prior batch entries and 32 system samples. Further triggers during
the next 30 seconds share the same incident. The worker atomically replaces
the initial snapshot with up to 4096 recent batches and 65 samples on
completion or shutdown. At most 32 incidents are written per receiver.
Check `latest_path`, `error`, and `telemetry_batches_missed` for evidence gaps.
A saturated telemetry channel only sheds diagnostic data.


100/200/500/1000 ms recordings merge exact sums/counts and valid-time provenance.
Multiple recordings reuse the live receiver and GPU allocation. A future record
start must be on the origin-relative base grid. No second continuous one-second
array is written. Events save approval constraints/evidence, binding evidence and
record start. Hub metadata snapshots and later approval evidence remain inside
the HDF5 file; approved-before-hardware evidence is not a hardware receipt.

Missing packets invalidate only affected baselines. Any recording coverage loss
latches FAIL while healthy baselines continue to its original deadline. A board
with no selected-packet progress for one second relative to the healthy common
watermark enters `missing_boards` and is quarantined for the receiver session;
returning packets are diagnostic only. One missing block alone does not quarantine
a board. No new recording starts on a degraded receiver. No advancing products
for three seconds, compute failure, transport queue failure or writer failure
faults the node so Hub can stop the complete observation. Closed frames are never
backfilled. Wall clock never supplies missing data-time samples.

The bounded assembly reorder window is 4096 spectra: 52.4288 ms at 320 MS/s,
104.8576 ms at 160 MS/s. It covers independent TPACKET_V3 batch delivery (1 MiB
blocks, 25 ms retirement timeout). This changes assembly latency, not validity
rules: late packets cannot repair a closed frame, strict-mode science-window kernel drops and queue overflow fault. In explicit
`packet_loss_policy: bounded_missing` mode they retain diagnostics and become
missing input, without overwriting GPU-owned IQ. Products retain actual counts
and original flags. A rolling 10 s per-frequency-block/baseline coverage alert
reports persistent losses above 1% while retaining healthy baselines; it is an
operational alert, not a scientific qualification threshold. Identity/grid
conflicts, GPU faults and a stalled writer remain fatal. Silence closes expired
windows as explicit missing data on the approved grid, never as valid zeros. Strict file acquisition results are unchanged; recording
status adds `operational_result` (including `COMPLETE_WITH_MISSING`).

## Validation boundary

Short offline tests cover 1 board/1 node (including one autocorrelation input),
1 board/4 nodes, 4 boards/1 node and 4 boards/32 inputs/4 nodes; arbitrary routes,
shared ports, source epochs, explicit probing/binding, missing baselines, repeated
recordings and UNKNOWN receipts. BPF instructions are checked against Ethernet
and IPv4 packet views without opening a NIC. CPU oracle tests are not CUDA or
100GbE qualification. Production throughput, NIC/fanout behavior, CUDA deployment
and disk-fault/soak qualification require separate evidence before qualification
claims are made. An explicitly attended run retains its original observation
identity and controller through completion.

## Node throughput and GPU memory backends

The current receiver uses one preallocated SPSC ring per owned (board, frequency
block). Kernel fanout uses that pair, independently of port numbers, so a 64-input
512-channel shard still has sixteen input streams. Current RX uses seven fixed
workers on performance CPUs; workers do not multiply with board count. Normal arrival allocates
no payload vectors. CPU processing validates headers and common data time; CUDA
reads the selected physical input lanes directly, without CPU IQ transposition.
A bounded GPU batch never crosses a 100 ms boundary. Slot maps, validity masks
and separate provenance runs retain model/quality boundaries inside a batch.
The 100 ms integration stays integer on the GPU. Only completed base products
reach the CPU, where saved packet contexts independently verify counts/flags.
Identical pending packets are compared and deduplicated; conflicting pending
duplicates fault without replacing the original. Packets older than the closed
route frontier are diagnostic only and cannot change emitted science. Their
combined counter is `receive_integrity.duplicates_or_late` (decimal string).
Strict RX reordering retains its 4096-spectrum/1 s horizon. Tolerant RX uses a
256-spectrum/25 ms bound to avoid allocating thousands of IQ objects after one
lost packet; CPU preparation independently retains its larger lateness allowance. Missing packets retain partial baseline
coverage; an unknown identity or changed time grid cannot become valid science.
Valid runs also retain `packet_correction_flags` in contract board order. These
are actual SPEC flags, separate from reduced input flags and effective counts.
The sealed file's strict zero-flag acquisition result is preserved. An external
science review may explicitly select `predicted_coarse_transitions_v1`: it must
independently reconstruct every permitted eight-frame PFB transition from the
approved integer delay coefficients, compare all frequency blocks and original
packet flags, and use only valid samples. Missing packets, unknown flags, extra
or suppressed windows fail that policy. This never rewrites a historical file
or transfers a calibration across receiver/source identities.

`gpu_memory_mode` selects a data backend, with identical managed API and files:

- `mapped`: SPARK/UMA. GPU reads mapped, preallocated receive buffers and writes
  persistent mapped result buffers. Synchronization precedes ring reuse and CPU
  result reads. This still includes the kernel-packet-buffer to user-ring copy;
  it does not claim GPUDirect RDMA or a zero-copy NIC path.
- `staged`: discrete GPU. Pinned host rings transfer payload batches with 2D DMA,
  including wrap, into reusable device buffers. Integrated results transfer to
  persistent pinned host buffers once per base interval.
- `auto`: CUDA device readback selects mapped memory for integrated or host-page-
  table devices, staged otherwise. Status and recording provenance save the
  selected mode, capability flags and actual GPU identity.

Build with `XENGINE_CURRENT_CONFIG=configs/current-spark.yaml` or
`XENGINE_CURRENT_CONFIG=configs/current-discrete.yaml` followed by
`scripts/build_current.sh`. Each package installs as the single current component;
CUDA compilation targets the build host's GPU by default; set
`XENGINE_CUDA_ARCHITECTURES` explicitly when compiling for another CUDA target.
there is no second receiver or automatic fallback. `writer_cpu` (default 19) is
validated separately from RX 2..17 and compute 18 before capture, then read back
in the writer. Change placement to fit the target host before qualification.

At 320 MS/s, full-port profiles are 8x4096, 32x1024, 64x512 and 128x256. They have
16 board/frequency streams and 1,250,000 SPEC datagrams/s. Correlation work grows
with `channels * inputs * (inputs + 1) / 2`, so equal ingress does not imply equal
compute demand. Format support through 256 inputs is not a throughput guarantee.
The existing routing quantum remains 256 channels per UDP endpoint.

Build gates include exact GPU/CPU checks for both memory backends and full-path
SPEC decode, reorder, ring reuse, CPU validation, GPU integration and HDF5 output.
The required full-path margin is 1.2x for 1x4096, 8x4096, 32x1024 and 64x512;
128x256 is measured explicitly as a capacity boundary. Each result identifies its
backend and hardware. Synthetic multi-board gates do not qualify real common
clock alignment or the physical 100G NIC. The current real multi-board time gate
remains enforced until independent synchronization evidence is implemented.

Memory design references: [NVIDIA SPARK CUDA porting guide](https://docs.nvidia.com/dgx/dgx-spark-porting-guide/latest/porting/cuda.html)
and [CUDA unified/system memory](https://docs.nvidia.com/cuda/cuda-programming-guide/02-basics/understanding-memory.html).

The current node-pipeline qualification contract is `xengine.node-pipeline-gate.v2`. It adds required 16-input / 4096-channel exact integer, count, recording and 1.2x offline full-path checks to the earlier five profiles. The installer rejects v1 evidence for this capacity scope; no wire, time or scientific-array contract changes.


Current direct-link qualification is two boards, 16 inputs, selected blocks
8–15 (2048 channels), 100/200/500/1000 ms scientific dumps and at most 300 seconds
per recording. Archive commits group up to 1000 ms without averaging those rows
away. Zero joint count implies MISSING and zero relative weight; a partial loss
retains the actual count and its reason. Window membership follows the approved
sample grid, with a bounded monotonic deadline for silence. Identity, grid, GPU
and stalled-writer failures remain fatal; low coverage is reported as an alert.
See [current qualification](../reports/stages/x_node_00_status.md).

## Independent signal display

Optional lossy `/api/monitor/v1/snapshot` feeds the separate 30 Hz display without
changing managed control or science products. See [realtime monitor](realtime-monitor.md)
for per-client selection, common-time F sampling, phase conventions and resource limits.

## SPEC7 quantization

`GET /api/managed/v4/capabilities` advertises `spec_quantization.bits` as
`[16, 8, 4]`. This is decoder support. Hub must independently check F hardware
readback and approve each board before starting a compressed stream. All
blocks on a board share the same format. The X process never configures F.

| I/Q bits per component | Approval payload_format | Product | Spectra | Header bytes | UDP payload with header | scale_mode |
|---|---|---|---|---|---|---|
| 16 | 0 (default) | 0xf101 | 1 | 256 | 8448 | original |
| 8 | 1 | 0xf102 | 2 | 384 | 8576 | 257 |
| 4 | 2 | 0xf103 | 4 | 640 | 8832 | 257 |

Each packet carries 8192 science bytes in time-major order. The 256-byte
base header is followed by one 128-byte descriptor per additional spectrum.
On a given endpoint the frame and sequence counters advance by 16 per packet.
Packet time advances by N times the spectrum stride (4096 or 8192 raw ticks).
RX reorders whole packets and publishes all N slots together. A missing packet
leaves N missing block samples. The integration boundary can fall inside a
packet. Each slot retains its model, source, validity and clipping state.
Live admission requires SPEC7. Historical SPEC6 captures remain decodable.

Every initial approval and subsequent delta for a compressed board must carry
`payload_format`, `scale_mode`, `scale_id` and `fft_shift` from hardware. For
example, IQ8 with ADC0..7 shifts 0..7 has `payload_format=1`,
`scale_mode=257`, `scale_id=1985229328`. Changing the format or any shift
requires a new observation. Status exposes approvals as `approved_spec_formats`.
The actual received scales travel in the [row provenance](node-output-contract.md).

Each route reserves `ring_slots` physical payload slots of 8192 bytes.
RX copies the science bytes unchanged into a slot. Out-of-order packets
may first wait in a bounded reorder buffer. Logical cursors count spectra.
On a board with N spectra per packet, a logical index k addresses packet
floor(k/N) and offset (k mod N) × (8192/N) bytes in that packet. This gives
N times the logical capacity with the same payload allocation. Metadata
memory grows with the number of spectra. Queue depths use physical packets.
A partial window release keeps the slot occupied until its final spectrum
is released after GPU completion.

CUDA reads native counts on both mapped and staged backends. The load into
shared memory sign-extends each component, with I in the low nibble for IQ4.
The integer products and sums use the original wire units. CPU decoding
remains available for sampled previews, startup verification and replay.
`compute.diagnostics.latest_sample.quant_clip_packets` counts published
spectrum slots with each ADC clip bit set per board and block, including preroll.
F hardware separately reports clipped complex sample counts. Clip bits
do not change correction validity or scale identity.

### Offline native Ring checks

Run the CPU lease test and the local CUDA comparison from the X-engine root.
The CUDA build needs a supported local GPU and the matching CUDA architecture.
These tests use synthetic data and do not open a receive interface.

```sh
cargo test --locked --offline -p xengine-live --no-default-features native_packet_survives_partial_release
cargo test --locked --offline -p xengine-live --features cuda native_ring_gpu_exact_oracle -- --ignored --test-threads=1
```

The GPU check exercises mixed IQ16/IQ8/IQ4 routes, a start inside a packet,
ring wrap, sparse slot maps and segmented windows on mapped and staged memory.
It compares every complex sum and joint valid count to an integer reference
for 16 and 64 inputs. Network throughput and CPU utilization require a separate
hardware run.
