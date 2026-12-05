# Bounded streaming X runtime

Target: one SPARK GPU, two boards, 16 inputs and 2048 selected channels (blocks 8–15). The user
accepts latency and small, explicitly represented losses. Existing common-PPS
proof, fixed raw-sample grid, independent board identities and integer products
remain authoritative. F code, firmware, clocks and MTS are unchanged.

```mermaid
flowchart LR
    NIC[Two data NICs] --> RX[Fixed RX workers: decode / bounded reorder]
    RX --> R[Prefaulted shared IQ and CPU header rings]
    R --> P[Dedicated CPU: approve / align / prepare batches]
    P --> Q[Bounded descriptor queue; payload stays in place]
    Q --> GPU[Dedicated GPU worker: correlate / accumulate]
    GPU --> W[Bounded writer queue and HDF5 worker]
```

The preparation cursor reserves absolute slots ahead of GPU consumption. Only
completed GPU work releases slots for RX reuse. A descriptor owns its exact
first-slot and release positions; neither producer nor preprocessing can reuse
in-flight IQ. Queue saturation applies bounded backpressure. Startup allocates
and touches memory before admission. Shutdown stops RX, drains prepared work,
then joins all workers. Faults preserve ownership until explicit reconciliation.

Production buffers cover seconds rather than fractions of a second, and GPU
batches may contain up to 4096 spectra (~52 ms at 320 MS/s). GPU batches split at 100 ms integration boundaries. Within a batch, exact
execution/validity runs remain separate provenance records. A per-spectrum
physical-slot map carries holes to CUDA (UINT32_MAX means no input), so a loss
burst cannot fragment one large batch into thousands of tiny GPU launches.
Both mapped and staged backends retain exact masked sums and joint counts.
The GPU and CPU preparation execute concurrently; recording is independent.

Readiness uses each route's progress with a bounded lateness allowance, rather
than closing slow routes from the fastest route alone. Identical duplicates are
deduplicated. Ordinary loss and closed-window lateness never shift sample time.
Only jointly valid inputs contribute to a baseline's sum and count; missing
inputs preserve MISSING flags and precise provenance. RX-ring overflow can be
counted as dropped input in tolerant mode, but never overwrite in-flight IQ.

Strict acquisition results remain strict. Operational completion and missing-data
coverage are reported separately; tolerant operation cannot relabel a strict
archive FAIL as PASS. Rolling per-frequency-block/baseline coverage alerts expose
persistent degradation without discarding healthy baselines. Identity conflicts, bad grids, invalid approvals,
unbounded stalls, GPU faults and writer failures remain fatal.

Validation: ownership/wraparound and bounded-queue tests; missing/late/bursty
input and model-boundary negative controls; exact count/flag/sum references;
native CUDA and production streaming throughput; selected eight-frequency-block real
input, file review, raw cross-board tone phase and unchanged MTS identities;
then bounded continuous 300-second validation. Data remain on Spark. A stopped prior queue is never
resumed implicitly; new queues have new identities and fail-stop independently.

Record dumps support 100, 200, 500 and 1000 ms. Exact base sums, joint counts
and time provenance merge without renormalizing missing input. A conservative
monotonic deadline anchored to observed hardware progress closes silent windows
after the declared lateness allowance; it never assigns a new sample0 to IQ.
Zero-count cells retain MISSING flags and have zero relative statistical weight.
The standalone 32×1024 and 64×512 packet paths must achieve at least 1.5×
realtime before publication; this is offline capacity evidence, not real multi-board qualification.

Archive durability is explicit as `science.archive_commit_ms=1000`; scientific
100/200/500/1000 ms rows retain their original sums, counts, flags and hashes.
Each batch flushes science/hash data before publishing its commit entries.
Normal close commits a short tail; physical power-loss behavior is unqualified.
SHA-256 uses runtime-dispatched CPU instructions with identical canonical bytes.
100 ms rows borrow immutable products without copying arrays merely to reindex.
A full writer queue applies bounded backpressure; a stalled writer remains fatal.
The complete capacity gate uses five seconds of input and includes full drain.
