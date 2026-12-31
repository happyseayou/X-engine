# Independent realtime signal display

`xengine-monitor` serves the read-only local signal display on port 8080. It
neither controls observations nor forwards science arrays through Center-HUB.
The display leaves the managed v3 control API, integration settings and
recording pipeline unchanged.

## Node overview

Open `/?view=overview` or press **3**. The monitor keeps up to 15 minutes of
one-second samples in memory. Select 1, 5 or 15 minutes, hover a chart to read
all four charts at the same time, or focus it and use the arrow keys. Pause
freezes the charts locally. CSV exports the selected samples. The live status
bar and writer state continue to update. A monitor restart or a change of node,
observation, owner generation or integration revision starts a new history.
Missing measurements appear as gaps or dashes.

`GET /api/monitor/v1/performance?seconds=60&after=0` returns the current
resource detail and samples strictly newer than the supplied Unix milliseconds.
Each browser requests only new samples while this tab is visible. History
uses the existing status and network cache and never polls the correlator
on behalf of an individual browser.

- CPU utilization uses per-core Linux tick differences excluding idle and
  I/O wait. The amber portion shows softirq time as a share of total ticks.
  Select a CPU to see its load and fixed thread counts. The monitor identifies
  Spark's Cortex-X925 and Cortex-A725 cores by ARM MIDR from sysfs. Unrecognized
  or unreadable IDs are grouped under unknown.
- The latest sample includes `cpu_topology`, `softirq_pct` and `affinity`.
  The monitor reads per-thread `Cpus_allowed_list` in the xengine,
  xengine-monitor and processor-agent systemd cgroups, including bgcal and
  mswriter. Single-CPU masks label the core. Multi-CPU masks list eligible
  cores separately. Bindings confer no exclusivity and can include idle threads.
  Missing service data is flagged. The existing X worker readback remains
  available if the xengine cgroup cannot be read.
- Memory uses MemAvailable and MemTotal. The GPU query uses a shared
  nvidia-smi sample about every three seconds. Unsupported readings stay empty.
- Write rate is based on sectors written to the block device containing
  `/var/lib/mswriter`. Free space is filesystem space available to the service.
  Other writers on that device contribute to the rate.
- OS interface rates include unselected blocks. X packet rate uses the
  consumed packet counter. Counter resets and long sampling gaps suppress rates.
- GPU batch mean uses the difference of cumulative synchronous GPU time
  divided by the difference of batch counts. Preparation, integration and
  release intervals sample the latest batch. They can overlap. The reference
  line is the full batch arrival time for the configured spectrum rate.
  Queue percentages use equal mapped IQ rings, inferred from verified locked
  bytes, route count and protocol payload length. Peak occupancy is the
  diagnostic interval peak. The high-water counter spans the observation.
  Full incident evidence stays on the node.

## Using the monitor

- The status bar distinguishes data age, browser redraws, and received product
  rate. The browser schedules at most 30 paints per second. Science updates
  follow completed integrations. Auto / high / low request caps are 5 / 10 / 2 Hz
  for X products and 10 / 30 / 2 Hz for F previews. The stream waits for
  browser credit. Slow clients skip products without building a backlog.
- Use **G** to focus a raw bin or find the nearest covered bin in contract MHz.
  **F** expands the chart, **Esc** restores the inspector, and **Space** freezes
  or resumes the local display. The spectrum cursor identifies grouped values.
  The focus inspector reports the single bin.
- In the science tab, use **选择基线** to select independent pairs by board
  relationship. **跨板** and **板内** use the catalog board IDs. Missing
  mappings are marked **板卡未知**. Click a matrix cell to select one pair,
  or Shift-click to toggle pairs across rows. A label **10 − 9** denotes
  phase of input 10 minus phase of input 9. The transposed cell reverses it.
  Phase trends follow the selection. Waterfalls page four pairs at a time
  from the same integration. F diagnostics retain their own input selection.
- Waterfalls use one equally spaced row per received product with the newest
  row at the bottom. The elapsed span and hover time use the original sample
  coordinates. Sequence jumps are visible on hover and can reflect display
  sampling. Gray cells have no measurement. Amber edge marks indicate a
  separation exceeding both 1.5 seconds and three integration periods.
  Use the receive counters to check for actual packet loss.
- Choose the row depth and lock the color scale when comparing levels. The
  ring retains at most 600 X rows or 1800 F rows. Changing just the focus
  bin preserves rows. A new catalog, source, template or frequency grid resets
  the affected history.
- **背景对照** compares the raw, template and residual vectors from a single
  bgcal snapshot. Toggle legend entries and hover to inspect values. The main
  inspector follows the selected source and can refer to a newer integration.
  Candidate inspection is explicitly labeled and does not enable a template.
- Node, board, writer and model panels present typed fields. Expand nested
  records on demand. Copying a diagnostic record serializes the original payload.

## Sources and timing

- X products are completed integer accumulations. The display computes
  `mean=sum/count` and leaves zero counts missing. Frequency groups combine
  integer sums and counts before computing phase. Groups never cross a SPEC
  block or frequency gap.
- F preview selects the first eight spectra of each 1/30-second interval on the
  explicitly bound common sample grid. It copies selected-board SPEC payloads
  into an 8 MiB preallocated packet pool. No science IQ slot is borrowed or
  retained by the display. Current previews use at most four boards across all
  subscriptions. Other inputs retain the configured science integrations. At most 512
  frequency samples are sent for quicklook, with the decimation declared.
- Only approved, correction-valid packets enter preview calculations. Cross
  products require matching common sample0 and homogeneous model/scale context.
  Preview coherence requires at least two common spectra. The short window is
  independent of the configured science integration.
- Board health is read from the existing resident watchdog cache. Cache timestamps
  are shown; unavailable or old cache data are not treated as live hardware reads.

Stored correlation is `Xi*conj(Xj)`, i<=j. Displayed phase is **target minus
reference**, with the canonical upper-triangle result conjugated when required.
Coherence of an X product is reported only when the cross and both auto terms
have identical accepted sample support, checked against valid runs and counts.
Wrapped phase is never offset to zero. Unwrapping restarts at gaps, flagged
samples and model/scale changes. Relative time differences use browser BigInt
before conversion to seconds. Power uses SPEC output units squared, not Jy or
dBFS. Signed FFT coordinates and contract frequencies do not claim absolute RF
calibration or scientific qualification.

## Isolation and budgets

The producer uses `try_send`, and keeps at most one queued plus one in-flight
immutable product. Each is a shared reference to an already completed integration.
The queue accepts all observation geometries. A full-band 32-input integration
has 4096 × 528 cells, or 57.75 MiB before provenance. The worker projects the
selected baseline before encoding a response. It has four 4 MiB reply caches,
a fixed 1024 packet pool, two short-window buckets and a four-request queue.
Slow displays skip products without blocking the producer.

All decoding, approval checks, derived arrays and serialization run in an
optional `SCHED_IDLE` worker, restricted to allowed CPUs excluding RX, preparation,
GPU submission and writer CPUs. Failure to establish this isolation disables the
worker. There is no display error path into the acquisition fault handler.
Pending route occupancy above one quarter of the science ring or four queued
prepared batches suspends the raw tap, sampled at existing one-second diagnostics.
Product and packet drops are counted separately. Once display leases expire
(three seconds), raw sampling and product publication stop and caches are cleared.

The independent monitor caps clients at four, uses bounded sequential upstream
reads, and disconnects websocket sends exceeding 100 ms. Each client has its own
selection. Hidden or frozen views do not accumulate browser history; retained
history has frame and byte limits (science 3000 / 48 MiB, F 1800 / 16 MiB).
The systemd unit sets CPUWeight=1, CPUQuota=100%, Nice=19 and MemoryMax=512M.
Site-specific service CPUAffinity can further restrict it to spare CPUs.
These mechanisms guarantee no waiting on a display consumer; actual resource
cost still requires native throughput/NIC measurement before deployment.

## Read-only interfaces

The loopback X endpoint `GET /api/monitor/v1/snapshot` accepts:
`slot=0..3`, `reference`, comma-separated `targets` (1..4), optional `bin`, and
inclusive raw-bin `from,to`. For science waterfalls, the optional `baselines`
query value encodes one to four [row, column] pairs as JSON, for example
`[[0,8],[9,10]]`. The display WebSocket takes the array directly. The
focused pair still controls the inspector. Each trace identifies both endpoints
as `reference` (row) and `target` (column). It returns `xengine.monitor.frame.v1`, with catalog,
science, fast, source ages and separate drop counters. No payload arrays are
built under the scientific view mutex. Invalid/busy/unavailable selections return
an error; callers may retry later without affecting the receiver. Old backends
return their existing unsupported response and the new display reports unavailable.

The monitor exposes:

| Endpoint | Meaning |
|---|---|
| GET `/api/monitor/v1/status` | Shared 1 Hz node status and cached board health |
| GET `/api/monitor/v1/catalog` | Current axes/capabilities, or status-derived inputs |
| GET `/api/monitor/v1/snapshot` | An active client's latest displayed snapshot; 503 if none |
| WS `/api/monitor/v1/stream` | Per-client selection and bounded binary UTF-8 JSON frames |

Send a JSON selection `{ "reference":0, "targets":"1,8", "bin":2048 }`
on websocket connection. The monitor assigns the slot itself. Text messages from
the server carry status or unavailable notices. Browser-origin checks protect
websocket entry; only display subscription fields are accepted. JSON uint64 time,
count and model identities are decimal strings. Derived display numbers are
floating-point; scientific integers remain in their existing archive.

## Offline UI regression

Build with `cargo build --locked -p xengine-monitor` and run
`node tests/waterfall_browser.cjs` with the test Playwright dependencies
available. The loopback fixture uses 16 simulated inputs, a 512-bin F preview
and deliberate sequence jumps. It checks both the default browser renderer
and forced Canvas2D, saves screenshots and reports observed rows per second
in `build/waterfall-browser/`. The measurement depends on the browser, binary
build and host load. It does not establish receiver throughput.

## Board cache bindings

Pass `--boards-config /absolute/path/to/monitor-boards.json` to the monitor.
The file is an explicit array of board bindings, for example:

```json
[{"board_id":7,"url":"http://BOARD-MANAGEMENT-HOST:8010","device_uid":"EXPECTED-DEVICE-UID"}]
```

Use the existing inventory's device UID. The monitor verifies GET `/api/v2/info`
then reads only GET `/api/v2/rfdc/calibration/monitor`. No redirects, discovery,
register-status fallback or hardware-locking GET is permitted. Missing bindings
remain unavailable. Node status collection runs independently from board cache
collection, whose concurrency is capped at two. Configure a local systemd
ExecStart override for bindings; do not change F, network addresses or Hub.

## Validation and installation

`bash scripts/validate_monitor.sh NEW_EVIDENCE_DIRECTORY` runs CPU-only Rust,
frontend model and real-monitor/fixture browser checks. It requires the existing
`tests/node_modules` Playwright installation and its browser. Screenshots and
machine-readable evidence remain in the selected build directory. These checks
never open the data NIC, write F hardware or contact Hub.

A new X binary is required for the preview producer. Before installation, run the
standard native build/GPU gates, then a Hub-owned real-link comparison with zero,
one and four display clients, including stalled/disconnected clients. Compare
integer products, receive losses, backlog, GPU latency, writer progress and
resource use at each previously qualified work point. Native gates alone do not
establish NIC noninterference. Any long qualification must be submitted as one
fail-stop continuation queue, handed back after healthy startup.

Install only while the Hub/Processor Agent has stopped and drained the receiver,
using the existing current-only installation procedure. Do not run a second
receiver or restart the old one. Later monitor-only updates use
`scripts/install_monitor.sh`; no observation or receiver restart is needed.
Failure keeps evidence and stops the failed component without rollback.

Design references: [MeerKAT SDP signal-display architecture](https://skaafrica.atlassian.net/wiki/spaces/ESDKB/pages/1333067787/Meerkat%2BSDP%2BCode%2BRepositories%2Band%2BTechnical%2BDocumentation),
[CASA plotms axes and vector averaging](https://casadocs.readthedocs.io/en/latest/api/tt/casaplotms.plotms.html).

## Background processing latency

The Hub background panel reads `compute_queue` from each bgcal processor.
The last 128 completed live rows contribute to the mean and P95 service time
and maximum queue wait. Service time includes visibility decode, engine lock
wait and row computation. It excludes wire reassembly, queue residence and
browser display. The sampled backlog is the number of pending messages at
row completion. The historical maximum of these samples can miss a shorter
burst. The capacity is four messages, shared by rows, model events and end
markers. A full queue still terminates that outlet and preserves its error.
A failed outlet does not release Hub ownership.

The full-band benchmark uses synthesized, encoded 8,000-spectrum windows.
Run `cargo test --release --locked -p bgcal full_band_8000 -- --ignored --nocapture`.
It computes all 120 cross-correlations over 2,048 bins, including a fractional
delay case. It tests the decoder and calibration on a single compute thread.
The source is synthetic. UDP, X correlation and GPU resource contention
require separate live checks.
