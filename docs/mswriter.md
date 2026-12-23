# Independent X visibility recording

`xengine` publishes exact integrations to `vis_out`. The independent `mswriter` Processor binds `vis_in` to a selected UDP data address and records one X node per instance. Direct UDP works between processes on one host and across the data network. The Hub exchanges control messages and evidence over the control network.

| Processor | Data port | Managed control |
| --- | --- | --- |
| X | `vis_out`, one destination per outlet, up to four | `127.0.0.1:50053/api/managed/v4` |
| mswriter | `vis_in`, one X node per recording | `127.0.0.1:50073/api/mswriter/v1` |

The Processor Agent can call the local managed endpoints. An optional `--status-listen` publishes GET `/api/status` on the control interface. The writer uses a separate output root, a root lock, and its own operation receipts. The current X managed v4 `record/start` and `record/stop` paths return HTTP 410 with `RECORDING_MOVED_TO_MSWRITER`. A release using the split recording contract requires the matching Hub and Agent callers.

The Hub pipeline canvas shows the writer process state separately from its recording state, received/written integration counts and sealed file paths. A writer process may stay `RUNNING` after a recording is `SEALED`. The X monitor reads the same observation-scoped Hub metadata through GET `/api/monitor/v1/recording`; X's legacy `writer_active` and `recording` fields describe its retired embedded writer and cannot report independent mswriter activity. The monitor checks receiver, recording and stream identities, omits large manifests and reports unavailable status separately from an idle writer. This display path issues only GET requests and does not query Board hardware or control the writer.

## Build and local use

```sh
cargo build --locked -p mswriter
python3 -m venv /tmp/mswriter-python
/tmp/mswriter-python/bin/pip install -r apps/mswriter/python/requirements.txt
target/debug/mswriter --data-bind 127.0.0.1:51000 --root /tmp/mswriter-example \
  --python /tmp/mswriter-python/bin/python
```

Install the pinned Python requirements for all formats with UVW. The writer prepares one Python worker per recording and reuses it at start. Rust writes HDF5 directly. In HDF5-only mode the worker receives metadata only. Dual output uses the same UVW array for both products.

Use `--cpu N` or `MSWRITER_CPU=N` to pin the writer before it creates the
Tokio runtime. The command line takes precedence. The writer checks the
single-CPU mask at startup and fails if it cannot apply it. Workers inherit this mask unless explicitly assigned. The Spark Processor
Agent sets `MSWRITER_CPU=9` for Rust storage, `MSWRITER_RX_CPU=18` for UDP
reassembly and feedback, and `MSWRITER_MS_CPU=19` for the Python worker.
The corresponding worker overrides are `--rx-cpu` and `--ms-cpu`.
In dual mode the worker returns UVW before writing MS columns so the Rust
writer can append HDF5 concurrently. A second response confirms MS commit.
Both backends must succeed before the recorded window count advances.
Changing X's `writer_cpu` alone does not configure the independent writer.

### Updating a co-located Hub writer

Check the executable in the Hub process type before publication. The Spark installation runs `/opt/mswriter/current/bin/mswriter` as a Processor Agent child. Updating `/opt/xengine/current` alone leaves that child on its previous binary. Build with `scripts/build_bgcal.sh` and retain the SHA256 of the resulting `build/current/release.json` from the build log.

1. Seal any active recording, stop the observation through Hub and check that ownership, pending writes, publishers and the independent writer have drained.
2. Publish X through the usual current-only procedure. Once Hub has started the X service in IDLE, run `bash scripts/install_current_writer.sh "$EXPECTED_RELEASE_SHA256"` on Spark. First provision the pinned requirements in the build test interpreter and in `/opt/mswriter/current/python`. Run `bash scripts/install_current_writer.sh --check-python` before publishing. The installer checks the existing environment and leaves it in place.
3. Start a new observation through Hub. Compare `sudo sha256sum /proc/$(pgrep -x mswriter)/exe /opt/xengine/current/bin/mswriter` on this single-writer host. Check a sealed HDF5 file for ordered `before_row` positions and verify offline replay before accepting the installation. Preserve older files as recorded. Do not synthesize missing positions from request times.

A topology edge connects `spark-01.vis_out` to `writer-01.vis_in`. For a two-host example, allocate `192.0.2.10:51001` on the X data interface and `192.0.2.20:51000` on the writer interface. Use the installed data addresses at run time. The writer binds its destination before X begins publishing. With 1500-byte MTU, set `fragment_bytes` to 1200. The default of 8192 requires a path MTU of at least 8324 for these IPv4 datagrams.

## Control sequence

All writes use lowercase non-nil UUIDs for the member operation, stream and recording. Each envelope carries `stream_id`, `recording_id`, `observation_id`, `receiver_session_id`, `owner_id` and the decimal string `owner_generation`. `owner_id` is the current X observation ID, matching the workbench receiver owner. Later requests also carry the manifest checksum.

1. After X binds the observation grid, read X status and reserve a future `start_sample0` and `end_sample0` on that grid. POST X `outputs/prepare` with the envelope and the fields below. The response supplies `result.manifest` and `result.manifest_sha256`. Allow lead time for the writer to open the requested formats and for both replies.
2. POST writer `prepare` with the envelope, returned manifest, its checksum and `format` set to `ms`, `hdf5` or `both`. The writer returns `PREPARED` after binding the data socket. POST writer `record/start` with the envelope and manifest checksum to open files and enter `RECORDING`.
3. POST X `outputs/start` with the envelope and checksum. X checks that the manifest start is still ahead of the processed and received frontiers. Its TX status tracks local transmission.
4. For an early stop, choose a shared future `end_sample0`. POST X `outputs/stop` and writer `record/stop` with the same end and envelope. The writer validates the end against X's terminal message, drains, and publishes final files. The original end works without an explicit stop. To cancel a prepared X outlet, send `outputs/stop` before it starts. An explicit `abort: true` releases a prepared or reconciled writer and preserves any partial files.

Fields specific to X `outputs/prepare` are shown below. Sample values illustrate a 4096-tick grid with origin 7512.

```json
{
  "source": "192.0.2.10:51001",
  "destination": "192.0.2.20:51000",
  "fragment_bytes": 8192,
  "start_sample0": "33561944",
  "end_sample0": "67116376",
  "metadata": {}
}
```

Source port 0 lets the OS select a port and X returns it in the manifest. Preserve the manifest as returned. For scientific HDF5 review, pass the frozen Hub evidence in `metadata.evidence_snapshot`. X attaches the bound grid, approval constraints, input and frequency assignments, and live model events. Operation lookup uses the original UUID and request digest. A missing or uncertain receipt leaves the original operation unresolved. A fresh writer starts IDLE and never reads or writes recording.json. Only a new prepare can acquire a stream. Historical operation receipts remain queryable by UUID. Interrupted files stay partial and the owner must reconcile the prior recording separately. An IDLE response never proves a seal.

## Visibility wire and archive semantics

X sends each visibility message immediately once it is ready. The same UDP
publisher serves bgcal and mswriter on local and remote links. The former
`rate_mbps` field has no effect. Size the link and receiver for the full
integration stream and for bursts at window boundaries. For example, 16 inputs
and 2,048 bins at 1,000 spectra per window (12.8 ms) require 4.87 Gbit/s
per outlet before metadata and headers.

Each datagram starts with the 104-byte header in the machine contract. Messages carry a single integration, a JSON event or a terminal marker. A product has channel-major, input-pair-minor arrays in the frozen node bin order. Raw complex sums are `Xi * conj(Xj)`; the manifest defines inputs, frequencies, selected blocks and the raw 320 MHz sample clock. The `xengine.valid-runs.v1` JSON carries integration revisions, quality and actual per-board model and source identities. Heartbeats declare the sender's next sequence. The receiver requests missing fragments or a complete replacement after a checksum failure. Sealing requires a verified terminal marker and a contiguous sequence of products or explicit missing windows. Each outlet has a bounded queue and its own result, so the correlator and other outlets can continue. A row is limited to 120 MiB of fixed arrays with 8 MiB reserved for its provenance.

### Visibility delivery

Existing pipeline ports continue to use the logical type `xengine.visibility.v1`.
Both peers must advertise `wire_schema=xengine.visibility.v2`. The manifest binds
the stream, endpoints, observation, receiver session and consumer role. Allow UDP
in both directions on the same pair of ports. Default fragment payloads are
8192 bytes on a single IP and 1200 bytes between IPs. Keep 104 bytes of application
header and 28 bytes of UDP/IPv4 overhead in the path MTU budget.

* X assigns one sequence to each product, model event and end record. XR02
  feedback acknowledges the next expected sequence, with optional missing
  fragment indices. X retains unacknowledged event bodies and exact row
  descriptors on a temporary file. A process restart still requires explicit
  reconciliation. Temporary files do not provide restart recovery.
* mswriter first requests repair after 20 ms, backing off to 250 ms. X caches
  unacknowledged science payloads for up to 10 seconds. Admission estimates
  the aggregate footprint against 16 GiB, including a 64 KiB metadata allowance
  per row. Large provenance or sustained producer saturation can cause earlier
  loss. The receiver spills completed out-of-order messages to temporary
  storage above 64 MiB. Keep space available in TMPDIR.
* A missing row beyond retention uses X's original bounds, dump, revision and
  phase center. HDF5 records `xengine.transport-missing.v1` provenance, flag
  bit 30, zero counts and zero sums. MS uses the midpoint UVW, zero exposure
  and weights, FLAG, FLAG_ROW and a separate TRANSPORT_MISSING category.
  These rows fail acquisition and transport grading even when archive integrity
  passes. Fixed spur flags remain independent. Offline subtraction skips them.
* bgcal waits 250 ms for reordering and requests only a descriptor for a missing
  integration. A gap intersecting A, B or C fails that training attempt. The
  operator can arm a new template on the same stream. While active, a gap hides
  the preview until fresh data arrive, preserving the frozen template. Hardware
  epoch checks and F-to-X valid sample rules continue to apply.
* The receiver waits through a network outage while both processes remain
  alive. X stops producing at the scheduled or manual boundary. If the end
  record cannot reach the writer the file remains unsealed until repair or
  explicit reconciliation. Receiver ACKs indicate message verification only.
  Check the writer outcome for durable recording status.

### Product names

The Hub recording form accepts an optional file name. The equivalent
`record_start` field is `file_name`. A request with `"file_name":"双板 01"`
and `"format":"both"` produces `双板 01.h5` and `双板 01.ms` in
`<root>/observations/<recording_id>/`. Without a name, the stem is the node ID.
The UUID directory and scientific node identity do not change. Read the actual
paths from the writer's sealed `files` list.

Hub accepts a matching product suffix and sends a normalized stem in
`contract.science.metadata.file_name` only to a writer advertising
`custom_file_name`. This value is covered by the manifest hash. Stems must fit
in 160 UTF-8 bytes and contain only letters, numbers, spaces, periods, underscores
or hyphens. No leading or trailing dots or whitespace, path components or product
suffixes are allowed. A conflicting existing product or partial blocks preparation.

HDF5 uses the existing integer-spectrum v2 writer and seal. `xengine --review-node FILE` checks a completed file. `--review-node-committed` reads a partial file's verified prefix. MS uses a sibling `<stem>.ms` directory. An interrupted recording leaves `.partial` paths and reports the status of each product independently. A request for both formats completes when both products seal. Acquisition flags, transfer and archive integrity, offline review, and scientific qualification retain their own status.

The Measurement Set groups input pairs by physical antenna, then by linear X/Y products. Its spectral windows each represent one contiguous F block. The complex mean uses actual per-cell counts. The quality policy below selects usable cells and assigns count-based relative weights. The `XENGINE_*` columns and provenance subtable retain exact integer sums, joint counts, flags, sample ranges and validity runs. `TIME_CENTROID` is the weighted center of contributing spectrum intervals for the antenna pair and spectral window. `EXPOSURE` is the mean joint effective time across physically present correlator products.

### Acquisition quality

The HDF5 result and MS recording result share `quality` (schema `xengine.acquisition-quality.v1`). The ordered model history starts with `science.metadata.receiver_models`. Only completed receiver loads for this observation can extend it. Archive review applies those events at `before_row`, verifies the saved summary and returns the original `acquisition_result` alongside `reassessed_acquisition_result`. Historical products keep their original flags and verdicts.

A protected interval requires packet correction flags exactly 2, matching board, session, time mapping, CRC, model revision, segment and validity bounds. The firmware rounds Q48 to Q16 and then to integer samples, with ties away from zero. A single-sample step must explain the eight PFB spectra ending at that step. Short intervals qualify only when clipped by the integration boundary. Missing or ambiguous evidence for INVALID stays a hard failure. A transition requiring extrapolation beyond the identified segment is conservatively rejected.

The denominator is the actual time span of each integration, including a shortened final window. `science.metadata.min_valid_percent` is an optional integer from 1 through 100, default 95. The writer checks the threshold for each block and input pair. MS keeps the raw flags and counts. An accepted cell gets its actual joint count as WEIGHT_SPECTRUM, with WEIGHT averaged over channels. Rejected cells receive zero weight and FLAG. FLAG_ROW requires all cells in the row to be rejected.

| quality.grade | Condition, highest severity first |
| --- | --- |
| FAIL | Unexplained invalidity or unclassified flags |
| DEGRADED | At least one block and input pair below threshold |
| WARN | Missing samples, all pairs still above or at threshold |
| PASS | Full support or only confirmed protection within tolerance |

The legacy acquisition field stays strict for missing data and returns FAIL for WARN, DEGRADED and FAIL. A complete PASS returns PASS. Clean early stops retain ABORTED. File integrity and scientific qualification remain separate. Counts in the summary use one spectrum per block and input pair, including autocorrelations. Each loss contributes once, in priority order of unexpected invalidity, missing support, then guard loss. A missing count alone does not identify the transport fault or the number of dropped datagrams.

### UVW coordinates

For each distinct joint time centroid the worker transforms the ICRS target and the two meridian points one arcminute north and south to vacuum AltAz at the WGS84 site. The target ENU vector defines W. U is the normalized cross product of the north-minus-south difference with W. V is W cross U. Each vector projects the ENU baseline ANTENNA2 minus ANTENNA1 in metres. For fixed Az/El the declared horizon vector defines W exactly. The inverse ICRS transform supplies the tangent at the centroid and FIELD at the interval midpoint. At a celestial pole the declared RA defines the tangent. An empty baseline uses the interval midpoint and retains its invalid visibility flags.

Astropy uses the packaged IERS-A and leap-second files offline. UT1 or polar motion outside table coverage fails the request. The MS keyword `XENGINE_UVW_INFO` and HDF5 event `uvw_model` record model, file hashes, versions, clock source, ordered antenna names and block IDs. The MS keyword `XENGINE_IERS_PREDICTION_USED` summarizes the projected rows at seal. HDF5 records `uvw_iers_prediction` per integration. The geometric check is W = c times (advance2 minus advance1) at the same evaluation time, before instrumental and manual adjustments.

HDF5 `/visibility/uvw_m` is float64, indexed by integration, block in MS spectral-window order, physical antenna pair in upper triangular order including the diagonal, then U, V, W. Use the event's antenna and block lists. The visibility input-pair axis can have a different order and multiplicity. The per-row `uvw_sha256` covers the little-endian UVW bytes in C order and participates in the existing provenance checksum. Review accepts older archives without this extension. Relative time without an absolute anchor, missing geometry or an absent phase center leaves HDF5 with a `uvw_unavailable` event and no UVW dataset. MS requires all three. Invalid declared mappings or inconsistent contributing model tags fail recording with UVW.

Hardware SPEC counters use `time_kind=relative` even when UTC is available. For a `system_pps` observation X validates the frozen `science.sky_time` mapping and its per-board offsets before receiving. The signed common sample anchor is `anchor_raw_sample0 - raw_sample0_offsets[board_id] - local_anchor_sample0 + common_anchor_sample0`. The writer checks that all boards describe the same UTC timeline within 1 ms. A synchronized system clock labels the external PPS seconds. Independent GPS traceability remains unassessed.

The node reports `sky_time_mapping_id` and the latest received `visibility_phase_center` to Hub. MS and dual-format recording require confirmed time and a phase center even with compensation off. The live monitor uses the observation's clock and array. It reports missing evidence and keeps offline examples separate. Changing the clock requires a new observation.

[Machine contract](../config/contracts/visibility-v1.json) · [Measurement Set v2](https://casa.nrao.edu/Memos/229.html) · [Astropy Earth orientation](https://docs.astropy.org/en/stable/utils/iers.html)

## Offline verification

```sh
MSWRITER_TEST_PYTHON=/tmp/mswriter-python/bin/python cargo test --locked -p mswriter
cargo test --locked -p xengine-live -p xengine-output --no-default-features
```

The tests exercise the real outlet and an independent local writer process.
The short capacity case uses eight synthetic 16-input × 2048-channel windows with a 105 ms producer interval and includes sealing. Run it with the same test interpreter and `cargo test --locked -p mswriter --test loopback fx_sized_loopback_capacity -- --ignored --nocapture`. The Measurement Set test opens the finished tables through casacore. Run the instrument and storage qualification separately on the intended hardware.

To check the UDP transport alone, run the following on a host with a 16 MiB
UDP receive buffer. The test feeds the managed X outlet 64 synthetic windows
at 12.8 ms intervals, verifies all rows and the terminal message, and reports
payload throughput including startup and drain. It excludes background fitting,
GPU correlation and storage.

```sh
cargo test --locked --release -p xengine-live --no-default-features --lib full_band_1000_spectra_loopback -- --ignored --nocapture
```

## Raw recording and optional offline background subtraction

The X writer subscribes directly to raw visibilities. The optional bgcal outlet handles training, an independent holdout and monitor preview. It receives no raw recording commands. Policy version 2 treats `retrain_after_seconds` as a reminder measured from the end of training. Zero disables reminders. Age alone never invalidates a template. A simulated RF position in a receipt records operator intent only.

A node HDF5 contract contains `science.metadata.calibration` (`centerhub.calibration.v1`) and a bounded snapshot of loaded receiver models. Each subsequent confirmed `model_loaded` event includes a decimal `before_row` index. Each integration retains the phase center from the load evidence and the actual packet contexts in `valid_runs`. A sealed file uses the recording UUID in `contract.observation_id` and the parent observation in `science.receiver_observation_id`. The actual end comes from `observation/result`, including an early stop. Each reference captures the original template and validation hashes even when a later training run replaces the live selection.

Run the following on the receiver. Supply the actual raw HDF5 path and bgcal root. These commands have no live control connection.

```sh
bgcal bundle --raw "$RAW" --root "$BGCAL_ROOT" --output ./night
bgcal offline --raw "$RAW" --root ./night --output ./corrected.h5
python3 scripts/review_background_recording.py "$RAW" ./corrected.h5
```

The bundle accepts repeated `--raw` for one receiver observation and node. It verifies raw seals and includes the corresponding template and holdout JSON files. An explicit `--template-id` adds another template such as a post-run reference. Raw files are hard-linked by default. Use `--copy-raw` across filesystems and keep the inputs immutable. `observation.json` is published last. `targets.jsonl` lists half-open intervals by recording, actual revisions per board, the loaded phase center and the comparison result. MATCHED only describes packet revision consistency. Missing bound templates are reported in `missing_templates` so the raw timeline can still be exported. Digest mismatches fail review. Physical pointing and scientific qualification remain unassessed.

Offline replay defaults to the bound template. An explicit `--template-id` selects another compatible reference with a disjoint training and validation window. The template must match the receiver identity, node, clock, frequency and input axes, and actual packet epochs. A failed or inspection-only holdout requires `--accept-candidate`. Missing model coverage and unmeasured states remain excluded. Never overwrite raw input or reuse a partial output name. MS-only recordings lack the required HDF5 provenance.

In `bgcal.offline.v1`, `metadata_json` holds the input seal, template and validation hashes, mode and quality table. `sample_bounds` contains half-open sample intervals. The other arrays use channel-major, upper-triangular baseline order including diagonal cells. `real` and `imag` store the complex mean with orientation Xi × conj(Xj). `count` and `raw_flags` mirror the raw support. `quality` indexes `quality_codes`. AUTO_POWER preserves raw power. APPLIED requires the independent check and validated cell support. CANDIDATE remains exploratory. Valid samples without a confirmed correction retain their raw mean. Invalid acquisition support remains NaN. The Python review uses h5py and NumPy and can also inspect historical paired archives.

### Recording-local calibration

The recording directory contains the selected raw products and a final manifest.json. When a template is bound, background/ holds template.json, validation.json, components.json, training_summary.json and fixed_spurs.json. Use the recording directory as the offline --root. Only v4 delay-envelope templates are accepted. Component delays follow Xi times conjugate Xj. C selects components without fitting. Its first scored sample is reported because A/B fitting runs asynchronously.

The static HDF5 axes/science_flags dataset follows the raw bin and baseline axes. Bit 0 marks confirmed fixed spurs. Acquisition flags and sums are unchanged. The MS FIXED_SPUR category contributes to FLAG, FLAG_ROW, WEIGHT_SPECTRUM, WEIGHT and SIGMA.
