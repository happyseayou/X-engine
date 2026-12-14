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

The Python dependencies are used by `ms` and `both`. HDF5 uses the Rust archive library.

Use `--cpu N` or `MSWRITER_CPU=N` to pin the writer before it creates the
Tokio runtime. The command line takes precedence. The writer checks the
single-CPU mask at startup and fails if it cannot apply it. Its receive and
storage workers inherit that mask. Without either setting the writer inherits
its launcher's CPU mask. On Spark the Processor Agent passes
`MSWRITER_CPU=9` through its systemd environment. Changing X's `writer_cpu`
alone does not configure the independent writer.

### Updating a co-located Hub writer

Check the executable in the Hub process type before publication. The Spark installation runs `/opt/mswriter/current/bin/mswriter` as a Processor Agent child. Updating `/opt/xengine/current` alone leaves that child on its previous binary. Build with `scripts/build_bgcal.sh` and retain the SHA256 of the resulting `build/current/release.json` from the build log.

1. Seal any active recording, stop the observation through Hub and check that ownership, pending writes, publishers and the independent writer have drained.
2. Publish X through the usual current-only procedure. Once Hub has started the X service in IDLE, run `bash scripts/install_current_writer.sh "$EXPECTED_RELEASE_SHA256"` on Spark. This updates the independent executable and visibility contract in place and keeps the existing Python environment.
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

Source port 0 lets the OS select a port and X returns it in the manifest. Preserve the manifest as returned. For scientific HDF5 review, pass the frozen Hub evidence in `metadata.evidence_snapshot`. X attaches the bound grid, approval constraints, input and frequency assignments, and live model events. Operation lookup uses the original UUID and request digest. A missing or uncertain receipt leaves the original operation unresolved. Writers that restart with an active checkpoint report `RECONCILE_REQUIRED` and retain their files. The unique owner resolves that state explicitly.

## Visibility wire and archive semantics

X sends each visibility message immediately once it is ready. The same UDP
publisher serves bgcal and mswriter on local and remote links. The former
`rate_mbps` field has no effect. Size the link and receiver for the full
integration stream and for bursts at window boundaries. For example, 16 inputs
and 2,048 bins at 1,000 spectra per window (12.8 ms) require 4.87 Gbit/s
per outlet before metadata and headers.

Each datagram starts with the 104-byte header in the machine contract. Messages carry a single integration, a JSON event or a terminal marker. A product has channel-major, input-pair-minor arrays in the frozen node bin order. Raw complex sums are `Xi * conj(Xj)`; the manifest defines inputs, frequencies, selected blocks and the raw 320 MHz sample clock. The `xengine.valid-runs.v1` JSON carries integration revisions, quality and actual per-board model and source identities. Heartbeats declare the sender's next sequence. A gap, hash disagreement, reorder overflow, missing terminal marker or archive failure leaves the recording incomplete. Each outlet has a bounded queue and its own result, so the correlator and other outlets can continue. A row is limited to 120 MiB of fixed arrays with 8 MiB reserved for its provenance.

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

The Measurement Set groups input pairs by physical antenna, then by linear X/Y products. Its spectral windows each represent one contiguous F block. The complex mean uses actual per-cell counts. Flags remain conservative and weights are count-based relative weights for unflagged cells. The `XENGINE_*` columns and provenance subtable retain exact integer sums, joint counts, flags, sample ranges and validity runs. `TIME_CENTROID` is the weighted center of contributing spectrum intervals for the antenna pair and spectral window. `EXPOSURE` is the mean joint effective time across physically present correlator products.

UVW uses WGS84 and the frozen ENU antenna offsets, the row's ICRS phase center, and the computed time centroid. ERFA uses IAU 2006/2000A with `UT1−UTC=0` and zero polar motion. The file records these assumptions and the UTC source. The writer accepts the Hub's frozen, consistent system PPS mapping or a stated absolute model time anchor such as simulated UTC. It checks the contributing SPEC model tags when selecting FIELD. Relative-only time, a missing phase center, incompatible model identities and unsupported polarization labels require HDF5 or corrected observation metadata.

Hardware SPEC counters use `time_kind=relative` even when UTC is available. For a `system_pps` observation X validates the frozen `science.sky_time` mapping and its per-board offsets before receiving. The signed common sample anchor is `anchor_raw_sample0 - raw_sample0_offsets[board_id] - local_anchor_sample0 + common_anchor_sample0`. The writer checks that all boards describe the same UTC timeline within 1 ms. A synchronized system clock labels the external PPS seconds. Independent GPS traceability remains unassessed.

The node reports `sky_time_mapping_id` and the latest received `visibility_phase_center` to Hub. MS and dual-format recording require confirmed time and a phase center even with compensation off. The live monitor uses the observation's clock and array. It reports missing evidence and keeps offline examples separate. Changing the clock requires a new observation.

[Machine contract](../config/contracts/visibility-v1.json) · [Measurement Set v2](https://casa.nrao.edu/Memos/229.html) · [ERFA celestial-to-terrestrial transform](https://github.com/liberfa/erfa/blob/master/src/c2t06a.c)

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

In `bgcal.offline.v1`, `metadata_json` holds the input seal, template and validation hashes, mode and quality table. `sample_bounds` contains half-open sample intervals. The other arrays use channel-major, upper-triangular baseline order including diagonal cells. `real` and `imag` store the complex mean with orientation Xi × conj(Xj). `count` and `raw_flags` mirror the raw support. `quality` indexes `quality_codes`. AUTO_POWER preserves raw power. APPLIED requires the independent check and validated cell support. CANDIDATE remains exploratory. Unsupported cells are NaN. The Python review uses h5py and NumPy and can also inspect historical paired archives.
