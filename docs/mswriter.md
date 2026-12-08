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
  "rate_mbps": 2000,
  "start_sample0": "33561944",
  "end_sample0": "67116376",
  "metadata": {}
}
```

Source port 0 lets the OS select a port and X returns it in the manifest. Preserve the manifest as returned. For scientific HDF5 review, pass the frozen Hub evidence in `metadata.evidence_snapshot`. X attaches the bound grid, approval constraints, input and frequency assignments, and live model events. Operation lookup uses the original UUID and request digest. A missing or uncertain receipt leaves the original operation unresolved. Writers that restart with an active checkpoint report `RECONCILE_REQUIRED` and retain their files. The unique owner resolves that state explicitly.

## Visibility wire and archive semantics

Each datagram starts with the 104-byte header in the machine contract. Messages carry a single integration, a JSON event or a terminal marker. A product has channel-major, input-pair-minor arrays in the frozen node bin order. Raw complex sums are `Xi * conj(Xj)`; the manifest defines inputs, frequencies, selected blocks and the raw 320 MHz sample clock. The `xengine.valid-runs.v1` JSON carries integration revisions, quality and actual per-board model and source identities. Heartbeats declare the sender's next sequence. A gap, hash disagreement, reorder overflow, missing terminal marker or archive failure leaves the recording incomplete. Each outlet has a bounded queue and its own result, so the correlator and other outlets can continue. A row is limited to 120 MiB of fixed arrays with 8 MiB reserved for its provenance.

HDF5 keeps `<root>/observations/<recording_id>/<node_id>.h5` and uses the existing integer-spectrum v2 writer and seal. `xengine --review-node FILE` checks a completed file. `--review-node-committed` reads a partial file's verified prefix. MS uses a sibling `<node_id>.ms` directory. An interrupted recording leaves `.partial` paths and reports the status of each product independently. A request for both formats completes when both products seal. Acquisition flags, transfer and archive integrity, offline review, and scientific qualification retain their own status.

The Measurement Set groups input pairs by physical antenna, then by linear X/Y products. Its spectral windows each represent one contiguous F block. The complex mean uses actual per-cell counts. Flags remain conservative and weights are count-based relative weights for unflagged cells. The `XENGINE_*` columns and provenance subtable retain exact integer sums, joint counts, flags, sample ranges and validity runs. `TIME_CENTROID` is the weighted center of contributing spectrum intervals for the antenna pair and spectral window. `EXPOSURE` is the mean joint effective time across physically present correlator products.

UVW uses WGS84 and the frozen ENU antenna offsets, the row's ICRS phase center, and the computed time centroid. ERFA uses IAU 2006/2000A with `UT1−UTC=0` and zero polar motion. The file records these assumptions and the UTC source. The writer accepts the Hub's frozen, consistent system PPS mapping or a stated absolute model time anchor such as simulated UTC. It checks the contributing SPEC model tags when selecting FIELD. Relative-only time, a missing phase center, incompatible model identities and unsupported polarization labels require HDF5 or corrected observation metadata.

[Machine contract](../config/contracts/visibility-v1.json) · [Measurement Set v2](https://casa.nrao.edu/Memos/229.html) · [ERFA celestial-to-terrestrial transform](https://github.com/liberfa/erfa/blob/master/src/c2t06a.c)

## Offline verification

```sh
MSWRITER_TEST_PYTHON=/tmp/mswriter-python/bin/python cargo test --locked -p mswriter
cargo test --locked -p xengine-live -p xengine-output --no-default-features
```

The tests exercise the real outlet and an independent local writer process.
The short capacity case uses eight synthetic 16-input × 2048-channel windows and includes pacing and sealing. Run it with the same test interpreter and `cargo test --locked -p mswriter --test loopback fx_sized_loopback_capacity -- --ignored --nocapture`. The Measurement Set test opens the finished tables through casacore. Run the instrument and storage qualification separately on the intended hardware.
