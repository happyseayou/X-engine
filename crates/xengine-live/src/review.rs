//! Independent readback of committed native integer products and 1 s merges.
use anyhow::{bail, Context, Result};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{fs, io::BufRead, path::Path};
pub fn run(root: &Path) -> Result<Value> {
    let result: Value = serde_json::from_slice(&fs::read(root.join("result.json"))?)?;
    if root.join("data-cleanup.json").exists() {
        bail!("original scientific data was explicitly removed; retained reports are not replayable data")
    }
    if result["complete"] != true || result["sealed"] != true {
        bail!("experiment did not complete: {result}")
    }
    let metadata_manifest: serde_json::Map<String, Value> =
        serde_json::from_slice(&fs::read(root.join("metadata-manifest.json"))?)?;
    for (name, digest) in &metadata_manifest {
        if name.contains('/') || name.contains("..") {
            bail!("invalid metadata manifest path")
        }
        let mut file = fs::File::open(root.join(name))?;
        let mut sha = Sha256::new();
        std::io::copy(&mut file, &mut sha)?;
        if hex::encode(sha.finalize()) != digest.as_str().unwrap_or("") {
            bail!("metadata SHA mismatch: {name}")
        }
    }
    for name in [
        "settings.json",
        "events.jsonl",
        "points.jsonl",
        "points.csv",
        "manifest.jsonl",
    ] {
        if !metadata_manifest.contains_key(name) {
            bail!("missing metadata integrity entry: {name}")
        }
    }
    let formal = result["mode"] == "formal" || result["mode"] == "fixed_model";
    let tracking = result["mode"] == "approved_tracking_plan";
    let settings: Value = serde_json::from_slice(&fs::read(root.join("settings.json"))?)?;
    let epoch = settings["epoch_sample0"]
        .as_str()
        .context("missing data epoch")?
        .parse::<u64>()?;
    let stride = settings["sample0_stride_raw"]
        .as_u64()
        .context("missing spectrum stride")?;
    let pairs = xengine_core::current::pair_list();
    let mut locked_model = None;
    let selected_bin = settings
        .pointer("/selection/bins/0")
        .and_then(Value::as_u64)
        .unwrap_or(256) as usize;
    if selected_bin >= 4096 {
        bail!("invalid selected bin")
    }
    let mut last_phase = [None; 36];
    let mut unwrapped = [0f64; 36];
    let mut phase_min = [0f64; 36];
    let mut phase_max = [0f64; 36];
    let mut power_min = [f64::INFINITY; 8];
    let mut power_max = [f64::NEG_INFINITY; 8];
    let mut files = 0u64;
    let mut native = 0u64;
    let mut input_rows = 0u64;
    let mut seconds = 0u64;
    let mut end = None;
    let requested_start = result["start_sample0"]
        .as_str()
        .context("missing record start")?
        .parse::<u64>()?;
    let mut valid_frames = 0u64;
    let single = result["storage_format"] == crate::record_store::FORMAT;
    if result.get("storage_format").is_some() && !single {
        bail!("unknown recording storage format")
    }
    let observation = if single {
        let f = hdf5::File::open(root.join(crate::record_store::DATA_FILE))?;
        if f.attr("sealed")?.read_scalar::<u8>()? != 1
            || f.attr("complete")?.read_scalar::<u8>()? != 1
        {
            bail!("single-file observation was not fully sealed")
        }
        let embedded: Value =
            serde_json::from_slice(&f.dataset("settings_json")?.read_raw::<u8>()?)?;
        if embedded != settings {
            bail!("embedded settings disagree with recording")
        }
        Some(f)
    } else {
        None
    };
    let mut offsets = [0usize; 5];
    let journal = std::io::BufReader::new(fs::File::open(root.join("manifest.jsonl"))?);
    for line in journal.lines() {
        let m: Value = serde_json::from_str(&line?)?;
        if single {
            let a: crate::record_store::Span = serde_json::from_value(m["native"].clone())?;
            let b: crate::record_store::Span = serde_json::from_value(m["one_second"].clone())?;
            if m["storage_format"] != crate::record_store::FORMAT
                || m["block"] != files
                || [
                    a.start,
                    a.ranges_start,
                    b.start,
                    b.ranges_start,
                    m["metadata_start"].as_u64().context("metadata offset")? as usize,
                ] != offsets
                || a.count == 0
                || b.count > 1
                || a.count > m["input_rows"].as_u64().context("input row count")? as usize
            {
                bail!("noncontiguous or invalid commit journal")
            }
            offsets = [
                a.start + a.count,
                a.ranges_start + a.ranges_count,
                b.start + b.count,
                b.ranges_start + b.ranges_count,
                offsets[4] + m["metadata_bytes"].as_u64().context("metadata length")? as usize,
            ];
        } else if m.get("storage_format").is_some() {
            bail!("mixed storage formats")
        }
        let f = crate::record_store::open_block(root, &m, observation.as_ref())?;
        let file_metadata = &f.metadata;
        let approved: Option<crate::managed::TrackingPlan> = if tracking {
            Some(serde_json::from_value(
                file_metadata["approved_plan"].clone(),
            )?)
        } else {
            None
        };
        if let Some(p) = &approved {
            p.validate()?;
        }

        let ds = f.dataset("native/sum_i64")?;
        let shape = ds.shape();
        if shape.len() != 4 || shape[1..] != [4096, 36, 2] {
            bail!("invalid native dimensions")
        };
        let n = shape[0];
        input_rows += m["input_rows"].as_u64().unwrap_or(n as u64);
        if m["rows"].as_u64().is_some_and(|rows| rows != n as u64) {
            bail!("manifest/native row mismatch")
        }
        let cells = 4096 * 36;
        let sums = ds.read_raw::<i64>()?;
        let counts = f.dataset("native/n_valid")?.read_raw::<u64>()?;
        if counts.len() != n * cells {
            bail!("valid count dimensions")
        }
        let read = |key: &str| -> Result<Vec<u64>> {
            Ok(f.dataset(&format!("native/{key}"))?.read_raw::<u64>()?)
        };
        let starts = read("sample0_start")?;
        let ends = read("sample0_end")?;
        let models = read("correction_id")?;
        let tags = read("model_tag")?;
        let crcs = read("configuration_crc32")?;
        let effective = read("effective_sample0")?;
        let flags = read("flags")?;
        let invalid = read("invalid_frames")?;
        let optional = |key: &str, default: u64| -> Result<Vec<u64>> {
            if f.link_exists(&format!("native/{key}")) {
                read(key)
            } else {
                Ok(vec![default; n])
            }
        };
        let receive_session_id = optional("receive_session_id", 0)?;
        let time_mapping_id = optional("time_mapping_id", 0)?;
        let time_anchor_sample0 = optional("time_anchor_sample0", 0)?;
        let time_anchor_tai_seconds = optional("time_anchor_tai_seconds", 0)?;
        let time_anchor_tai_fraction_ns = optional("time_anchor_tai_fraction_ns", 0)?;
        let source_reference_sample0 = optional("source_reference_sample0", 0)?;
        let source_valid_until_sample0 = optional("source_valid_until_sample0", 0)?;
        let independent_quality = optional("independent_quality", 0)?;
        let source_epochs = optional("source_epoch", 0)?;
        let source_models = optional("source_model_id", 0)?;
        let references = optional("model_reference_sample0", 0)?;
        let until = optional("model_valid_until_sample0", u64::MAX)?;
        let invalid_flags = optional("invalid_correction_flags", 0)?;
        let first_samples = read("first_sample0")?;
        let last_samples = read("last_sample0")?;
        if tracking
            && (!f.link_exists("native/source_epoch")
                || !f.link_exists("native/invalid_correction_flags"))
        {
            bail!("tracking file lacks v5 provenance")
        }
        if [
            &starts,
            &ends,
            &models,
            &tags,
            &crcs,
            &effective,
            &flags,
            &invalid,
            &receive_session_id,
            &time_mapping_id,
            &time_anchor_sample0,
            &time_anchor_tai_seconds,
            &time_anchor_tai_fraction_ns,
            &source_reference_sample0,
            &source_valid_until_sample0,
            &independent_quality,
            &source_epochs,
            &source_models,
            &references,
            &until,
            &invalid_flags,
            &first_samples,
            &last_samples,
        ]
        .iter()
        .any(|v| v.len() != n)
        {
            bail!("native identity dimensions")
        }

        if f.link_exists("native/valid_ranges_u64") {
            let ds = f.dataset("native/valid_ranges_u64")?;
            let shape = ds.shape();
            if shape.len() != 2 || shape[1] != 3 {
                bail!("valid time range dimensions")
            }
            let ranges = ds.read_raw::<u64>()?;
            let mut total = vec![0u64; n];
            let mut ends_seen = vec![None; n];
            let mut first_seen = vec![None; n];
            for range in ranges.chunks_exact(3) {
                let i = usize::try_from(range[0])?
                    .checked_sub(f.row_base())
                    .context("range row before block")?;
                if i >= n || range[2] == 0 {
                    bail!("invalid time range row/count")
                }
                let last = range[1]
                    .checked_add(
                        (range[2] - 1)
                            .checked_mul(stride)
                            .context("valid time overflow")?,
                    )
                    .context("valid time overflow")?;
                if range[1] < starts[i]
                    || last >= ends[i]
                    || !range[1].saturating_sub(epoch).is_multiple_of(stride)
                    || ends_seen[i].is_some_and(|end| range[1] <= end)
                {
                    bail!("valid time coverage outside row/grid or overlapping")
                }
                first_seen[i].get_or_insert(range[1]);
                ends_seen[i] = Some(last);
                total[i] += range[2];
            }
            for i in 0..n {
                if counts[i * cells..(i + 1) * cells]
                    .iter()
                    .any(|&count| count != total[i])
                    || (total[i] > 0
                        && (first_seen[i] != Some(first_samples[i])
                            || ends_seen[i] != Some(last_samples[i])))
                {
                    bail!("valid times/counts disagree")
                }
            }
        } else if tracking {
            bail!("tracking replay requires exact valid frame time ranges")
        }

        for t in 0..n {
            let identity = (
                models[t],
                tags[t],
                crcs[t],
                effective[t],
                source_epochs[t],
                source_models[t],
                references[t],
                until[t],
            );
            if let Some(p) = &approved {
                let m = xengine_protocol::CorrectionIdentity {
                    correction_id: models[t],
                    model_tag: tags[t],
                    configuration_crc32: crcs[t] as u32,
                    effective_sample0: effective[t],
                    source_epoch: source_epochs[t],
                    source_model_id: source_models[t],
                    model_reference_sample0: references[t],
                    model_valid_until_sample0: until[t],
                    independent: xengine_protocol::IndependentIdentity {
                        receive_session_id: receive_session_id[t],
                        time_mapping_id: time_mapping_id[t],
                        time_anchor_sample0: time_anchor_sample0[t],
                        time_anchor_tai_seconds: time_anchor_tai_seconds[t],
                        time_anchor_tai_fraction_ns: time_anchor_tai_fraction_ns[t],
                        source_reference_sample0: source_reference_sample0[t],
                        source_valid_until_sample0: source_valid_until_sample0[t],
                        independent_quality: independent_quality[t],
                    },
                };
                let first = if counts[t * cells] == 0 {
                    effective[t].max(starts[t])
                } else {
                    first_samples[t]
                };
                let last = if counts[t * cells] == 0 {
                    ends[t].saturating_sub(1)
                } else {
                    last_samples[t]
                };
                if !(if counts[t * cells] == 0 {
                    p.accepts_pending_samples(m, first, last)
                } else {
                    p.accepts_samples(m, first, last)
                }) || invalid_flags[t] & !(1 | 2 | 4) != 0
                    || flags[t] & !(1 | 4) != 0
                {
                    bail!("unapproved, expired or invalid tracking segment")
                }
                let coverage = file_metadata["execution_coverage"]
                    .as_array()
                    .context("tracking coverage missing")?;
                if coverage.len() != n
                    || coverage[t]["sample0_start"] != starts[t].to_string()
                    || coverage[t]["sample0_end"] != ends[t].to_string()
                    || coverage[t]["model"] != crate::web::identity(m)
                {
                    bail!("coverage does not match native arrays")
                }
            }
            if formal && locked_model.is_some_and(|m| m != identity) {
                bail!("formal model identity changed")
            }
            locked_model = Some(identity);
            if (formal || tracking) && end.is_none() && starts[t] != requested_start {
                bail!("formal recording skipped its requested start")
            }
            if ends[t] <= starts[t] || end.is_some_and(|e| starts[t] != e) {
                bail!("product data-time discontinuity")
            };
            end = Some(ends[t]);
            let expected =
                (ends[t] - epoch).div_ceil(stride) - (starts[t] - epoch).div_ceil(stride);
            if formal
                && (flags[t] != 0
                    || invalid[t] != 0
                    || counts[t * cells..(t + 1) * cells]
                        .iter()
                        .any(|&v| v != expected))
            {
                bail!("formal native quality/count mismatch")
            };
            if tracking
                && counts[t * cells..(t + 1) * cells]
                    .iter()
                    .any(|&v| v != expected.saturating_sub(invalid[t]))
            {
                bail!("tracking coverage valid count mismatch")
            }
            valid_frames += counts[t * cells];
            for (k, &(a, b)) in pairs.iter().enumerate() {
                let cell = t * cells + selected_bin * 36 + k;
                if counts[cell] == 0 {
                    continue;
                }
                let re = sums[cell * 2] as f64 / counts[cell] as f64;
                let im = sums[cell * 2 + 1] as f64 / counts[cell] as f64;
                let phase = im.atan2(re).to_degrees();
                if let Some(previous) = last_phase[k] {
                    unwrapped[k] += xengine_core::current::wrap(phase - previous);
                }
                last_phase[k] = Some(phase);
                phase_min[k] = phase_min[k].min(unwrapped[k]);
                phase_max[k] = phase_max[k].max(unwrapped[k]);
                if a == b && re > 0. {
                    let db = 10. * re.log10();
                    power_min[a] = power_min[a].min(db);
                    power_max[a] = power_max[a].max(db);
                }
            }
            for bin in 0..4096 {
                for &(a, b) in &pairs {
                    let k = t * cells + bin * 36 + xengine_core::current::pair_index(a, b);
                    let re = i128::from(sums[k * 2]);
                    let im = i128::from(sums[k * 2 + 1]);
                    let aa = t * cells + bin * 36 + xengine_core::current::pair_index(a, a);
                    let bb = t * cells + bin * 36 + xengine_core::current::pair_index(b, b);
                    if a == b && (im != 0 || re < 0) {
                        bail!("auto power is not real/nonnegative")
                    };
                    if re * re + im * im > i128::from(sums[aa * 2]) * i128::from(sums[bb * 2]) {
                        bail!("Cauchy-Schwarz violation")
                    }
                }
            }
        }
        if f.link_exists("one_second") {
            let dump_ms = file_metadata["native_integration_ms"]
                .as_u64()
                .unwrap_or(100);
            if (!tracking
                && (n != (1000 / dump_ms) as usize || models.iter().any(|&v| v != models[0])))
                || source_epochs.iter().any(|&v| v != source_epochs[0])
                || ends[n - 1] - starts[0] != 320_000_000
            {
                bail!("mixed/incomplete native rows advertised as a second")
            }
            let merged = f.dataset("one_second/sum_i64")?.read_raw::<i64>()?;
            let weights = f.dataset("one_second/n_valid")?.read_raw::<u64>()?;
            if merged.len() != cells * 2 || weights.len() != cells {
                bail!("second dimensions")
            }
            for k in 0..cells {
                let r = (0..n).map(|t| sums[(t * cells + k) * 2]).sum::<i64>();
                let im = (0..n).map(|t| sums[(t * cells + k) * 2 + 1]).sum::<i64>();
                let count = (0..n).map(|t| counts[t * cells + k]).sum::<u64>();
                if merged[k * 2] != r || merged[k * 2 + 1] != im || weights[k] != count {
                    bail!("100 ms -> 1 s integer merge mismatch")
                }
            }
            seconds += 1;
        } else if formal || tracking {
            bail!("formal file lacks complete 1 s product")
        }
        native += n as u64;
        files += 1;
    }
    if let Some(f) = &observation {
        for (key, n) in [
            ("native/sum_i64", offsets[0]),
            ("native/n_valid", offsets[0]),
            ("native/valid_ranges_u64", offsets[1]),
            ("one_second/sum_i64", offsets[2]),
            ("one_second/n_valid", offsets[2]),
            ("one_second/valid_ranges_u64", offsets[3]),
            ("commits/metadata_bytes", offsets[4]),
            ("commits/index_u64", files as usize),
            ("commits/sha256_u8", files as usize),
        ] {
            if f.dataset(key)?.shape()[0] != n {
                bail!("uncommitted or missing array extent: {key}")
            }
        }
        for (prefix, n) in [("native", offsets[0]), ("one_second", offsets[2])] {
            for key in f.group(prefix)?.member_names()? {
                if key != "valid_ranges_u64"
                    && f.dataset(&format!("{prefix}/{key}"))?.shape()[0] != n
                {
                    bail!("uncommitted or missing identity extent")
                }
            }
        }
    }
    if (if single { 1 } else { files }) != result["files"].as_u64().unwrap_or(0)
        || (single && files != result["committed_blocks"].as_u64().unwrap_or(0))
        || input_rows != result["rows"].as_u64().unwrap_or(0)
    {
        bail!("result/manifest row or file count mismatch")
    }
    let expected_end = result["end_sample0"]
        .as_str()
        .context("missing record end")?
        .parse::<u64>()?;
    if files == 0 {
        bail!("no committed scientific products")
    }
    if (formal || tracking) && end != Some(expected_end) {
        bail!("formal record did not reach requested end")
    }
    Ok(
        json!({"status":"PASS","files":if single {1}else{files},"committed_blocks":files,"storage_format":result.get("storage_format"),"native_products":native,"complete_seconds":seconds,"valid_spectra":valid_frames,"checks":["manifest_sha256","integer_types_shapes","data_time","valid_counts","auto_real_nonnegative","cauchy_schwarz","exact_native_to_1s_merge"],"raw_iq_oracle":"performed separately by GPU startup and offline gate","drift":{"bin":selected_bin,"direction":"Xi*conj(Xj)","pairs":pairs,"unwrapped_phase_change_deg":unwrapped.as_slice(),"unwrapped_phase_span_deg":phase_min.iter().zip(phase_max).map(|(lo,hi)|hi-lo).collect::<Vec<_>>(),"power_span_db":power_min.iter().zip(power_max).map(|(lo,hi)|if lo.is_finite(){Some(hi-lo)}else{None}).collect::<Vec<_>>() }}),
    )
}
