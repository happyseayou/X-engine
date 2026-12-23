//! Offline HDF5 processing only. No control socket, service lock or live writer.
use super::{engine::Engine, field, model_payload};
use anyhow::{ensure, Context, Result};
use clap::Parser;
use serde_json::{json, Value};
use std::{
    fs,
    path::{Path, PathBuf},
};
use xengine_config::node::{decimal, Contract};
use xengine_output::{
    observation,
    visibility::{digest, uuid_bytes, Manifest},
};

const QUALITY: &[&str] = &[
    "NOT_SELECTED",
    "CANDIDATE",
    "APPLIED",
    "MODEL_TRANSITION",
    "INVALID_SUPPORT",
    "MODEL_UNCOVERED",
    "STATE_UNCOVERED",
    "NO_REFERENCE",
    "INVALIDATED",
    "AUTO_POWER","NO_RELIABLE_BACKGROUND","FIXED_SPUR","MANUAL_KEEP",
];
fn append<T: hdf5::H5Type>(file: &hdf5::File, name: &str, idx: usize, data: &[T]) -> Result<()> {
    let ds = if idx == 0 {
        file.new_dataset::<T>()
            .shape((0.., data.len()))
            .chunk((1, data.len()))
            .create(name)?
    } else {
        file.dataset(name)?
    };
    ds.resize((idx + 1, data.len()))?;
    ds.write_slice(data, (idx, ..))?;
    Ok(())
}

#[derive(Parser)]
#[command(
    name = "bgcal offline",
    about = "Verify sealed raw HDF5 and subtract a frozen reference without changing the input"
)]
pub(crate) struct Options {
    #[arg(long)]
    pub raw: PathBuf,
    /// Directory containing templates/ and validation/ on the receiver.
    #[arg(long)]
    pub root: PathBuf,
    #[arg(long)]
    pub output: PathBuf,
    /// Explicitly select another calibration from this observation.
    #[arg(long)]
    pub template_id: Option<String>,
    /// Use and label a candidate, including a failed independent holdout.
    #[arg(long)]
    pub accept_candidate: bool,
}
pub fn run() -> Result<()> {
    let args = Options::parse_from(std::env::args_os().skip(1));
    println!("{}", process(&args)?);
    Ok(())
}

fn load(path: &Path) -> Result<Value> {
    Ok(serde_json::from_slice(
        &fs::read(path).with_context(|| path.display().to_string())?,
    )?)
}

pub(crate) fn file_json(f: &hdf5::File, name: &str) -> Result<Value> {
    Ok(serde_json::from_slice(&f.dataset(name)?.read_raw::<u8>()?)?)
}

fn compatibility(raw: &Contract, manifest: &Manifest) -> Result<()> {
    manifest.validate()?;
    let m = &manifest.contract;
    ensure!(
        raw.science["receiver_observation_id"] == manifest.observation_id
            && raw.science["receiver_session_id"] == manifest.receiver_session_id
            && raw.owner_generation == m.owner_generation
            && raw.node_id == m.node_id
            && raw.instance_id == m.instance_id
            && raw.data_origin == m.data_origin
            && raw.time_kind == m.time_kind
            && raw.science["spectrum_origin_sample0"] == m.science["spectrum_origin_sample0"]
            && raw.science["topology_revision"] == m.science["topology_revision"]
            && raw.science["source_session_id"] == m.science["source_session_id"]
            && raw.center_hz == m.center_hz
            && raw.sample_rate_hz == m.sample_rate_hz
            && raw.fft_length == m.fft_length
            && raw.bins() == m.bins()
            && json!(raw.inputs) == json!(m.inputs)
            && json!(raw.boards) == json!(m.boards),
        "calibration does not match the observation, clock, source, hardware or input axes"
    );
    Ok(())
}

pub(crate) fn verify_template(
    root: &Path,
    tid: &str,
    c: &Contract,
) -> Result<(Value, Value, Manifest)> {
    uuid_bytes(tid)?;
    let local=root.join("background");
    let (wrapper,mut report)=if local.join("template.json").exists(){
        (load(&local.join("template.json"))?,load(&local.join("validation.json"))?)
    }else{(load(&root.join("templates").join(format!("{tid}.json")))?,load(&root.join("validation").join(format!("{tid}.json")))?)};
    let t=&wrapper["template"];
    let checksum = report
        .as_object_mut()
        .and_then(|m| m.remove("validation_sha256"))
        .context("missing validation SHA256")?;
    let template_hash = digest(t)?;
    ensure!(
        wrapper["sha256"] == template_hash && checksum == digest(&report)?,
        "calibration checksum mismatch"
    );
    let manifest: Manifest = serde_json::from_value(t["manifest"].clone())?;
    compatibility(c, &manifest)?;
    let hash = manifest.sha256()?;
    let r = &t["reference"];
    ensure!(
        ((cfg!(test) && t["schema"]=="bgcal.template.v3" || t["schema"]=="bgcal.template.v4") && t["reference_frame"] == "PRE_COMPENSATION")
            && t["training_only"] == true
            && r["template_id"] == tid
            && t["manifest_sha256"] == hash
            && report["manifest_sha256"] == hash
            && report["template_id"] == tid
            && report["policy"] == r["policy"],
        "template, manifest or validation identity mismatch"
    );
    report["validation_sha256"] = checksum;
    Ok((wrapper, report, manifest))
}

pub(crate) fn check_link(c: &Contract) -> Result<()> {
    let link = &c.science["metadata"]["calibration"];
    ensure!(
        link["schema"] == "centerhub.calibration.v1"
            && link["observation_id"] == c.science["receiver_observation_id"]
            && link["recording_id"] == c.observation_id
            && link["node_id"] == c.node_id
            && link["start_sample0"] == c.start_sample0
            && link["deadline_sample0"] == c.end_sample0
            && link["background_applied"] == false
            && link["rf_switch"]["position"] != "load_50ohm",
        "invalid raw calibration association"
    );
    Ok(())
}

pub(crate) fn process(args: &Options) -> Result<Value> {
    let review = observation::review(&args.raw)?;
    let f = hdf5::File::open(&args.raw)?;
    let c: Contract = serde_json::from_value(file_json(&f, "observation/contract")?)?;
    check_link(&c)?;
    let meta = &c.science["metadata"];
    let link = &meta["calibration"];
    let reference = &link["reference"];
    let tid = args
        .template_id
        .as_deref()
        .or_else(|| reference["template_id"].as_str())
        .context(
            "no associated template; supply --template-id to explicitly select a compatible one",
        )?;
    uuid_bytes(tid)?;
    let bound = reference["template_id"] == tid;
    let (wrapper, mut report, manifest) = verify_template(&args.root, tid, &c)?;
    let t = &wrapper["template"];
    let r = &t["reference"];
    let template_hash = &wrapper["sha256"];
    let checksum = report
        .as_object_mut()
        .unwrap()
        .remove("validation_sha256")
        .unwrap();
    let hash = manifest.sha256()?;
    if bound {
        ensure!(
            reference["template_sha256"] == *template_hash
                && reference["validation_sha256"] == checksum
                && reference["manifest_sha256"] == hash
                && reference["validation_passed"] == report["passed"],
            "recording reference differs from supplied template"
        );
    }
    if let Some(hardware) = reference.get("hardware_epoch") {
        ensure!(
            hardware == &r["background_epoch"]["hardware_epoch"],
            "hardware calibration generation changed"
        );
    }
    let result = file_json(&f, "observation/result")?;
    let start = decimal(&c.start_sample0)?;
    let end = decimal(field(&result, "end_sample0")?)?;
    ensure!(
        start < end
            && (end <= decimal(field(r, "start_sample0")?)?
                || start >= decimal(field(r, "validation_end_sample0")?)?),
        "recording overlaps the training or validation window"
    );
    ensure!(args.accept_candidate || (report["passed"]==true && r["inspection_only"]==false),
        "independent validation failed or inspection only; use --accept-candidate to label exploratory results");
    let mut engine = Engine::new(
        manifest,
        PathBuf::new(),
        &meta["receiver_models"],
        t["cells"]
            .as_array()
            .context("template cells")?
            .iter()
            .map(|cell| serde_json::from_value(cell["pair"].clone()))
            .collect::<Result<Vec<_>, _>>()?,
    )?;
    engine.restore_cells(t, &report, args.accept_candidate)?;
    if t["schema"]=="bgcal.template.v4"{
        engine.reference=Some(serde_json::from_value(r.clone())?);
        if bound && !args.accept_candidate && reference["review"].is_object(){engine.review(&reference["review"])?;}
    }
    let rows = usize::try_from(review["rows"].as_u64().context("missing rows")?)?;
    let events = f.dataset("events/bytes")?;
    let index = f.dataset("events/index")?.read_raw::<u64>()?;
    let mut indices = index.chunks_exact(2);
    let mut pending = None;
    let mut temp = args.output.as_os_str().to_owned();
    temp.push(".partial");
    let temp = PathBuf::from(temp);
    ensure!(
        !args.output.exists() && !temp.exists(),
        "output or partial already exists"
    );
    let out = hdf5::File::create_excl(&temp)?;
    let metadata = json!({"schema":"bgcal.offline.v1","recording_id":c.observation_id,"observation_id":c.science["receiver_observation_id"],
        "node_id":c.node_id,"raw_seal":hex::encode(f.dataset("integrity/seal")?.read_raw::<u8>()?),
        "template_id":tid,"template_sha256":template_hash,"validation_sha256":checksum,"validation_passed":report["passed"],
        "owner_generation":c.owner_generation,"manifest_sha256":hash,"start_sample0":c.start_sample0,
        "actual_end_sample0":end.to_string(),"raw_acquisition_result":review["acquisition_result"],
        "explicit_override":!bound,"candidate":args.accept_candidate,"reference":r,
        "bins":c.bins(),"inputs":c.inputs,"quality_codes":QUALITY,"science_qualification":"not_assessed",
        "layout":"row, then channel-major upper triangle including autos; Xi*conj(Xj), mean; excluded cells NaN"});
    out.new_dataset_builder()
        .with_data(&serde_json::to_vec(&metadata)?)
        .create("metadata_json")?;
    let pairs = c.pairs();
    let fixed=xengine_output::observation::science_flags(&c);
    let mut corrected = 0u64;
    for i in 0..rows {
        // Consume confirmed evidence in recorded order, never inferred from the
        // planned phase center. Only one model event is held ahead of a row.
        loop {
            let event: Value = if let Some(v) = pending.take() {
                v
            } else if let Some(ix) = indices.next() {
                let from = usize::try_from(ix[0])?;
                let to = from
                    .checked_add(usize::try_from(ix[1])?)
                    .context("event overflow")?;
                serde_json::from_slice(
                    events
                        .read_slice_1d::<u8, _>(from..to)?
                        .as_slice()
                        .context("event layout")?,
                )?
            } else {
                break;
            };
            if event["type"] != "model_loaded" || event["evidence"]["kind"] != "receiver" {
                continue;
            }
            if decimal(field(&event, "before_row")?)? > i as u64 {
                pending = Some(event);
                break;
            }
            ensure!(
                event["evidence"]["session_id"] == c.science["receiver_observation_id"],
                "model session differs"
            );
            engine.bank.ingest(model_payload(&event)?)?;
        }
        let row = observation::integration(&f, i)?;
        let runs = serde_json::from_value::<Vec<xengine_output::node_pipeline::ValidRun>>(
            row.provenance["valid_runs"].clone(),
        )?;
        // Missing support is flagged by Engine::row. It cannot yield a
        // correction. A positively different epoch rejects the association.
        if let Ok(epoch) = engine.epoch(&runs) {
            ensure!(
                epoch == t["actual_epoch"],
                "hardware, gain or source epoch mismatch at row {i}"
            );
        }
        if row.provenance["schema"]=="xengine.transport-missing.v1" {
            engine.quality.fill("INVALID_SUPPORT");
            engine.latest=Some(std::sync::Arc::new(row));
        }else{ engine.row(row)?; }
        let row = engine.latest.as_ref().unwrap();
        let mut real = vec![f64::NAN; row.count.len()];
        let mut imag = real.clone();
        let mut quality = vec![0u8; row.count.len()];
        for j in 0..row.count.len() {
            let [a, b] = pairs[j % pairs.len()];
            let valid = row.flags[j] == 0 && row.count[j] > 0;
            let label = match (valid, a == b, engine.quality[j]) {
                (false, _, "MODEL_TRANSITION") => "MODEL_TRANSITION",
                (false, _, _) => "INVALID_SUPPORT",
                (true,_,_) if fixed[j]!=0 => "FIXED_SPUR",
                (true, true, _) => "AUTO_POWER",
                (_, _, state) => state,
            };
            quality[j] = QUALITY
                .iter()
                .position(|v| *v == label)
                .context("unknown quality")? as u8;
            if !valid {
                continue;
            }
            let bg = if a == b || fixed[j]!=0 {
                num_complex::Complex64::default()
            } else if let Some(bg) = engine.prediction[j] {
                corrected += 1;
                bg
            } else {
                num_complex::Complex64::default()
            };
            real[j] = row.sum[j * 2] as f64 / row.count[j] as f64 - bg.re;
            imag[j] = row.sum[j * 2 + 1] as f64 / row.count[j] as f64 - bg.im;
        }
        append(&out, "sample_bounds", i, &[row.start, row.end])?;
        append(&out, "real", i, &real)?;
        append(&out, "imag", i, &imag)?;
        append(&out, "quality", i, &quality)?;
        append(&out, "count", i, &row.count)?;
        append(&out, "raw_flags", i, &row.flags)?;
    }
    out.flush()?;
    out.close()?;
    fs::File::open(&temp)?.sync_all()?;
    fs::hard_link(&temp, &args.output)?;
    fs::remove_file(&temp)?;
    let parent = args
        .output
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    fs::File::open(parent)?.sync_all()?;
    Ok(
        json!({"output":args.output,"rows":rows,"template_id":tid,"candidate":args.accept_candidate,
        "corrected_cells":corrected.to_string(),"raw_acquisition_result":review["acquisition_result"],
        "science_qualification":"not_assessed"}),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::tests::{arm, finish_evidence, fixture_models, row, setup};
    use xengine_output::observation::Writer;

    fn fixture(pass: bool, changed_crc: u64) -> Options {
        let mut e = setup();
        arm(&mut e);
        for n in 0..16 {
            e.row(row(n, if n < 8 || pass { 100000 } else { 180000 }, 0))
                .unwrap();
        }
        finish_evidence(&mut e);
        let s = e.status();
        assert_eq!(s["validation"]["passed"], pass);
        let mut c = e.manifest.contract.clone();
        c.observation_id = "e5100000-0000-4000-8000-000000000099".into();
        c.start_sample0 = row(16, 0, 0).start.to_string();
        c.end_sample0 = row(18, 0, 0).end.to_string();
        c.science["metadata"] = json!({"receiver_models":[fixture_models()],"calibration":{"schema":"centerhub.calibration.v1",
            "observation_id":e.manifest.observation_id,"node_id":c.node_id,"recording_id":c.observation_id,
            "start_sample0":c.start_sample0,"deadline_sample0":c.end_sample0,"background_applied":false,
            "reference":{"template_id":s["template_id"],"template_sha256":s["template_sha256"],
            "manifest_sha256":s["manifest_sha256"],"validation_sha256":s["validation_sha256"],"validation_passed":pass}}});
        let mut w = Writer::create(&e.root, c).unwrap();
        for n in 16..19 {
            // A DAC change during the recording must not invalidate receiver calibration.
            let mut r = row(n, 102000, n);
            if changed_crc != 0 {
                r.provenance["valid_runs"][0]["contexts"][0]["configuration_crc32"] = json!(changed_crc);
            }
            let rev = if n == 16 { "1" } else { "2" };
            r.provenance["visibility_phase_center"] = json!({"revision_id":rev,"direction":{"az_deg":if n==16{180}else{210},"el_deg":50}});
            if n == 17 && changed_crc == 0 {
                let mut next = fixture_models();
                next["segments"][0]["revision_id"] = json!("2");
                w.event(&json!({"type":"model_loaded","before_row":"1","evidence":{"session_id":e.manifest.observation_id,
                   "kind":"receiver","model_transaction_complete":true,"model_batch":{"state":"LOADED","payload":next}}})).unwrap();
            }
            if n > 16 {
                r.provenance["valid_runs"][0]["contexts"][0]["model_tag"] = json!(2);
            }
            r.provenance["integration_spectra"] = json!("16000");
            r.provenance["integration_revision"] = json!("1");
            w.append_reindexed(&r).unwrap();
        }
        let raw = w.seal("completed").unwrap();
        Options {
            raw,
            root: e.root.clone(),
            output: e.root.join("derived.h5"),
            template_id: None,
            accept_candidate: false,
        }
    }
    #[test]
    fn sealed_raw_replay_and_candidate_preserve_input() -> Result<()> {
        for pass in [true, false] {
            let mut a = fixture(pass, 0);
            let raw = fs::read(&a.raw)?;
            if !pass {
                assert!(process(&a)
                    .unwrap_err()
                    .to_string()
                    .contains("accept-candidate"));
                a.accept_candidate = true;
            }
            process(&a)?;
            let bundle = a.root.join("bundle");
            let index =
                crate::bundle::export(std::slice::from_ref(&a.raw), &a.root, &bundle, &[], false)?;
            assert_eq!(index["recordings"][0]["target_intervals"], 2);
            let timeline = fs::read_to_string(bundle.join("targets.jsonl"))?;
            let intervals = timeline
                .lines()
                .map(serde_json::from_str::<Value>)
                .collect::<Result<Vec<_>, _>>()?;
            assert_eq!(intervals[0]["end_sample0"], intervals[1]["start_sample0"]);
            assert_eq!(intervals[1]["actual_revisions"], json!(["2"]));
            assert_eq!(intervals[1]["status"], "MATCHED");
            assert!(process(&a).is_err());
            let f = hdf5::File::open(&a.output)?;
            assert_eq!(
                f.dataset("quality")?.read_raw::<u8>()?[1],
                if pass { 2 } else { 1 }
            );
            let values = f.dataset("real")?.read_raw::<f64>()?;
            for i in 0..3 {
                assert!((values[i * 768 + 1] - 2000.).abs() < 1e-6);
            }
            assert_eq!(fs::read(&a.raw)?, raw);
            f.close()?;
            if let Some(python) = std::env::var_os("BGCAL_REVIEW_PYTHON") {
                let outcome = std::process::Command::new(python)
                    .arg(
                        Path::new(env!("CARGO_MANIFEST_DIR"))
                            .join("../../scripts/review_background_recording.py"),
                    )
                    .arg(&a.raw)
                    .arg(&a.output)
                    .output()?;
                assert!(
                    outcome.status.success(),
                    "{}",
                    String::from_utf8_lossy(&outcome.stderr)
                );
                let checked: Value = serde_json::from_slice(&outcome.stdout)?;
                assert_eq!(checked["changed_cross_cells"], 768);
            }
            fs::remove_dir_all(&a.root)?;
        }
        Ok(())
    }
    #[test]
    fn explicit_post_observation_template_does_not_replace_original_link() -> Result<()> {
        let mut a = fixture(true, 0);
        let mut e = setup();
        arm(&mut e);
        e.root = a.root.clone();
        let mut r = e.reference.clone().unwrap();
        r.template_id = "e5100000-0000-4000-8000-000000000005".into();
        r.start_sample0 = row(20, 0, 0).start.to_string();
        r.train_end_sample0 = row(28, 0, 0).start.to_string();
        r.validation_end_sample0 = row(36, 0, 0).start.to_string();
        e.reference(r.clone())?;
        for n in 20..36 {
            e.row(row(n, 101000, 0))?;
        }
        finish_evidence(&mut e);
        let bundle = a.root.join("bundle");
        let index = crate::bundle::export(
            std::slice::from_ref(&a.raw),
            &a.root,
            &bundle,
            std::slice::from_ref(&r.template_id),
            false,
        )?;
        assert_eq!(index["templates"].as_object().unwrap().len(), 2);
        a.raw = bundle.join(index["recordings"][0]["raw"].as_str().unwrap());
        a.root = bundle;
        a.template_id = Some(r.template_id);
        process(&a)?;
        let f = hdf5::File::open(&a.output)?;
        assert_eq!(file_json(&f, "metadata_json")?["explicit_override"], true);
        assert!((f.dataset("real")?.read_raw::<f64>()?[1] - 1000.).abs() < 1e-6);
        f.close()?;
        fs::remove_dir_all(&e.root)?;
        Ok(())
    }
    #[test]
    fn missing_background_keeps_raw_timeline_but_seal_tampering_is_fatal() -> Result<()> {
        let mut a = fixture(true, 0);
        let dir = a.root.join("raw_only");
        let index = crate::bundle::export(
            std::slice::from_ref(&a.raw),
            &a.root.join("absent"),
            &dir,
            &[],
            false,
        )?;
        assert_eq!(index["missing_templates"].as_array().unwrap().len(), 1);
        assert_eq!(index["recordings"][0]["target_intervals"], 2);
        assert_eq!(index["recordings"][0]["background_applied"], false);
        // Only mutate a private synthetic copy. The sealed raw hard link stays intact.
        let duplicate = a.root.join("tampered.h5");
        fs::copy(&a.raw, &duplicate)?;
        a.raw = duplicate;
        let f = hdf5::File::open_rw(&a.raw)?;
        f.dataset("integrity/seal")?.write_raw(&[0u8; 32])?;
        f.close()?;
        a.accept_candidate = true;
        assert!(process(&a)
            .unwrap_err()
            .to_string()
            .contains("seal checksum"));
        assert!(!a.output.exists());
        fs::remove_dir_all(&a.root)?;
        Ok(())
    }

    #[test]
    fn never_override_epoch_or_digest() -> Result<()> {
        let mut a = fixture(true, 4);
        a.accept_candidate = true;
        assert!(process(&a)
            .unwrap_err()
            .to_string()
            .contains("epoch mismatch"));
        assert!(!a.output.exists());
        let p = fs::read_dir(a.root.join("templates"))?
            .next()
            .unwrap()?
            .path();
        let mut t = load(&p)?;
        t["template"]["training_only"] = json!(false);
        fs::write(p, serde_json::to_vec(&t)?)?;
        assert!(process(&a).unwrap_err().to_string().contains("checksum"));
        fs::remove_dir_all(&a.root)?;
        Ok(())
    }
}
