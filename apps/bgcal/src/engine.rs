use crate::{
    fit::{Estimate, Fit},
    model::{Bank, State, Support},
};
use anyhow::{ensure, Context, Result};
use num_complex::Complex64 as C;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::PathBuf,
    sync::Arc,
    time::Instant,
};
use xengine_config::node::decimal;
use xengine_output::{
    node_pipeline::ValidRun,
    observation::Row,
    visibility::{digest, Manifest},
};

pub const SCHEMA: &str = "xengine.calibrated-visibility.v1";
pub const MAX_REFERENCE_CELLS: usize = 262144;
pub fn all_pairs(inputs: usize) -> Vec<[usize; 2]> {
    (0..inputs).flat_map(|i| (i + 1..inputs).map(move |j| [i, j])).collect()
}

/// Freeze the operator's policy with the template. Per-cell and diagnostic
/// validation must use exactly the same thresholds.
#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct ValidationPolicy {
    pub min_rows: u64,
    pub residual_max: f64,
    pub raw_threshold: f64,
    pub residual_ratio: f64,
}

impl Default for ValidationPolicy {
    fn default() -> Self {
        Self { min_rows: 8, residual_max: 0.01, raw_threshold: 0.02, residual_ratio: 0.2 }
    }
}

impl ValidationPolicy {
    fn validate(self) -> Result<()> {
        ensure!((2..=1_000_000).contains(&self.min_rows)
            && [self.residual_max, self.raw_threshold, self.residual_ratio]
                .iter().all(|v| (0.0..=1.0).contains(v)), "invalid validation policy");
        Ok(())
    }

    fn evaluate(self, ch: &Check) -> (Option<f64>, Option<f64>, bool) {
        let power = ch.power / ch.raw.weight;
        let coherent = |f: &Fit| {
            let e = f.estimate(self.min_rows)?;
            let value = (e.q.norm() + e.k.norm()) / power;
            (power > 0. && value.is_finite()).then_some(value)
        };
        let raw = coherent(&ch.raw);
        let residual = coherent(&ch.residual);
        let ok = raw.zip(residual).is_some_and(|(r, c)| {
            c <= self.residual_max && (r < self.raw_threshold || c <= r * self.residual_ratio)
        });
        (raw, residual, ok)
    }
}

#[derive(Clone, Deserialize, Serialize)]
pub struct Reference {
    pub template_id: String,
    #[serde(default)]
    pub policy: ValidationPolicy,
    pub start_sample0: String,
    pub train_end_sample0: String,
    pub validation_end_sample0: String,
    pub source_off: bool,
    pub source_evidence: Value,
    pub background_epoch: Value,
    #[serde(default)]
    pub inspection_only: bool,
    /// Zero disables reminders. Legacy requests supply the old field name.
    #[serde(default, alias = "max_age_seconds")]
    pub retrain_after_seconds: u64,
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use xengine_config::node::{Assignment, Board, Contract, Input};
    use xengine_output::node_pipeline::OutputScale;
    use xengine_protocol::{CorrectionIdentity, IndependentIdentity};
    const OBS: &str = "e5100000-0000-4000-8000-000000000001";
    const CONSUMER: &str = "e5100000-0000-4000-8000-000000000002";
    const TEMPLATE: &str = "e5100000-0000-4000-8000-000000000003";
    static TEMP_ID: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    pub(crate) fn fixture_models() -> Value {
        json!({"board_id":1,"session_id":"9","time_mapping_id":"8","configuration_crc32":7,"segments":[{"revision_id":"1","segment_id":"1","reference_sample0":"4096","valid_until_sample0":"1000000000000","channels":(0..8).map(|adc|json!({"adc":adc,"delay_q48":"0","delay_rate_q48":"0","phase_u64":"0","phase_rate_i64":"0"})).collect::<Vec<_>>()}]})
    }
    pub(crate) fn setup() -> Engine {
        let c = Contract {
            contract_version: 4,
            observation_id: CONSUMER.into(),
            node_id: "test".into(),
            instance_id: "test-x".into(),
            owner_generation: "9007199254740999".into(),
            sample_rate_hz: 320_000_000,
            center_hz: 342e6,
            fft_length: 4096,
            dump_ms: 0,
            integration_spectra: Some("16000".into()),
            start_sample0: "0".into(),
            end_sample0: (16000u64 * 4096 * 100).to_string(),
            time_kind: "relative".into(),
            data_origin: "simulator".into(),
            selected_blocks: vec![12],
            routes: vec![],
            inputs: (0..2)
                .map(|id| Input {
                    id,
                    board_id: 1,
                    board_input: id as u8,
                    antenna: format!("A{id}"),
                    polarization: "X".into(),
                })
                .collect(),
            boards: vec![Board {
                board_id: 1,
                protocol_version: 6,
                core_version: "0x0001003a".into(),
                local_anchor_sample0: "4096".into(),
                common_anchor_sample0: "0".into(),
                synchronization_id: "test".into(),
                time_qualified: false,
                provenance: json!({}),
            }],
            assignments: vec![Assignment {
                node_id: "test".into(),
                blocks: vec![12],
            }],
            science: json!({"receiver_session_id":OBS,"receiver_observation_id":OBS,"spectrum_origin_sample0":"0"}),
        };
        let manifest = Manifest {
            schema: xengine_output::visibility::SCHEMA.into(),
            stream_id: "e5100000-0000-4000-8000-000000000004".into(),
            owner_id: OBS.into(),
            observation_id: OBS.into(),
            receiver_session_id: OBS.into(),
            source: "127.0.0.1:50111".parse().unwrap(),
            destination: "127.0.0.1:50112".parse().unwrap(),
            fragment_bytes: 8192,
            contract: c,
        };
        let models = fixture_models();
        let root = std::env::temp_dir().join(format!(
            "bgcal-test-{}-{}-{}",
            std::process::id(),
            TEMP_ID.fetch_add(1,std::sync::atomic::Ordering::Relaxed),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        Engine::new(manifest, root, &models, vec![[0, 1]]).unwrap()
    }
    pub(crate) fn row(n: u64, cross: i64, epoch: u64) -> Row {
        let count = 16000;
        let width = 4096 * count;
        let run = ValidRun {
            first_sample0: (n * width).to_string(),
            spectra: count,
            block: 12,
            valid_inputs: vec![1, 1],
            flags: vec![0, 0],
            contexts: vec![Some(CorrectionIdentity {
                correction_id: 1,
                model_tag: 1,
                configuration_crc32: 7,
                model_reference_sample0: 4096,
                model_valid_until_sample0: 1_000_000_000_000,
                source_epoch: epoch,
                independent: IndependentIdentity {
                    receive_session_id: 9,
                    time_mapping_id: 8,
                    ..Default::default()
                },
                ..Default::default()
            })],
            output_scales: vec![Some(OutputScale {
                scale_id: 0,
                scale_mode: 0,
                fft_shift: 0,
            })],
            packet_correction_flags: vec![Some(1)],
        };
        let sums = (0..256)
            .flat_map(|_| {
                [
                    1_000_000 * count as i64,
                    0,
                    cross * count as i64,
                    0,
                    1_000_000 * count as i64,
                    0,
                ]
            })
            .collect();
        Row {
            start: n * width,
            end: (n + 1) * width,
            dump_index: n,
            sum: sums,
            count: vec![count; 3 * 256],
            flags: vec![0; 3 * 256],
            provenance: json!({"schema":"xengine.valid-runs.v1","spectrum_origin_sample0":"0","stride":4096,"expected_spectra":count,"valid_runs":[run]}),
        }
    }
    pub(crate) fn arm(e: &mut Engine) {
        e.reference(Reference {
            template_id: TEMPLATE.into(),
            policy: ValidationPolicy::default(),
            start_sample0: "0".into(),
            train_end_sample0: (8 * 4096u64 * 16000).to_string(),
            validation_end_sample0: (16 * 4096u64 * 16000).to_string(),
            source_off: true,
            source_evidence: json!({"test":"synthetic_visibility_only"}),
            background_epoch: json!({"init":"unit-test"}),
            inspection_only: false,
            retrain_after_seconds: 300,
        })
        .unwrap();
    }
    #[test]
    fn holdout_never_refits_and_epoch_change_disables_correction() {
        let mut e = setup();
        arm(&mut e);
        for n in 0..8 {
            e.row(row(n, 100000, 0)).unwrap();
        }
        for n in 8..16 {
            e.row(row(n, 101000, 0)).unwrap();
        }
        assert_eq!(e.state, "VALIDATED");
        assert!(!e.active);
        assert!(e
            .cells
            .values()
            .all(|c| (c.estimate.q.re - 100000.).abs() < 1e-8));
        finish_evidence(&mut e);
        e.activate(TEMPLATE).unwrap();
        e.row(row(16, 102000, 0)).unwrap();
        let preview = e.snapshot([0, 1], 3164, false).unwrap();
        let cell = preview["cells"]
            .as_array()
            .unwrap()
            .iter()
            .find(|c| c["bin"] == 3164)
            .unwrap();
        assert_eq!(cell["background"][0], 100000.);
        assert_eq!(cell["corrected"][0], 2000.);
        e.row(row(17, 100000, 42)).unwrap();
        assert_eq!(e.state, "INVALIDATED");
        assert!(!e.active);
        assert!(e.prediction.iter().all(Option::is_none));
        std::fs::remove_dir_all(&e.root).unwrap();
    }
    #[test]
    fn policy_is_saved_even_for_a_failed_holdout() {
        let mut e = setup();
        arm(&mut e);
        let mut r = e.reference.clone().unwrap();
        r.template_id="e5100000-0000-4000-8000-000000000005".into();
        r.policy.residual_max=-0.1;
        assert!(e.reference(r.clone()).is_err());
        r.policy.residual_max=0.0001;
        e.reference(r).unwrap();
        for n in 0..16 {
            e.row(row(n, if n < 8 { 100000 } else { 101000 }, 0)).unwrap();
        }
        finish_evidence(&mut e);
        assert_eq!(e.state,"VALIDATION_FAILED");
        assert_eq!(e.validation()["policy"]["residual_max"],0.0001);
        assert!(e.status()["template_sha256"].is_string());
        assert!(e.status()["validation_sha256"].is_string());
        std::fs::remove_dir_all(&e.root).unwrap();
    }

    #[test]
    fn contaminated_holdout_fails_instead_of_rebasing() {
        let mut e = setup();
        arm(&mut e);
        for n in 0..16 {
            e.row(row(n, if n < 8 { 100000 } else { 180000 }, 0))
                .unwrap();
        }
        assert_eq!(e.state, "VALIDATION_FAILED");
        assert!(e.activate(TEMPLATE).is_err());
        assert!(e.cells.values().all(|c| c.estimate.q.re == 100000.));
        finish_evidence(&mut e);
        std::fs::remove_dir_all(&e.root).unwrap();
    }

    #[test]
    fn eight_hours_never_expire_a_template_or_stop_correction() {
        let mut e=setup();arm(&mut e);
        for n in 0..16 {e.row(row(n,100000,0)).unwrap();}
        finish_evidence(&mut e);
        e.activate(TEMPLATE).unwrap();
        let mut r=e.reference.clone().unwrap();
        r.retrain_after_seconds=3600;
        e.reference=Some(r);
        let n=140640;
        e.latest=Some(Arc::new(row(n-1,102000,0)));
        let mut late=row(n,102000,0);
        e.row(late.clone()).unwrap();
        assert!(e.prediction.iter().all(Option::is_none));
        let mut newer=fixture_models();
        let seg=&mut newer["segments"][0];
        seg["segment_id"]=json!("2");
        seg["valid_until_sample0"]=json!("10000000000000");
        e.bank.ingest(&newer).unwrap();
        late=row(n+1,102000,0);
        let ctx=&mut late.provenance["valid_runs"][0]["contexts"][0];
        ctx["correction_id"]=json!(2);
        ctx["model_valid_until_sample0"]=json!(10000000000000u64);
        e.row(late).unwrap();
        assert!(e.reminder_due());
        assert_eq!(e.state,"ACTIVE");
        assert!(e.prediction.iter().any(Option::is_some));
        e.reference.as_mut().unwrap().retrain_after_seconds=0;
        assert!(!e.reminder_due());
        std::fs::remove_dir_all(&e.root).unwrap();
    }

    #[test]
    fn day_long_inspection_keeps_frozen_candidate_and_cannot_activate() {
        let mut e=setup();arm(&mut e);
        let mut r=e.reference.clone().unwrap();
        r.template_id="e5100000-0000-4000-8000-000000000005".into();
        r.retrain_after_seconds=604801;assert!(e.reference(r.clone()).is_err());r.retrain_after_seconds=86400;
        r.inspection_only=true;e.reference(r).unwrap();
        for n in 0..17 {e.row(row(n,100000,0)).unwrap();}
        finish_evidence(&mut e);
        assert_eq!(e.state,"VALIDATED");
        assert!(e.activate("e5100000-0000-4000-8000-000000000005").unwrap_err().to_string().contains("inspection-only"));
        assert!(!e.active);
        assert_eq!(e.snapshot([0,1],3164,false).unwrap()["cells"][0]["quality"],"CANDIDATE");
        e.latest=Some(Arc::new(row(25000,100000,0)));
        assert!(!e.reminder_due());
        e.latest=Some(Arc::new(row(500000,100000,0)));
        assert!(e.reminder_due());
        std::fs::remove_dir_all(&e.root).unwrap();
    }

    pub(crate) fn finish_evidence(e: &mut Engine) {
        if let Some(worker) = e.template_writer.take() {
            e.template_written = Some(worker.join().unwrap());
        }
        e.poll_template_writer().unwrap();
    }

    #[test]
    fn all_sixteen_inputs_have_independent_cross_templates_and_raw_autos() {
        let full=std::env::var_os("BGCAL_FULL_BAND_BENCH").is_some();
        if full { unsafe {
            let mut set:libc::cpu_set_t=std::mem::zeroed();libc::CPU_ZERO(&mut set);libc::CPU_SET(12,&mut set);
            assert_eq!(libc::sched_setaffinity(0,std::mem::size_of_val(&set),&set),0);
        }}
        let base = setup();
        let mut manifest = base.manifest.clone();
        if full {
            manifest.contract.selected_blocks=(8..16).collect();
            manifest.contract.assignments[0].blocks=(8..16).collect();
        }
        manifest.contract.inputs = (0..16).map(|id| Input {
            id, board_id: if id < 8 { 1 } else { 130 }, board_input: (id % 8) as u8,
            antenna: format!("A{id}"), polarization: "X".into(),
        }).collect();
        let mut second = manifest.contract.boards[0].clone(); second.board_id = 130;
        manifest.contract.boards.push(second);
        let models = json!([1,130].into_iter().map(|board| json!({"board_id":board,"session_id":"9","time_mapping_id":"8","configuration_crc32":7,
            "segments":[{"revision_id":"1","segment_id":"1","reference_sample0":"4096","valid_until_sample0":"1000000000000",
            "channels":(0..8).map(|adc|json!({"adc":adc,"delay_q48":"0","delay_rate_q48":"0","phase_u64":"0","phase_rate_i64":"0"})).collect::<Vec<_>>()}]})).collect::<Vec<_>>());
        let mut e = Engine::new(manifest, base.root.clone(), &models, all_pairs(16)).unwrap();
        let blocks=e.manifest.contract.selected_blocks.clone();let bins=blocks.len()*256;
        let mut durations=Vec::new();
        assert_eq!(e.selected.len(), 120);
        arm(&mut e);
        for index in 0..17 {
            let mut row = row(index, 100000, 0);
            let mut runs: Vec<ValidRun> = serde_json::from_value(row.provenance["valid_runs"].clone()).unwrap();
            for run in &mut runs {
                run.valid_inputs = vec![1;16]; run.flags = vec![0;16];
                run.contexts.push(run.contexts[0]);
                run.output_scales.push(run.output_scales[0].clone());
                run.packet_correction_flags.push(Some(1));
            }
            let seed=runs[0].clone();
            runs=blocks.iter().map(|&block| {let mut r=seed.clone();r.block=block;r}).collect();
            row.provenance["valid_runs"] = json!(runs);
            row.count = vec![16000;136*bins]; row.flags = vec![0;136*bins];
            row.sum = (0..bins).flat_map(|_| (0..16).flat_map(|i| (i..16).flat_map(move |j|
                [if i==j {1_000_000*16000} else {(10_000+i*100+j)*16000},0]))).collect();
            let timer=Instant::now();
            e.row(row).unwrap();
            durations.push(timer.elapsed().as_secs_f64()*1000.);
        }
        finish_evidence(&mut e);
        assert_eq!(e.cells.len(),120*bins);
        assert_eq!(e.validation()["passed"],true);
        for pair in all_pairs(16) {
            let s = e.snapshot_bins(pair,3164,false,Some(&BTreeSet::from([3164]))).unwrap();
            assert!(s["cells"][0]["corrected"][0].as_f64().unwrap().abs()<1e-6);
            assert_eq!(s["cells"][0]["quality"],"CANDIDATE");
        }
        let timer=Instant::now();
        let display=e.display(0,&[15],15,3164,if full {2048} else {3072},if full {4095} else {3327}).unwrap();
        let display_ms=timer.elapsed().as_secs_f64()*1000.;
        assert_eq!(display["snapshots"].as_array().unwrap().len(),136);
        let autos=display["snapshots"].as_array().unwrap().iter().filter(|s|s["pair"][0]==s["pair"][1]);
        for auto in autos { assert_eq!(auto["cells"][0]["raw"][0],1_000_000.); assert!(auto["cells"][0]["background"].is_null()); }
        if full {
            let mean=|slice:&[f64]|slice.iter().sum::<f64>()/slice.len() as f64;
            println!("BGCAL_BENCH {}",json!({"origin":"synthetic visibility; not an IQ correlation test","cpu":12,"baselines":120,"bins":bins,
                "window_ms":204.8,"training_mean_ms":mean(&durations[..8]),"validation_mean_ms":mean(&durations[8..16]),
                "candidate_ms":durations[16],"display_ms":display_ms,"row_ms":durations}));
            assert!(mean(&durations[..8])<120. && mean(&durations[8..16])<120. && durations[16]<120.,"insufficient sustained margin for 204.8 ms windows");
            assert!(durations.iter().copied().fold(0.,f64::max)<600.,"reference boundary exceeds bounded queue margin");
        }
        std::fs::remove_dir_all(&e.root).unwrap();
    }

    #[test]
    fn slow_evidence_does_not_block_rows_and_cannot_be_activated_early() {
        let mut e = setup();
        arm(&mut e);
        for n in 0..16 { e.row(row(n, 100000, 0)).unwrap(); }
        finish_evidence(&mut e);
        let (release, wait) = std::sync::mpsc::sync_channel::<()>(0);
        e.template_written = None;
        e.template_writer = Some(std::thread::spawn(move || {
            wait.recv().unwrap();
            Ok("test".into())
        }));
        assert!(e.activate(TEMPLATE).is_err());
        e.row(row(16, 100000, 0)).unwrap();
        assert_eq!(e.rows, 17);
        assert_eq!(e.status()["template_evidence"], "PENDING");
        release.send(()).unwrap();
        finish_evidence(&mut e);
        e.activate(TEMPLATE).unwrap();
        assert_eq!(e.status()["template_evidence"], "DURABLE");
        std::fs::remove_dir_all(&e.root).unwrap();
    }
}
#[derive(Clone, Default, Serialize)]
struct Check {
    raw: Fit,
    residual: Fit,
    power: f64,
}
#[derive(Clone, Serialize, Deserialize)]
struct Cell {
    pair: [usize; 2],
    bin: u32,
    state: State,
    estimate: Estimate,
}

type CellKey = (usize, usize, u32, i32, i32);

pub struct Engine {
    pub manifest: Manifest,
    pub bank: Bank,
    pub state: String,
    pub error: Option<String>,
    pub rows: u64,
    pub latest: Option<Arc<Row>>,
    pub prediction: Vec<Option<C>>,
    pub rotation: Vec<Option<C>>,
    coarse: Vec<Option<State>>,
    pub quality: Vec<&'static str>,
    pub stop: bool,
    pub reference: Option<Reference>,
    fits: BTreeMap<CellKey, Fit>,
    cells: BTreeMap<CellKey, Cell>,
    checks: BTreeMap<CellKey, Check>,
    validation_result: Option<Value>,
    actual_epoch: Option<Value>,
    selected: BTreeSet<[usize; 2]>,
    frozen: bool,
    active: bool,
    validated: BTreeSet<CellKey>,
    frozen_at: Option<Instant>,
    template_writer: Option<std::thread::JoinHandle<std::result::Result<String, String>>>,
    template_written: Option<std::result::Result<String, String>>,
    validation_sha256: Option<String>,
    pub root: PathBuf,
    pub partial_reference_rows: u64,
    pub model_rejected_rows: u64,
    last_row_ms: f64,
    max_row_ms: f64,
}
fn key(pair: [usize; 2], bin: u32, state: &State) -> CellKey {
    (pair[0], pair[1], bin, state.coarse_i, state.coarse_j)
}
fn key_text(k: &CellKey) -> String {
    format!("{}:{}:{}:{}:{}",k.0,k.1,k.2,k.3,k.4)
}
fn pair_index(n: usize, i: usize, j: usize) -> usize {
    i * n - i * (i.saturating_sub(1)) / 2 + j - i
}

impl Engine {
    pub fn new(
        manifest: Manifest,
        root: PathBuf,
        models: &Value,
        pairs: Vec<[usize; 2]>,
    ) -> Result<Self> {
        manifest.validate()?;
        ensure!(
            manifest.row_bytes() <= 16 * 1024 * 1024,
            "bgcal raw row exceeds 16 MiB queue budget"
        );
        let n = manifest.contract.inputs.len();
        let selected: BTreeSet<_> = pairs.into_iter().collect();
        ensure!(
            !selected.is_empty()
                && selected.iter().all(|[i, j]| i < j && *j < n)
                && selected.len().saturating_mul(manifest.contract.bins().len()) <= MAX_REFERENCE_CELLS,
            "invalid correction pairs"
        );
        let mut bank = Bank::default();
        bank.ingest(models)?;
        Ok(Self {
            manifest,
            bank,
            state: "PREPARED".into(),
            error: None,
            rows: 0,
            latest: None,
            prediction: vec![],
            rotation: vec![],
            coarse: vec![],
            quality: vec![],
            stop: false,
            reference: None,
            fits: BTreeMap::new(),
            cells: BTreeMap::new(),
            checks: BTreeMap::new(),
            validation_result: None,
            actual_epoch: None,
            selected,
            frozen: false,
            active: false,
            frozen_at: None,
            template_writer: None,
            template_written: None,
            validation_sha256: None,
            root,
            partial_reference_rows: 0,
            model_rejected_rows: 0,
            last_row_ms: 0.,
            max_row_ms: 0.,
            validated: BTreeSet::new(),
        })
    }
    pub fn reference(&mut self, r: Reference) -> Result<Value> {
        self.poll_template_writer()?;
        ensure!(self.template_writer.is_none(), "prior template evidence is still being persisted");
        r.policy.validate()?;
        xengine_output::visibility::uuid_bytes(&r.template_id)?;
        ensure!(
            r.source_off
                && r.source_evidence.is_object()
                && !r.source_evidence.as_object().unwrap().is_empty(),
            "reference requires confirmed source-OFF evidence"
        );
        ensure!(
            r.background_epoch.is_object() && !r.background_epoch.as_object().unwrap().is_empty(),
            "explicit initialization/calibration epoch required"
        );
        let (start, end) = self.manifest.window()?;
        let a = decimal(&r.start_sample0)?;
        let b = decimal(&r.train_end_sample0)?;
        let d = decimal(&r.validation_end_sample0)?;
        ensure!(
            a >= start && a < b && b < d && d <= end
                && r.retrain_after_seconds <= 604800,
            "invalid reference range or reminder interval"
        );
        ensure!(
            self.latest.as_ref().is_none_or(|row| a >= row.end),
            "reference cannot fit historical or validation data"
        );
        ensure!(
            self.reference
                .as_ref()
                .is_none_or(|prior| prior.template_id != r.template_id),
            "template identity cannot be reused"
        );
        ensure!(
            !self
                .root
                .join("templates")
                .join(format!("{}.json", r.template_id))
                .exists(),
            "template already exists"
        );
        self.reference = Some(r);
        self.fits.clear();
        self.cells.clear();
        self.checks.clear();
        self.validation_result = None;
        self.validated.clear();
        self.actual_epoch = None;
        self.frozen = false;
        self.active = false;
        self.frozen_at = None;
        self.template_written = None;
        self.validation_sha256 = None;
        self.state = "REFERENCE_ARMED".into();
        self.error = None;
        Ok(self.status())
    }
    pub fn invalidate(&mut self, reason: &str) {
        self.active = false;
        self.state = "INVALIDATED".into();
        self.error = Some(reason.into());
        self.prediction.fill(None);
        self.quality.fill("INVALIDATED");
    }
    pub fn activate(&mut self, template: &str) -> Result<Value> {
        self.poll_template_writer()?;
        ensure!(!self.reference.as_ref().is_some_and(|r|r.inspection_only),"inspection-only reference cannot be activated");
        ensure!(matches!(self.template_written, Some(Ok(_))), "frozen template evidence is not durable yet");
        ensure!(
            self.reference
                .as_ref()
                .is_some_and(|r| r.template_id == template)
                && self.state == "VALIDATED",
            "independent validation has not passed for this template"
        );
        let policy = self.reference.as_ref().unwrap().policy;
        self.validated = self
            .checks
            .iter()
            .filter(|(_, ch)| policy.evaluate(ch).2)
            .map(|(key, _)| key.clone())
            .collect();
        self.active = true;
        self.state = "ACTIVE".into();
        Ok(self.status())
    }
    fn reminder_due(&self) -> bool {
        self.latest.as_ref().is_some_and(|row| self.reminder_due_at(row.end))
    }
    pub(crate) fn reminder_due_at(&self, sample: u64) -> bool {
        self.reference
            .as_ref()
            .is_some_and(|r| {
                r.retrain_after_seconds > 0 && decimal(&r.train_end_sample0)
                    .is_ok_and(|end| sample.saturating_sub(end) >= r.retrain_after_seconds * 320_000_000)
            })
    }
    pub(crate) fn epoch(&self, runs: &[ValidRun]) -> Result<Value> {
        let mut boards: BTreeMap<u16, Value> = BTreeMap::new();
        for run in runs {
            for (bi, b) in self.manifest.contract.boards.iter().enumerate() {
                let Some(ctx) = run.contexts.get(bi).and_then(Option::as_ref) else {
                    continue;
                };
                if !self
                    .manifest
                    .contract
                    .inputs
                    .iter()
                    .enumerate()
                    .any(|(i, input)| input.board_id == b.board_id && run.valid_inputs[i] != 0)
                {
                    continue;
                }
                let scale = run
                    .output_scales
                    .get(bi)
                    .and_then(Option::as_ref)
                    .context("actual scale missing")?;
                // Segment/revision rollovers are normal. Reset/session, source and
                // scale/configuration changes are not interchangeable calibrations.
                let value = json!({"independent":ctx.independent,"source_epoch":ctx.source_epoch.to_string(),"source_model_id":ctx.source_model_id.to_string(),"crc":ctx.configuration_crc32,"scale":scale});
                if let Some(old) = boards.insert(b.board_id, value.clone()) {
                    ensure!(old == value, "epoch changed within integration");
                }
            }
        }
        ensure!(
            boards.len() == self.manifest.contract.boards.len(),
            "incomplete board epoch support"
        );
        Ok(
            json!({"boards":boards,"receiver_session_id":self.manifest.receiver_session_id,"owner_generation":self.manifest.contract.owner_generation}),
        )
    }
    /// Replay uses exactly the same hardware epoch and model support checks
    /// as live preview. It never starts a trainer or writes a new reference.
    pub(crate) fn restore_cells(&mut self, artifact: &Value, report: &Value, candidate: bool) -> Result<()> {
        let epoch = &artifact["actual_epoch"];
        ensure!(epoch.is_object(), "missing training epoch");
        let list = artifact["cells"].as_array().context("template cells missing")?;
        let mask = hex::decode(report["validated_bitmap_hex"].as_str().context("missing validation mask")?)?;
        ensure!(!list.is_empty() && list.len() <= MAX_REFERENCE_CELLS && mask.len() == list.len().div_ceil(8), "invalid template dimensions");
        for (i, row) in list.iter().enumerate() {
            let cell: Cell = serde_json::from_value(row.clone())?;
            let k = key(cell.pair, cell.bin, &cell.state);
            ensure!(self.cells.insert(k,cell).is_none(), "duplicate cell");
            if mask[i/8] & (1 << (i%8)) != 0 { self.validated.insert(k); }
        }
        self.frozen = true;
        self.actual_epoch = Some(epoch.clone());
        self.active = !candidate;
        self.state = if candidate {"CANDIDATE"} else {"ACTIVE"}.into();
        Ok(())
    }

    fn freeze(&mut self) -> Result<()> {
        for (k, fit) in &self.fits {
            if let Some(estimate) = fit.estimate(self.reference.as_ref().unwrap().policy.min_rows) {
                self.cells.insert(
                    *k,
                    Cell {
                        pair: [k.0, k.1],
                        bin: k.2,
                        state: State {
                            coarse_i: k.3,
                            coarse_j: k.4,
                        },
                        estimate,
                    },
                );
            }
        }
        ensure!(
            !self.cells.is_empty(),
            "reference has no identifiable cells"
        );
        self.fits.clear();
        self.frozen = true;
        self.frozen_at = Some(Instant::now());
        self.state = "VALIDATING".into();
        // Freeze the small typed snapshot here. Serialization, hashing and
        // fsync must not block intake of the independent holdout windows.
        ensure!(self.template_writer.is_none(), "template writer already busy");
        let r = self.reference.as_ref().unwrap().clone();
        let cells = self.cells.values().cloned().collect::<Vec<_>>();
        let manifest_sha256 = self.manifest.sha256()?;
        let manifest = self.manifest.clone();
        let actual_epoch = self.actual_epoch.clone();
        let path = self.root.join("templates").join(format!("{}.json", r.template_id));
        self.template_writer = Some(std::thread::Builder::new().name("bgcal-evidence".into()).spawn(move || {
            // Linux nice is per thread; inherit the bgcal CPU affinity.
            unsafe { libc::setpriority(libc::PRIO_PROCESS, 0, 19); }
            let persist = || -> Result<String> {
                let artifact = json!({"schema":"bgcal.template.v2","manifest":manifest,"reference":r,"manifest_sha256":manifest_sha256,"actual_epoch":actual_epoch,"cells":cells,"training_only":true,
                    "model_arithmetic":"RTL Q48/Q16 rounding; within-state linear phasor sum; fine quantization phase error <= 4.8e-5 rad per pair; finite CORDIC/IQ rounding qualified by holdout"});
                let sha = digest(&artifact)?;
                super::atomic_json(&path, &json!({"sha256":sha,"template":artifact}))?;
                Ok(sha)
            };
            persist().map_err(|e| format!("{e:#}"))
        })?);
        Ok(())
    }
    fn poll_template_writer(&mut self) -> Result<()> {
        if self.template_writer.as_ref().is_some_and(|w| w.is_finished()) {
            self.template_written = Some(self.template_writer.take().unwrap().join()
                .unwrap_or_else(|_| Err("template evidence worker panicked".into())));
        }
        if let Some(Err(error)) = &self.template_written {
            anyhow::bail!("template evidence persistence failed: {error}");
        }
        Ok(())
    }
    fn predict(&self, pair: [usize; 2], bin: u32, support: &[Support], count: u64) -> Option<C> {
        let mut y = C::default();
        let mut n = 0;
        for s in support {
            let key = key(pair, bin, &s.state);
            if self.active && !self.validated.contains(&key) {
                return None;
            }
            y += self.cells.get(&key)?.estimate.predict(s.u)? * s.spectra as f64;
            n += s.spectra;
        }
        if n != count || n == 0 {
            None
        } else {
            Some(y / n as f64)
        }
    }
    pub fn row(&mut self, row: Row) -> Result<()> {
        let row_timer=Instant::now();
        self.poll_template_writer()?;
        ensure!(
            self.latest
                .as_ref()
                .is_none_or(|last| row.start == last.end),
            "visibility integration gap"
        );
        xengine_output::node_pipeline::validate_coverage(&self.manifest.contract, &row)?;
        let runs: Vec<ValidRun> = serde_json::from_value(row.provenance["valid_runs"].clone())?;
        let epoch = self.epoch(&runs);
        if let Ok(epoch) = &epoch {
            if self.actual_epoch.as_ref().is_some_and(|e| e != epoch) {
                self.invalidate("received initialization/source/configuration/scale epoch differs");
            }
            if self.actual_epoch.is_none() && self.reference.is_some() {
                self.actual_epoch = Some(epoch.clone());
            }
        }
        let train = self.reference.as_ref().is_some_and(|r| {
            row.start >= decimal(&r.start_sample0).unwrap()
                && row.end <= decimal(&r.train_end_sample0).unwrap()
        }) && !self.frozen
            && self.state != "INVALIDATED";
        if self
            .reference
            .as_ref()
            .is_some_and(|r| row.start >= decimal(&r.train_end_sample0).unwrap())
            && !self.frozen
            && self.state != "INVALIDATED"
        {
            if let Err(e) = self.freeze() {
                self.invalidate(&format!("{e:#}"));
            }
        }
        let validate = self.reference.as_ref().is_some_and(|r| {
            row.start >= decimal(&r.train_end_sample0).unwrap()
                && row.end <= decimal(&r.validation_end_sample0).unwrap()
        }) && self.frozen
            && self.state == "VALIDATING";
        if train {
            self.state = "TRAINING".into();
        }
        let c = &self.manifest.contract;
        let bins = c.bins();
        let np = c.pairs().len();
        let n = c.inputs.len();
        let mut predictions = vec![None; row.count.len()];
        let mut rotations = vec![None; row.count.len()];
        let mut coarse_states = vec![None; row.count.len()];
        let mut quality = vec!["NOT_SELECTED"; row.count.len()];
        let mut model_reject = false;
        for &pair in &self.selected {
            let [i, j] = pair;
            let p = pair_index(n, i, j);
            let mut independent_support = BTreeMap::<usize, Vec<Support>>::new();
            for (channel, &bin) in bins.iter().enumerate() {
                let ix = channel * np + p;
                let count = row.count[ix];
                quality[ix] = "NO_REFERENCE";
                if count == 0 || row.flags[ix] != 0 {
                    let transition =
                        runs.iter()
                            .filter(|r| u32::from(r.block) == bin / 256)
                            .any(|r| {
                                r.packet_correction_flags
                                    .iter()
                                    .flatten()
                                    .any(|f| f & 6 != 0 && f & !7 == 0)
                            });
                    quality[ix] = if transition {
                        "MODEL_TRANSITION"
                    } else {
                        "INVALID_SUPPORT"
                    };
                    continue;
                }
                let mut support = Vec::new();
                let mut failed = false;
                for (run_index, run) in runs.iter().enumerate().filter(|(_, r)| {
                    u32::from(r.block) == bin / 256
                        && r.valid_inputs[i] != 0
                        && r.valid_inputs[j] != 0
                }) {
                    if let Some(support_run) = independent_support.get(&run_index) {
                        support.extend_from_slice(support_run);
                        continue;
                    }
                    match self.bank.support(c, run, i, j, bin) {
                        Ok(s) => {
                            if s.iter().all(|part| part.frequency_independent) {
                                independent_support.insert(run_index, s.clone());
                            }
                            support.extend(s);
                        },
                        Err(_) => {
                            failed = true;
                            break;
                        }
                    }
                }
                if failed
                    || epoch.is_err()
                    || support.iter().map(|s| s.spectra).sum::<u64>() != count
                {
                    quality[ix] = "MODEL_UNCOVERED";
                    model_reject = true;
                    continue;
                }
                let y = C::new(row.sum[ix * 2] as f64, row.sum[ix * 2 + 1] as f64) / count as f64;
                let u = support.iter().map(|s| s.u * s.spectra as f64).sum::<C>() / count as f64;
                rotations[ix] = Some(u);
                let single_state = support.first().filter(|first| support.iter().all(|s|s.state==first.state)).map(|s|&s.state);
                if let Some(state) = single_state {
                    coarse_states[ix] = Some(state.clone());
                }
                if train && epoch.is_ok() && single_state.is_some() {
                    ensure!(
                        self.fits.len() < MAX_REFERENCE_CELLS
                            || self.fits.contains_key(&key(pair, bin, &support[0].state)),
                        "background fit memory budget exceeded"
                    );
                    self.fits
                        .entry(key(pair, bin, &support[0].state))
                        .or_default()
                        .add(u, y, count);
                }
                let predicted = if self.frozen { self.predict(pair, bin, &support, count) } else { None };
                if let Some(bg) = predicted {
                    quality[ix] = "CANDIDATE";
                    if self.state != "INVALIDATED" {
                        predictions[ix] = Some(bg);
                    }
                    if self.active {
                        quality[ix] = "APPLIED";
                    }
                    if validate && single_state.is_some() {
                        // Autos are usable for normalization only with the exact
                        // same joint time support (equal intersection cardinality).
                        let ai = channel * np + pair_index(n, i, i);
                        let aj = channel * np + pair_index(n, j, j);
                        if row.count[ai] == count
                            && row.count[aj] == count
                            && row.flags[ai] == 0
                            && row.flags[aj] == 0
                        {
                            let power = (row.sum[ai * 2] as f64 * row.sum[aj * 2] as f64)
                                .max(0.)
                                .sqrt()
                                / count as f64;
                            let chk = self
                                .checks
                                .entry(key(pair, bin, &support[0].state))
                                .or_default();
                            chk.raw.add(u, y, count);
                            chk.residual.add(u, y - bg, count);
                            chk.power += power * count as f64;
                        }
                    }
                } else if self.frozen {
                    quality[ix] = "STATE_UNCOVERED";
                }
            }
        }
        if train
            && self
                .reference
                .as_ref()
                .is_some_and(|r| row.end == decimal(&r.train_end_sample0).unwrap())
        { /* frozen on first holdout row */
        }
        if !train && !validate && self.reference.is_some() && !self.frozen {
            self.partial_reference_rows += 1;
        }
        if model_reject {
            self.model_rejected_rows += 1;
        }
        self.prediction = predictions;
        self.rotation = rotations;
        self.coarse = coarse_states;
        self.quality = quality;
        self.rows += 1;
        self.latest = Some(Arc::new(row));
        if self.state == "VALIDATING"
            && self.reference.as_ref().is_some_and(|r| {
                self.latest.as_ref().unwrap().end >= decimal(&r.validation_end_sample0).unwrap()
            })
        {
            let report = self.validation();
            let ok = report["passed"] == true;
            self.validation_result = Some(report.clone());
            // Preserve the independent decision for every fitted state. Only
            // diagnostic summaries are returned over the control plane.
            let mut stored = report;
            let mut bits = vec![0u8; self.cells.len().div_ceil(8)];
            let policy = self.reference.as_ref().unwrap().policy;
            for (i, key) in self.cells.keys().enumerate() {
                if self.checks.get(key).is_some_and(|ch| policy.evaluate(ch).2) {
                    bits[i / 8] |= 1 << (i % 8);
                }
            }
            stored["validated_bitmap_hex"] = json!(hex::encode(bits));
            stored["manifest_sha256"] = json!(self.manifest.sha256()?);
            let hash = digest(&stored)?;
            stored["validation_sha256"] = json!(hash);
            super::atomic_json(
                &self.root.join("validation").join(format!(
                    "{}.json",
                    self.reference.as_ref().unwrap().template_id
                )),
                &stored,
            )?;
            self.validation_sha256 = Some(hash);
            self.state = if ok { "VALIDATED" } else { "VALIDATION_FAILED" }.into();
        }
        if self.rows.is_multiple_of(32) {
            self.bank
                .prune(&self.manifest.contract, self.latest.as_ref().unwrap().start);
        }
        self.last_row_ms=row_timer.elapsed().as_secs_f64()*1000.;
        self.max_row_ms=self.max_row_ms.max(self.last_row_ms);
        Ok(())
    }
    pub fn validation(&self) -> Value {
        if let Some(report) = &self.validation_result { return report.clone(); }
        let policy = self.reference.as_ref().map(|r| r.policy).unwrap_or_default();
        let diagnostics = [3073, 3134, 3163, 3164, 3165, 3182, 3328, 3800];
        let mut cells = Vec::new();
        let mut passed = true;
        for &pair in &self.selected {
            for bin in diagnostics {
                if !self.manifest.contract.bins().contains(&bin) {
                    continue;
                }
                let checks = self
                    .checks
                    .range((pair[0],pair[1],bin,i32::MIN,i32::MIN)..=(pair[0],pair[1],bin,i32::MAX,i32::MAX))
                    .collect::<Vec<_>>();
                if checks.is_empty() {
                    passed = false;
                    cells.push(json!({"pair":pair,"bin":bin,"passed":false,"reason":"NO_INDEPENDENT_HOLDOUT"}));
                    continue;
                }
                for (k, ch) in checks {
                    let (raw, corrected, ok) = policy.evaluate(ch);
                    passed &= ok;
                    cells.push(json!({"key":key_text(k),"raw_coherent_bound":raw,"corrected_coherent_bound":corrected,"rows":ch.raw.rows.to_string(),"passed":ok}));
                }
            }
        }
        let absent = self
            .cells
            .iter()
            .filter(|(key, cell)| {
                diagnostics.contains(&cell.bin) && !self.checks.contains_key(*key)
            })
            .count();
        json!({"schema":"bgcal.validation.v1","policy":policy,"template_id":self.reference.as_ref().map(|r|&r.template_id),"passed":passed && !cells.is_empty() && absent==0,"cells":cells,"unvalidated_diagnostic_states":absent,"validated_cells":self.checks.values().filter(|ch|policy.evaluate(ch).2).count(),
            "qualification":"independent complex-background engineering gate; delay-FFT and source-on gates are separate","template_frozen":self.frozen})
    }
    pub fn status(&self) -> Value {
        json!({"schema":"bgcal.status.v1","policy_version":2,"age_policy":"reminder_only",
            "retraining_suggested":self.reminder_due(),
            "template_sha256":self.template_written.as_ref().and_then(|v|v.as_ref().ok()),
            "validation_sha256":self.validation_sha256,"product_schema":SCHEMA,"state":self.state,
            "error":self.error,"receiving":!self.stop && self.rows>0,"rows_received":self.rows.to_string(),
            "stream_id":self.manifest.stream_id,"observation_id":self.manifest.observation_id,"receiver_session_id":self.manifest.receiver_session_id,"owner_id":self.manifest.owner_id,"owner_generation":self.manifest.contract.owner_generation,
            "manifest_sha256":self.manifest.sha256().ok(),"template_id":self.reference.as_ref().map(|r|&r.template_id),"reference":self.reference,"inspection_only":self.reference.as_ref().is_some_and(|r|r.inspection_only),
            "template_cells":self.cells.len(),"template_evidence":match &self.template_written {Some(Ok(_))=>"DURABLE",Some(Err(_))=>"FAILED",None if self.template_writer.is_some()=>"PENDING",None=>"NOT_FROZEN"},"selected_pairs":self.selected,"active":self.active,"frozen":self.frozen,"age_seconds":self.latest.as_ref().zip(self.reference.as_ref()).map(|(row,r)|row.end.saturating_sub(decimal(&r.train_end_sample0).unwrap()) as f64/320e6),
            "latest_start_sample0":self.latest.as_ref().map(|r|r.start.to_string()),"latest_end_sample0":self.latest.as_ref().map(|r|r.end.to_string()),"last_row_ms":self.last_row_ms,"max_row_ms":self.max_row_ms,
            "model_rejected_rows":self.model_rejected_rows.to_string(),"partial_reference_rows":self.partial_reference_rows.to_string(),"validation":self.validation_result})
    }
    #[cfg(test)]
    pub fn snapshot(&self, pair: [usize; 2], focus: u32, full: bool) -> Result<Value> {
        self.snapshot_bins(pair, focus, full, None)
    }
    pub fn display(&self, reference: usize, targets: &[usize], primary: usize, focus: u32, from: u32, to: u32) -> Result<Value> {
        let n = self.manifest.contract.inputs.len();
        ensure!(reference < n && primary < n && targets.len() <= 256 && targets.iter().all(|t| *t < n) && focus < 4096 && from <= to && to < 4096, "invalid calibrated display selection");
        let bins = self.manifest.contract.bins().into_iter().filter(|b| *b >= from && *b <= to).collect::<Vec<_>>();
        let stride = bins.len().div_ceil(512).max(1);
        let spectrum = bins.into_iter().step_by(stride).collect::<BTreeSet<_>>();
        let point = BTreeSet::from([focus]);
        let primary_pair = [reference.min(primary), reference.max(primary)];
        let mut pairs = self.selected.clone();
        pairs.extend(targets.iter().map(|t| [reference.min(*t), reference.max(*t)]));
        pairs.insert(primary_pair);
        pairs.extend((0..n).map(|i| [i, i]));
        let mut snapshots = Vec::new();
        for pair in pairs {
            let mut selection = point.clone();
            if pair == primary_pair { selection.extend(&spectrum); }
            snapshots.push(self.snapshot_bins(pair, focus, true, Some(&selection))?);
        }
        let row = self.latest.as_ref().context("no visibility row yet")?;
        Ok(json!({"schema":"bgcal.display.v1","observation_id":self.manifest.observation_id,"receiver_session_id":self.manifest.receiver_session_id,"owner_generation":self.manifest.contract.owner_generation,
            "start_sample0":row.start.to_string(),"end_sample0":row.end.to_string(),"sequence":row.dump_index.to_string(),"state":self.state,"applied":self.active,
            "template_id":self.reference.as_ref().map(|r|&r.template_id),"spectrum_stride":stride,"available_pairs":self.selected,"snapshots":snapshots}))
    }
    pub fn snapshot_bins(
        &self,
        pair: [usize; 2],
        focus: u32,
        full: bool,
        selection: Option<&BTreeSet<u32>>,
    ) -> Result<Value> {
        let row = self.latest.as_ref().context("no visibility row yet")?;
        let n = self.manifest.contract.inputs.len();
        let [i, j] = pair;
        ensure!(i <= j && j < n, "invalid preview pair");
        let p = pair_index(n, i, j);
        let np = n * (n + 1) / 2;
        let bins = self.manifest.contract.bins();
        let step = if full { 1 } else { bins.len().div_ceil(512) };
        let mut values = Vec::new();
        for (channel, &bin) in bins.iter().enumerate().filter(|(ch, bin)| {
            selection.map_or(ch.is_multiple_of(step) || **bin == focus, |set| {
                set.contains(bin)
            })
        }) {
            let ix = channel * np + p;
            let count = row.count[ix];
            let raw = if count == 0 {
                None
            } else {
                Some(C::new(row.sum[ix * 2] as f64, row.sum[ix * 2 + 1] as f64) / count as f64)
            };
            let bg = self.prediction.get(ix).copied().flatten();
            let corrected = raw.zip(bg).map(|(r, b)| r - b);
            let ai = channel * np + pair_index(n, i, i);
            let aj = channel * np + pair_index(n, j, j);
            let power = if count > 0 && row.count[ai] == count && row.count[aj] == count {
                Some(
                    (row.sum[ai * 2] as f64 * row.sum[aj * 2] as f64)
                        .max(0.)
                        .sqrt()
                        / count as f64,
                )
            } else {
                None
            };
            values.push(json!({"bin":bin,"count":count.to_string(),"raw":raw,"background":bg,"corrected":corrected,"rotation":self.rotation.get(ix).copied().flatten(),"coarse":self.coarse.get(ix).and_then(Option::as_ref),"power":power,"raw_flags":row.flags[ix],"quality":self.quality.get(ix),
                "raw_coherence":raw.zip(power).filter(|(_,p)|*p>0.).map(|(v,p)|v.norm()/p),"corrected_coherence":corrected.zip(power).filter(|(_,p)|*p>0.).map(|(v,p)|v.norm()/p)}));
        }
        Ok(
            json!({"schema":SCHEMA,"stream_id":self.manifest.stream_id,"observation_id":self.manifest.observation_id,"receiver_session_id":self.manifest.receiver_session_id,"template_id":self.reference.as_ref().map(|r|&r.template_id),"state":self.state,
            "start_sample0":row.start.to_string(),"end_sample0":row.end.to_string(),"dump_index":row.dump_index.to_string(),"integration_revision":row.provenance["integration_revision"],"pair":pair,"orientation":"Xi*conj(Xj)","focus_bin":focus,"cells":values,"applied":self.active,"age_seconds":self.reference.as_ref().map(|r|row.end.saturating_sub(decimal(&r.train_end_sample0).unwrap()) as f64/320e6)}),
        )
    }
}
