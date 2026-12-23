use crate::{
    fit::{Coefficients, Estimate, Fit},
    model::{Bank, State},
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

mod grid;
use grid::Grid;
mod compute;
mod delay;
mod review;

pub const SCHEMA: &str = "xengine.calibrated-visibility.v1";
// 16 inputs have 120 cross-correlations. Reserve eight extra rows of
// 4096 cells for alternate delay states, with a hard bound on total fits.
pub const MAX_REFERENCE_CELLS: usize = 128 * 4096;
pub fn all_pairs(inputs: usize) -> Vec<[usize; 2]> {
    (0..inputs).flat_map(|i| (i + 1..inputs).map(move |j| [i, j])).collect()
}

/// Freeze the operator's policy with the template. Per-cell and diagnostic
/// validation must use exactly the same thresholds.
#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct ValidationPolicy {
    pub min_rows: u64,
    pub detection_sigma: f64,
    pub residual_max: f64,
    pub raw_threshold: f64,
    pub residual_ratio: f64,
}

impl Default for ValidationPolicy {
    fn default() -> Self {
        Self { min_rows: 8, detection_sigma:6., residual_max: 0.01, raw_threshold: 0.02, residual_ratio: 0.2 }
    }
}

impl ValidationPolicy {
    fn validate(self) -> Result<()> {
        ensure!((2..=1_000_000).contains(&self.min_rows) && (1.0..=100.).contains(&self.detection_sigma)
            && [self.residual_max, self.raw_threshold, self.residual_ratio]
                .iter().all(|v| (0.0..=1.0).contains(v)), "invalid validation policy");
        Ok(())
    }

    fn evaluate(self, ch: &Check) -> (Option<f64>, Option<f64>, bool) {
        let power = ch.power / ch.raw.weight;
        let coherent = |f: &Fit| {
            // Holdout must constrain B even when the window nearly cancels it.
            let upstream = f.upstream(self.min_rows)?.k.norm();
            let bound = match f.coefficients(self.min_rows) {
                Some(e) => e.q.norm() + e.k.norm(),
                // Slow tracking cannot separate two terms. Check both the
                // de-rotated and fixed projections without refitting the template.
                None => (f.y / f.weight).norm(),
            };
            let value = bound.max(upstream) / power;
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
    #[serde(default)]
    pub weight_end_sample0: Option<String>,
    pub validation_end_sample0: String,
    pub background_epoch: Value,
    #[serde(default)]
    pub inspection_only: bool,
    /// Zero disables reminders. Legacy requests supply the old field name.
    #[serde(default, alias = "max_age_seconds")]
    pub retrain_after_seconds: u64,
}

#[cfg(test)]
mod throughput;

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
            science: json!({"consumer_role":"bgcal","receiver_session_id":OBS,"receiver_observation_id":OBS,"spectrum_origin_sample0":"0"}),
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
                payload_format: 0,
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
            weight_end_sample0:None,
            validation_end_sample0: (16 * 4096u64 * 16000).to_string(),
            background_epoch: json!({"init":"unit-test"}),
            inspection_only: false,
            retrain_after_seconds: 300,
        })
        .unwrap();
    }
    #[test]
    fn gaps_abort_each_stage_and_allow_new_reference(){
        for (n,stage) in [(0,"A"),(8,"B"),(12,"C")]{
            let mut e=setup();arm(&mut e);
            let mut r=e.reference.clone().unwrap();
            e.reference.as_mut().unwrap().weight_end_sample0=Some(row(12,0,0).start.to_string());
            let lost=row(n,0,0);
            e.gap(lost.start,lost.end,"UDP").unwrap();
            assert_eq!(e.state,"TRAINING_FAILED");
            assert_eq!(e.status()["training_failure"]["stage"],stage);
            e.row(row(n+1,100000,0)).unwrap();
            r.template_id="e5100000-0000-4000-8000-000000000055".into();
            r.start_sample0=row(20,0,0).start.to_string();
            r.train_end_sample0=row(28,0,0).start.to_string();
            r.validation_end_sample0=row(36,0,0).start.to_string();
            e.reference(r).unwrap();assert_eq!(e.state,"REFERENCE_ARMED");
        }
    }
    #[test]
    fn receiver_template_ignores_dac_changes_but_legacy_binding_stays_strict() {
        let mut e = setup();
        let runs = |epoch| serde_json::from_value::<Vec<ValidRun>>(
            row(0, 100000, epoch).provenance["valid_runs"].clone()
        ).unwrap();
        let mut mixed = runs(0);
        let mut changed = runs(42);
        changed[0].contexts[0].as_mut().unwrap().source_model_id = 3;
        mixed.extend(changed);
        let mut identity = e.epoch(&mixed).unwrap();
        assert_eq!(identity, e.epoch(&runs(0)).unwrap());
        for board in identity["boards"].as_object_mut().unwrap().values_mut() {
            board["source_epoch"] = json!("0");
            board["source_model_id"] = json!("0");
        }
        e.actual_epoch = Some(identity);
        assert!(e.epoch(&mixed).is_err());
    }

    #[test]
    fn quantization_format_and_each_shift_bind_the_background_epoch() {
        let e = setup();
        let mut runs: Vec<ValidRun> =
            serde_json::from_value(row(0, 100000, 0).provenance["valid_runs"].clone()).unwrap();
        let original = e.epoch(&runs).unwrap();
        let scale = runs[0].output_scales[0].as_mut().unwrap();
        scale.payload_format = 1;
        scale.scale_mode = 0x101;
        scale.scale_id = 0x76543210;
        let iq8 = e.epoch(&runs).unwrap();
        assert_ne!(original, iq8);
        let mut iq4 = runs.clone();
        iq4[0].output_scales[0].as_mut().unwrap().payload_format = 2;
        assert_ne!(iq8, e.epoch(&iq4).unwrap());
        assert!(e.epoch(&[runs[0].clone(), iq4[0].clone()]).is_err());
        for adc in 0..8 {
            let mut changed = runs.clone();
            changed[0].output_scales[0].as_mut().unwrap().scale_id ^= 1 << (4 * adc);
            assert_ne!(iq8, e.epoch(&changed).unwrap());
        }
    }
    #[test]
    fn active_gap_hides_preview_and_keeps_template(){
        let mut e=setup();arm(&mut e);
        for n in 0..16 {e.row(row(n,100000,0)).unwrap();}
        finish_evidence(&mut e);e.activate(TEMPLATE).unwrap();
        let digest=e.status()["template_sha256"].clone();
        let lost=row(16,0,0);
        e.gap(lost.start,lost.end,"UDP").unwrap();
        assert!(e.snapshot([0,1],3164,false).is_err());
        e.row(row(17,100000,0)).unwrap();
        assert!(e.active && e.frozen);
        assert_eq!(e.status()["template_sha256"],digest);
        assert!(e.snapshot([0,1],3164,false).is_ok());
        std::fs::remove_dir_all(e.root).unwrap();
    }
    #[test]
    fn holdout_never_refits_and_dac_epoch_is_independent() {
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
            .iter()
            .all(|(_,_,c)| (c.coefficients.k.re - 100000.).abs() < 1e-8));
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
        assert!(e.active);
        let mut changed = row(18, 100000, 42);
        changed.provenance["valid_runs"][0]["output_scales"][0]["scale_id"] = json!(12345);
        e.row(changed).unwrap();
        assert_eq!(e.state, "INVALIDATED");
        assert!(!e.active);
        assert!(e.prediction.iter().all(Option::is_none));
        std::fs::remove_dir_all(&e.root).unwrap();
    }
    #[test]
    fn bad_non_diagnostic_bin_stays_masked_in_live_and_replayed_rows() {
        let mut live = setup();
        arm(&mut live);
        // A single contaminated channel in block 12 must not taint its neighbours.
        let bad = live.bins.iter().position(|&bin| bin == 3166).unwrap();
        for n in 0..16 {
            let mut r = row(n, 100000, 0);
            if n >= 8 {
                r.sum[2 * (bad * 3 + 1)] = 300000 * 16000;
            }
            live.row(r).unwrap();
        }
        finish_evidence(&mut live);
        live.activate(TEMPLATE).unwrap();
        let read = |dir: &str| -> Value {
            let file = live.root.join(dir).join(format!("{TEMPLATE}.json"));
            serde_json::from_slice(&std::fs::read(file).unwrap()).unwrap()
        };
        let mut replay = setup();
        replay.restore_cells(&read("templates")["template"], &read("validation"), false).unwrap();
        for e in [&mut live, &mut replay] {
            e.row(row(16, 102000, 0)).unwrap();
            let display = e.snapshot([0, 1], 3166, true).unwrap();
            let cells = display["cells"].as_array().unwrap();
            for (i, cell) in cells.iter().enumerate() {
                if i == bad {
                    assert_eq!(cell["quality"], "STATE_UNCOVERED");
                    assert!(cell["corrected"].is_null());
                } else {
                    assert_eq!(cell["quality"], "APPLIED");
                    assert_eq!(cell["corrected"][0], 2000.);
                }
            }
        }
        std::fs::remove_dir_all(&live.root).unwrap();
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
        assert!(e.cells.iter().all(|(_,_,c)| c.coefficients.k.re == 100000.));
        finish_evidence(&mut e);
        std::fs::remove_dir_all(&e.root).unwrap();
    }

    #[test]
    fn changed_compensation_transfers_live_and_replay_but_not_legacy() {
        let mut live = setup();
        arm(&mut live);
        for n in 0..16 { live.row(row(n, 100000, 0)).unwrap(); }
        finish_evidence(&mut live);
        live.activate(TEMPLATE).unwrap();
        let read = |dir: &str| -> Value {
            let path = live.root.join(dir).join(format!("{TEMPLATE}.json"));
            serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap()
        };
        let mut artifact = read("templates")["template"].clone();
        let report = read("validation");
        let mut replay = setup();
        replay.restore_cells(&artifact, &report, false).unwrap();
        let mut legacy = setup();
        artifact["schema"] = json!("bgcal.template.v2");
        artifact.as_object_mut().unwrap().remove("reference_frame");
        for cell in artifact["cells"].as_array_mut().unwrap() {
            let e = &mut cell["estimate"];
            e["q"] = e["k"].clone();
            e["k"] = json!([0.,0.]);
            e["static_u"] = json!([1.,0.]);
        }
        legacy.restore_cells(&artifact, &report, false).unwrap();
        let mut next = fixture_models();
        let seg = &mut next["segments"][0];
        seg["segment_id"] = json!("2");
        seg["channels"][1]["delay_q48"] = json!((5u64 << 46).to_string());
        seg["channels"][1]["phase_u64"] = json!((1u64 << 62).to_string());
        for e in [&mut live, &mut replay, &mut legacy] {
            e.bank.ingest(&next).unwrap();
            let mut r = row(16, 100000, 0);
            r.provenance["valid_runs"][0]["contexts"][0]["correction_id"] = json!(2);
            e.row(r).unwrap();
            if e.upstream {
                assert_eq!(e.applied_cells, Some(256));
                for (i, &bin) in e.bins.iter().enumerate() {
                    let turns = (bin as f64 - 4096.) * 1.25 / 4096. - 0.25;
                    let expected = C::from_polar(100000., std::f64::consts::TAU * turns);
                    assert!((e.prediction[i*3+1].unwrap() - expected).norm() < 1e-7);
                }
            } else {
                assert_eq!(e.applied_cells, Some(0));
                assert_eq!(e.quality[1], "STATE_UNCOVERED");
                assert!(e.prediction[1].is_none());
            }
        }
        std::fs::remove_dir_all(live.root).unwrap();
    }

    #[test]
    fn integration_straddling_delay_step_matches_per_spectrum_sum() {
        let mut e = setup();
        arm(&mut e);
        for n in 0..16 { e.row(row(n, 100000, 0)).unwrap(); }
        finish_evidence(&mut e);
        e.activate(TEMPLATE).unwrap();
        let mut next = fixture_models();
        let seg = &mut next["segments"][0];
        seg["segment_id"] = json!("2");
        seg["channels"][0]["delay_rate_q48"] = json!((1i64 << 22).to_string());
        seg["channels"][0]["phase_rate_i64"] = json!((1i64 << 37).to_string());
        let mut r = row(16, 100000, 0);
        // The integration starts at delay 15.625. Shift back to 15.0
        // so the coarse step splits it into 8192 and 7808 spectra.
        seg["channels"][0]["delay_q48"] = json!((-(5i64 << 45)).to_string());
        e.bank.ingest(&next).unwrap();
        r.provenance["valid_runs"][0]["contexts"][0]["correction_id"] = json!(2);
        e.row(r).unwrap();
        let bin = 3164;
        let slot = e.bins.iter().position(|&b| b == bin).unwrap() * 3 + 1;
        assert!(e.coarse[slot].is_none());
        let expected = (256000..272000).map(|k| {
            let delay = k as f64 / 16384. - 0.625;
            let turns = k as f64 / 32768. - (bin as f64 - 4096.) * delay / 4096.;
            C::from_polar(100000., turns * std::f64::consts::TAU)
        }).sum::<C>() / 16000.;
        assert!((e.prediction[slot].unwrap() - expected).norm() < 1e-5);
        std::fs::remove_dir_all(e.root).unwrap();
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
        let display=e.display(0,&[15],15,false,None,3164,if full {2048} else {3072},if full {4095} else {3327}).unwrap();
        let display_ms=timer.elapsed().as_secs_f64()*1000.;
        let multi=e.display(0,&[1,2,3,4],1,true,Some(&[[0,1],[2,1],[0,3],[0,4]]),3164,0,4095).unwrap();
        assert!(serde_json::to_vec(&multi).unwrap().len()<=2*1024*1024);
        for snapshot in multi["snapshots"].as_array().unwrap() {
            let pair=&snapshot["pair"];
            let selected=[json!([0,1]),json!([1,2]),json!([0,3]),json!([0,4])].contains(pair);
            assert_eq!(snapshot["cells"].as_array().unwrap().len()>1,selected);
        }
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
    fn three_intervals_and_independent_rejection(){
        for holdout in [100000,0]{
            let mut e=setup();arm(&mut e);
            let r=e.reference.as_mut().unwrap();
            r.weight_end_sample0=Some((16*4096u64*16000).to_string());
            r.validation_end_sample0=(32*4096u64*16000).to_string();
            for n in 0..32{
                let mut v=row(n,if n<16{100000}else{holdout},0);
                v.sum[6*80]*=10;
                e.row(v).unwrap();
                if n==16 {while !e.solver.as_ref().unwrap().is_finished(){std::thread::yield_now();}}
            }
            finish_evidence(&mut e);
            assert_eq!(e.validation()["candidates"][0]["bin"],3152);
            assert_eq!(e.validation()["components"][0]["modes"][0]["passed"],holdout!=0);
            e.activate(TEMPLATE).unwrap();
            e.row(row(32,100000,0)).unwrap();
            assert_eq!(e.prediction[1].is_some(),holdout!=0);
            assert!(e.prediction[80*3+1].is_none());
            std::fs::remove_dir_all(&e.root).unwrap();
        }
    }
    #[test]
    fn review_predicts_without_learning_spur_and_replays_decisions(){
        let mut e=setup();arm(&mut e);
        let r=e.reference.as_mut().unwrap();
        r.weight_end_sample0=Some((16*4096u64*16000).to_string());
        r.validation_end_sample0=(32*4096u64*16000).to_string();
        for n in 0..32{
            let mut v=row(n,100000,0);
            v.sum[6*80]*=10;
            v.sum[6*85+2]*=5;
            e.row(v).unwrap();
            if n==16 {while !e.solver.as_ref().unwrap().is_finished(){std::thread::yield_now();}}
        }
        finish_evidence(&mut e);
        e.activate(TEMPLATE).unwrap();
        let read=|dir:&str|->Value{serde_json::from_slice(&std::fs::read(e.root.join(dir).join(format!("{TEMPLATE}.json"))).unwrap()).unwrap()};
        let mut replay=setup();
        replay.restore_cells(&read("templates")["template"],&read("validation"),false).unwrap();
        replay.reference=e.reference.clone();
        for engine in [&mut e,&mut replay]{
            let mut body=json!({"template_id":TEMPLATE,"revision":"v1","fixed_spurs":[],"decisions":[{"pair":[0,1],"bin":3157,"action":"accept"}]});
            assert!(engine.review(&body).is_err());
            engine.row(row(32,100000,0)).unwrap();
            assert!(engine.prediction[241].is_none());
            assert_eq!(engine.model.review[&80]["quarters"].as_array().unwrap().len(),4);
            assert!((engine.trial[256].unwrap().re-100000.).abs()<0.001);
            body["decisions"][0]["bin"]=json!(3152);
            engine.review(&body).unwrap();
            engine.row(row(33,100000,0)).unwrap();
            assert_eq!(engine.quality[241],"APPLIED");
            body["fixed_spurs"]=json!([{"input":0,"bin":3152}]);
            engine.review(&body).unwrap();
            engine.row(row(34,100000,0)).unwrap();
            assert_eq!(engine.quality[241],"FIXED_SPUR");
            body["fixed_spurs"]=json!([]);
            body["decisions"][0]["action"]=json!("keep");
            engine.review(&body).unwrap();
            engine.row(row(35,100000,0)).unwrap();
            assert_eq!(engine.quality[241],"MANUAL_KEEP");
            assert!(engine.prediction[241].is_none());
            assert!(engine.trial[241].is_some());
        }
        std::fs::remove_dir_all(e.root).unwrap();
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

struct Frozen {
    coefficients: Coefficients,
    passed: bool,
}

/// Measured at the live queue boundary only. Include wire decoding and lock wait.
#[derive(Default)]
pub(super) struct Timing {
    recent: std::collections::VecDeque<(f64,f64)>,
    waiting: usize,
    max_waiting: usize,
}
impl Timing {
    pub fn record(&mut self,delay:std::time::Duration,service:std::time::Duration,waiting:usize){
        if self.recent.len()==128 {self.recent.pop_front();}
        self.recent.push_back((delay.as_secs_f64()*1000.,service.as_secs_f64()*1000.));
        self.waiting=waiting;
        self.max_waiting=self.max_waiting.max(waiting);
    }
    fn status(&self)->Value {
        if self.recent.is_empty(){return Value::Null;}
        let mut service=self.recent.iter().map(|&(_,ms)|ms).collect::<Vec<_>>();
        service.sort_by(f64::total_cmp);
        json!({"capacity":super::QUEUE_CAPACITY,"after_row_waiting":self.waiting,
            "peak_after_row_waiting":self.max_waiting,"recent_rows":service.len(),
            "recent_mean_service_ms":service.iter().sum::<f64>()/service.len() as f64,
            "recent_p95_service_ms":service[(service.len()*95).div_ceil(100)-1],
            "recent_max_service_ms":service.last(),
            "recent_max_queue_wait_ms":self.recent.iter().map(|x|x.0).fold(0.,f64::max)})
    }
}

pub struct Engine {
    pub(super) timing: Timing,
    pub manifest: Manifest,
    pub bank: Bank,
    pub state: String,
    pub error: Option<String>,
    pub rows: u64,
    pub latest: Option<Arc<Row>>,
    last_received:Option<Instant>,
    gap_end:Option<u64>,
    gaps:u64,
    last_gap:Value,
    training_failure:Value,
    pub prediction: Vec<Option<C>>,
    pub rotation: Vec<Option<C>>,
    coarse: Vec<Option<State>>,
    pub quality: Vec<&'static str>,
    pub stop: bool,
    pub reference: Option<Reference>,
    auto_counts:[Vec<u64>;2],
    first_holdout: Option<u64>,
    decisions:Vec<Option<bool>>,
    review_revision:Value,
    trial:Vec<Option<C>>,
    excluded:Vec<bool>,
    second:Grid<Fit>, power:[Vec<f64>;2], model:delay::Model,
    solver:Option<std::thread::JoinHandle<(Grid<Fit>,delay::Model)>>,
    fits: Grid<Fit>,
    cells: Grid<Frozen>,
    checks: Grid<Check>,
    // The v2 artifact and mask are always in (i,j,bin,coarse_i,coarse_j) order.
    ordered: Vec<(CellKey,usize)>,
    bins: Vec<u32>,
    pairs: Vec<[usize;2]>,
    validation_result: Option<Value>,
    actual_epoch: Option<Value>,
    selected: BTreeSet<[usize; 2]>,
    applied_cells: Option<usize>,
    upstream: bool,
    frozen: bool,
    active: bool,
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
        let bins = manifest.contract.bins();
        let mut bank = Bank::default();
        bank.ingest(models)?;
        Ok(Self {
            manifest,
            bank,
            state: "PREPARED".into(),
            timing: Timing::default(),
            error: None,
            rows: 0,
            latest: None,last_received:None,gap_end:None,gaps:0,last_gap:Value::Null,training_failure:Value::Null,
            prediction: vec![],
            rotation: vec![],
            coarse: vec![],
            quality: vec![],
            stop: false,
            reference: None,
            auto_counts:Default::default(),first_holdout:None,decisions:vec![],review_revision:Value::Null,trial:vec![],excluded:Default::default(),second:Grid::new(),power:Default::default(),model:Default::default(),solver:None,
            fits: Grid::new(),
            cells: Grid::new(),
            checks: Grid::new(),
            ordered: Vec::new(),
            bins,
            pairs: selected.iter().copied().collect(),
            validation_result: None,
            actual_epoch: None,
            selected,
            applied_cells: None,
            upstream: true,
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
        })
    }
    pub fn reference(&mut self, r: Reference) -> Result<Value> {
        self.poll_template_writer()?;
        ensure!(self.template_writer.is_none(), "prior template evidence is still being persisted");
        r.policy.validate()?;
        xengine_output::visibility::uuid_bytes(&r.template_id)?;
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
            !self.root.join("failures").join(format!("{}.json",r.template_id)).exists() && !self
                .root
                .join("templates")
                .join(format!("{}.json", r.template_id))
                .exists(),
            "template already exists"
        );
        ensure!(self.solver.as_ref().is_none_or(|s|s.is_finished()),"prior solve still running");
        self.solver=None;
        if let Some(w)=&r.weight_end_sample0{let w=decimal(w)?;ensure!(b<w && w<d,"invalid weight interval");}
        else{ensure!(cfg!(test),"three independent intervals required");}
        self.first_holdout=None;self.excluded.clear();self.decisions.clear();self.review_revision=Value::Null;self.trial.clear();self.second=Grid::new();self.model=Default::default();
        self.auto_counts=std::array::from_fn(|_|vec![0;self.bins.len()*self.manifest.contract.inputs.len()]);
        self.power=std::array::from_fn(|_|vec![0.;self.bins.len()*self.manifest.contract.inputs.len()]);
        self.training_failure=Value::Null;
        self.reference = Some(r);
        self.fits = Grid::new();
        self.cells = Grid::new();
        self.checks = Grid::new();
        self.ordered.clear();
        self.validation_result = None;
        self.prediction.fill(None);
        self.quality.fill("NO_REFERENCE");
        self.actual_epoch = None;
        self.applied_cells = None;
        self.upstream = true;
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
    pub fn exclude(&mut self,items:&Value)->Result<()>{
        let mut excluded=vec![false;self.bins.len()*self.pairs.len()];
        for item in items.as_array().into_iter().flatten(){
            let bin=u32::try_from(item["bin"].as_u64().context("missing bin")?)?;
            let ch=self.bins.iter().position(|&b|b==bin).context("spur outside template")?;
            for (p,&[i,j]) in self.pairs.iter().enumerate(){
                if item["input"]==i || item["input"]==j || item["all"]==true || item["pair"]==json!([i,j]){
                    excluded[ch*self.pairs.len()+p]=true;
                }
            }
        }
        self.excluded=excluded;
        Ok(())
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
                // Only historical artifacts bound to a source retain that constraint.
                let mut value = json!({"independent":ctx.independent,"crc":ctx.configuration_crc32,"scale":scale});
                if self.actual_epoch.as_ref().is_some_and(|epoch|
                    epoch["boards"][b.board_id.to_string()].get("source_epoch").is_some()
                ) {
                    value["source_epoch"] = json!(ctx.source_epoch.to_string());
                    value["source_model_id"] = json!(ctx.source_model_id.to_string());
                }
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
        self.upstream = match artifact["schema"].as_str() {
            Some("bgcal.template.v4") => true,
            Some("bgcal.template.v3") if cfg!(test) => true,
            Some("bgcal.template.v2") if cfg!(test) => false,
            _ => anyhow::bail!("unsupported template model"),
        };
        if let Some(r)=artifact.get("review"){self.model.review=serde_json::from_value(r.clone())?;}
        let epoch = &artifact["actual_epoch"];
        ensure!(epoch.is_object(), "missing training epoch");
        let list = artifact["cells"].as_array().context("template cells missing")?;
        let mask = hex::decode(report["validated_bitmap_hex"].as_str().context("missing validation mask")?)?;
        ensure!(!list.is_empty() && list.len() <= MAX_REFERENCE_CELLS && mask.len() == list.len().div_ceil(8), "invalid template dimensions");
        self.cells.allocate(self.bins.len()*self.pairs.len());
        let channels: BTreeMap<_,_>=self.bins.iter().enumerate().map(|(i,&b)|(b,i)).collect();
        for (i, row) in list.iter().enumerate() {
            let cell: Cell = serde_json::from_value(row.clone())?;
            if self.upstream {
                ensure!(cell.state == compute::ORIGIN && cell.estimate.static_u.is_none()
                    && cell.estimate.q == C::default(), "invalid upstream reference");
            }
            let pair = self.pairs.binary_search(&cell.pair).ok().context("unselected template pair")?;
            let ix = channels.get(&cell.bin).context("template bin outside contract")? * self.pairs.len() + pair;
            ensure!(self.cells.get(ix,cell.state).is_none(),"duplicate cell");
            self.cells.get_or_insert(ix,cell.state,||Frozen {
                coefficients: cell.estimate.coefficients(),
                passed: mask[i/8] & (1 << (i%8)) != 0,
            })?;
        }
        self.frozen = true;
        self.actual_epoch = Some(epoch.clone());
        self.active = !candidate;
        self.state = if candidate {"CANDIDATE"} else {"ACTIVE"}.into();
        Ok(())
    }

    fn freeze(&mut self) -> Result<()> {
        let min_rows=self.reference.as_ref().unwrap().policy.min_rows;
        let width=self.pairs.len();
        self.cells.allocate(self.bins.len()*width);
        self.ordered.reserve(self.fits.len());
        for (ix,state,fit) in self.fits.iter(){
            if let Some(mut coefficients)=fit.upstream(min_rows){
                if !self.model.modes.is_empty(){coefficients.k=self.model.modes[ix%width].iter().map(|v|v[ix/width]).sum();}
                self.cells.get_or_insert(ix,state,||Frozen { coefficients,passed:false })?;
                self.ordered.push((key(self.pairs[ix%width],self.bins[ix/width],&state),ix));
            }
        }
        ensure!(self.cells.len()>0,"reference has no identifiable cells");
        self.ordered.sort_unstable_by_key(|e|e.0);
        self.frozen = true;
        self.frozen_at = Some(Instant::now());
        self.state = "VALIDATING".into();
        if self.reference.as_ref().unwrap().weight_end_sample0.is_some(){return Ok(())}
        self.persist()
    }
    fn persist(&mut self)->Result<()>{
        let min_rows=self.reference.as_ref().unwrap().policy.min_rows;
        let components=self.model.components.clone();
        let candidates=self.model.candidates.clone();
        let review=self.model.review.clone();
        // Freeze the small typed snapshot here. Serialization, hashing and
        // fsync must not block intake of the independent holdout windows.
        ensure!(self.template_writer.is_none(), "template writer already busy");
        let r = self.reference.as_ref().unwrap().clone();
        // Move the immutable training sums to the evidence worker. Materializing
        // decimal strings and serializing 245k cells must not hold the row lock.
        let fits=std::mem::replace(&mut self.fits,Grid::new());
        let ordered=self.ordered.clone();
        let frozen=ordered.iter().map(|&(_,ix)|self.cells.get(ix,compute::ORIGIN).map(|c|c.coefficients.k)).collect::<Vec<_>>();
        let manifest_sha256 = self.manifest.sha256()?;
        let manifest = self.manifest.clone();
        let actual_epoch = self.actual_epoch.clone();
        let path = self.root.join("templates").join(format!("{}.json", r.template_id));
        self.template_writer = Some(std::thread::Builder::new().name("bgcal-evidence".into()).spawn(move || {
            // Linux nice is per thread; inherit the bgcal CPU affinity.
            unsafe { libc::setpriority(libc::PRIO_PROCESS, 0, 19); }
            let persist = || -> Result<String> {
                let cells=ordered.into_iter().zip(frozen).map(|((k,ix),frozen)|{
                    let state=State{coarse_i:k.3,coarse_j:k.4};
                    let mut estimate=fits.get(ix,state).and_then(|f| f.estimate(min_rows)).context("missing frozen fit")?;
                    if let Some(z)=frozen{estimate.k=z;}
                    Ok(Cell{pair:[k.0,k.1],bin:k.2,state,estimate})
                }).collect::<Result<Vec<_>>>()?;
                drop(fits);
                let artifact = json!({"schema":if r.weight_end_sample0.is_some(){"bgcal.template.v4"}else{"bgcal.template.v3"},"algorithm":"delay-envelope-v2","review":review,"components":components,"candidates":candidates,"reference_frame":"PRE_COMPENSATION","manifest":manifest,"reference":r,"manifest_sha256":manifest_sha256,"actual_epoch":actual_epoch,"cells":cells,"training_only":true,"selection":"A/B fit, independent C gates only",
                    "model_arithmetic":"V=gB; g=mean(u exp(-2pi i bin (di-dj)/4096)); RTL Q48/Q16 rounding; within-state linear phasor sum; fine quantization phase error <= 4.8e-5 rad per pair; finite CORDIC/IQ rounding qualified by holdout"});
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
    fn fresh(&self)->bool {
        let seconds=self.latest.as_ref().map_or(0.,|r|(r.end-r.start) as f64/320e6);
        self.gap_end.is_none() && self.last_received.is_some_and(|t|t.elapsed().as_secs_f64()<(3.*seconds).max(2.))
    }
    pub fn gap(&mut self,start:u64,end:u64,reason:&str)->Result<()>{
        ensure!(end>start && self.gap_end.or_else(||self.latest.as_ref().map(|r|r.end)).is_none_or(|p|p==start),"invalid gap boundary");
        self.gap_end=Some(end);
        self.gaps+=1;
        self.last_gap=json!({"start_sample0":start.to_string(),"end_sample0":end.to_string(),"reason":reason});
        if let Some(r)=&self.reference {
            if start<decimal(&r.validation_end_sample0)? && end>decimal(&r.start_sample0)? && self.training_failure.is_null() && !self.active {
                let stage=if start<decimal(&r.train_end_sample0)?{"A"}else if start<decimal(r.weight_end_sample0.as_ref().unwrap_or(&r.train_end_sample0))?{"B"}else{"C"};
                self.training_failure=json!({"stage":stage,"template_id":r.template_id,"stream_id":self.manifest.stream_id,"gap":self.last_gap});
                crate::atomic_json(&self.root.join("failures").join(format!("{}.json",r.template_id)),&self.training_failure)?;
                self.invalidate(&format!("stage {stage}: {reason}, retrain required"));
                self.state="TRAINING_FAILED".into();
                self.frozen=false;
                self.solver=None;
                self.reference=None;
            }
        }
        Ok(())
    }
    pub fn row(&mut self, row: Row) -> Result<()> {
        let row_timer=Instant::now();
        self.poll_template_writer()?;
        ensure!(
            self.gap_end.or_else(||self.latest.as_ref().map(|r|r.end)).is_none_or(|end|row.start==end),
            "visibility integration gap"
        );
        xengine_output::node_pipeline::validate_coverage(&self.manifest.contract, &row)?;
        let runs: Vec<ValidRun> = serde_json::from_value(row.provenance["valid_runs"].clone())?;
        let epoch = self.epoch(&runs);
        if let Ok(epoch) = &epoch {
            if self.actual_epoch.as_ref().is_some_and(|e| e != epoch) {
                self.invalidate("received hardware or calibration identity differs");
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
        let three=self.reference.as_ref().is_some_and(|r|r.weight_end_sample0.is_some());
        let boundary=self.reference.as_ref().map(|r|decimal(r.weight_end_sample0.as_ref().unwrap_or(&r.train_end_sample0)).unwrap()).unwrap_or(u64::MAX);
        let weighting=three && self.reference.as_ref().is_some_and(|r| row.start>=decimal(&r.train_end_sample0).unwrap() && row.end<=boundary) && self.state!="INVALIDATED";
        if row.start>=boundary && !self.frozen && self.state!="INVALIDATED" {
            if three && self.solver.is_none(){
                let a=std::mem::replace(&mut self.fits,Grid::new());
                let b=std::mem::replace(&mut self.second,Grid::new());
                let mut power=std::mem::take(&mut self.power);
                for (values,counts) in power.iter_mut().zip(&self.auto_counts){
                    for (v,n) in values.iter_mut().zip(counts){*v/=(*n).max(1) as f64;}
                }
                let bins=self.bins.clone();let pairs=self.pairs.clone();
                let c=&self.manifest.contract;let fs=c.sample_rate_hz as f64;let center=c.center_hz;
                let min=self.reference.as_ref().unwrap().policy.min_rows;
                let threshold=self.reference.as_ref().unwrap().policy.detection_sigma;
                self.solver=Some(std::thread::Builder::new().name("bgcal-delay".into()).spawn(move||delay::solve(a,b,power,bins,pairs,min,fs,center,threshold))?);
            }
            if self.solver.as_ref().is_none_or(|s|s.is_finished()){
                if let Some(s)=self.solver.take(){(self.fits,self.model)=s.join().map_err(|_|anyhow::anyhow!("delay solver panic"))?;}
                if let Err(e)=self.freeze(){self.invalidate(&format!("{e:#}"));}
            }
        }
        if three && !self.frozen && self.state!="INVALIDATED" && row.end>=decimal(&self.reference.as_ref().unwrap().validation_end_sample0)?{
            self.invalidate("delay fit exceeded independent validation window");
        }
        let validate=row.start>=boundary && self.reference.as_ref().is_some_and(|r|row.end<=decimal(&r.validation_end_sample0).unwrap()) && self.frozen && self.state=="VALIDATING";
        if three && (train||weighting){
            let n=self.manifest.contract.inputs.len();
            for i in 0..n{for ch in 0..self.bins.len(){
                let ix=ch*n*(n+1)/2+pair_index(n,i,i);
                if row.flags[ix]==0 && row.count[ix]>0{self.power[weighting as usize][i*self.bins.len()+ch]+=row.sum[2*ix] as f64;self.auto_counts[weighting as usize][i*self.bins.len()+ch]+=row.count[ix];}
            }}
        }
        if weighting{std::mem::swap(&mut self.second,&mut self.fits);}
        if train {
            self.state = "TRAINING".into();
        }
        if validate && three {
            let end=decimal(&self.reference.as_ref().unwrap().validation_end_sample0)?;
            self.model.quarter=((row.start-boundary) as u128*4/(end-boundary) as u128).min(3) as usize;
        }
        let model_reject=self.compute(&row,&runs,epoch.is_ok(),train||weighting,validate)?;
        if weighting{std::mem::swap(&mut self.second,&mut self.fits);}
        if validate && three{self.first_holdout.get_or_insert(row.start);self.model.finish_row();}
        if !train && !weighting && !validate && self.reference.is_some() && !self.frozen {
            self.partial_reference_rows += 1;
        }
        if model_reject {
            self.model_rejected_rows += 1;
        }
        self.rows += 1;
        self.last_received=Some(Instant::now());self.gap_end=None;
        self.latest = Some(Arc::new(row));
        if self.state == "VALIDATING"
            && self.reference.as_ref().is_some_and(|r| {
                self.latest.as_ref().unwrap().end >= decimal(&r.validation_end_sample0).unwrap()
            })
        {
            if three{
                let min=self.reference.as_ref().unwrap().policy.min_rows;
                self.model.decide(min);
                let width=self.pairs.len();
                for &(_,ix) in &self.ordered{
                    let p=ix%width;
                    let z=self.model.modes[p].iter().zip(&self.model.accepted[p]).filter(|(_,ok)|**ok).map(|(v,_)|v[ix/width]).sum::<C>();
                    if let Some(item)=self.model.review.get_mut(&ix){
                        if let Some(check)=self.checks.get(ix,compute::ORIGIN){review::qualify(item,&check.raw,z,min,&self.model.history[&ix]);}
                    }
                    let cell=self.cells.get_mut(ix,compute::ORIGIN).unwrap();
                    cell.coefficients.k=z;
                    cell.passed=!self.model.review.contains_key(&ix) && z.norm_sqr()>0. && self.checks.get(ix,compute::ORIGIN).is_some_and(|c|c.raw.rows>=min);

                }
                self.model.modes.clear();self.model.history.clear();
                self.persist()?;
            }
            let report = self.validation();
            let ok = report["passed"] == true;
            self.validation_result = Some(report.clone());
            // Preserve the independent decision for every fitted state. Only
            // diagnostic summaries are returned over the control plane.
            let mut stored = report;
            let mut bits = vec![0u8; self.cells.len().div_ceil(8)];
            let policy = self.reference.as_ref().unwrap().policy;
            for (i, &(k,ix)) in self.ordered.iter().enumerate() {
                let state=State{coarse_i:k.3,coarse_j:k.4};
                if if three {self.cells.get(ix,state).unwrap().passed} else {self.checks.get(ix,state).is_some_and(|ch| policy.evaluate(ch).2)} {
                    self.cells.get_mut(ix,state).context("missing fitted calibration state")?.passed=true;
                    bits[i / 8] |= 1 << (i % 8);
                }
            }
            self.checks=Grid::new();
            self.ordered=Vec::new();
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
        if let Some(r)=self.reference.as_ref().filter(|r|r.weight_end_sample0.is_some()){
            let n=self.cells.iter().filter(|(_,_,v)|v.passed).count();
            return json!({"schema":"bgcal.validation.v2","first_scored_sample0":self.first_holdout.map(|v|v.to_string()),"policy":policy,"template_id":r.template_id,"passed":self.checks.iter().any(|(_,_,c)|c.raw.rows>=policy.min_rows),"review_count":self.model.review.len(),"eligible_count":self.model.review.values().filter(|v|v["eligible"]==true).count(),"has_usable_model":n>0,"validated_cells":n,"components":self.model.components,"candidates":self.model.candidates,"cells":[],"template_frozen":true});
        }
        let diagnostics = [3073, 3134, 3163, 3164, 3165, 3182, 3328, 3800];
        let mut cells = Vec::new();
        let mut passed = true;
        for &pair in &self.selected {
            for bin in diagnostics {
                if !self.bins.contains(&bin) {
                    continue;
                }
                let first=self.ordered.partition_point(|(k,_)| (k.0,k.1,k.2)<(pair[0],pair[1],bin));
                let checks=self.ordered[first..].iter()
                    .take_while(|(k,_)| (k.0,k.1,k.2)==(pair[0],pair[1],bin))
                    .filter_map(|(k,ix)|self.checks.get(*ix,State{coarse_i:k.3,coarse_j:k.4}).map(|ch|(k,ch)))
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
        let absent = self.ordered.iter().filter(|(k,ix)| {
            diagnostics.contains(&k.2) && self.checks.get(*ix,State{coarse_i:k.3,coarse_j:k.4}).is_none()
        }).count();
        json!({"schema":"bgcal.validation.v1","policy":policy,"template_id":self.reference.as_ref().map(|r|&r.template_id),"passed":passed && !cells.is_empty() && absent==0,"cells":cells,"unvalidated_diagnostic_states":absent,"validated_cells":self.checks.iter().filter(|(_,_,ch)|policy.evaluate(ch).2).count(),
            "qualification":"independent complex-background engineering gate; delay-FFT and source-on gates are separate","template_frozen":self.frozen})
    }
    pub fn status(&self) -> Value {
        json!({"schema":"bgcal.status.v1","policy_version":2,"age_policy":"reminder_only",
            "retraining_suggested":self.reminder_due(),
            "template_sha256":self.template_written.as_ref().and_then(|v|v.as_ref().ok()),
            "validation_sha256":self.validation_sha256,"product_schema":SCHEMA,"state":self.state,
            "error":self.error,"receiving":!self.stop && self.fresh(),"transport":{"missing":self.gaps.to_string(),"last_gap":self.last_gap,"preview_available":self.fresh() && !self.stop},"training_failure":self.training_failure,"rows_received":self.rows.to_string(),
            "stream_id":self.manifest.stream_id,"observation_id":self.manifest.observation_id,"receiver_session_id":self.manifest.receiver_session_id,"owner_id":self.manifest.owner_id,"owner_generation":self.manifest.contract.owner_generation,
            "manifest_sha256":self.manifest.sha256().ok(),"template_id":self.reference.as_ref().map(|r|&r.template_id),"reference":self.reference,"inspection_only":self.reference.as_ref().is_some_and(|r|r.inspection_only),
            "review_revision":self.review_revision,"last_applied_cells":self.applied_cells.filter(|_|self.active),"cross_cells":self.bins.len()*self.pairs.len(),
            "reference_frame":if self.upstream {"PRE_COMPENSATION"} else {"STATE_LOCAL"},"template_cells":self.cells.len(),"template_evidence":match &self.template_written {Some(Ok(_))=>"DURABLE",Some(Err(_))=>"FAILED",None if self.template_writer.is_some()=>"PENDING",None=>"NOT_FROZEN"},"selected_pairs":self.selected,"active":self.active,"frozen":self.frozen,"age_seconds":self.latest.as_ref().zip(self.reference.as_ref()).map(|(row,r)|row.end.saturating_sub(decimal(&r.train_end_sample0).unwrap()) as f64/320e6),
            "latest_start_sample0":self.latest.as_ref().map(|r|r.start.to_string()),"latest_end_sample0":self.latest.as_ref().map(|r|r.end.to_string()),"last_row_ms":self.last_row_ms,"max_row_ms":self.max_row_ms,
            "compute_queue":self.timing.status(),"model_rejected_rows":self.model_rejected_rows.to_string(),"partial_reference_rows":self.partial_reference_rows.to_string(),"validation":self.validation_result})
    }
    #[cfg(test)]
    pub fn snapshot(&self, pair: [usize; 2], focus: u32, full: bool) -> Result<Value> {
        self.snapshot_bins(pair, focus, full, None)
    }
    pub fn display(&self, reference: usize, targets: &[usize], primary: usize, waterfall: bool, baselines: Option<&[[usize;2]]>, focus: u32, from: u32, to: u32) -> Result<Value> {
        let n = self.manifest.contract.inputs.len();
        ensure!(reference < n && primary < n && targets.len() <= 256 && targets.iter().all(|t| *t < n) && focus < 4096 && from <= to && to < 4096, "invalid calibrated display selection");
        let bins = self.manifest.contract.bins().into_iter().filter(|b| *b >= from && *b <= to).collect::<Vec<_>>();
        let stride = bins.len().div_ceil(512).max(1);
        let spectrum = bins.into_iter().step_by(stride).collect::<BTreeSet<_>>();
        let point = BTreeSet::from([focus]);
        ensure!(!waterfall || targets.len()<=4,"too many waterfall traces");
        let primary_pair = [reference.min(primary), reference.max(primary)];
        let spectral_pairs=if let Some(pairs) = baselines {
            ensure!(waterfall && (1..=4).contains(&pairs.len()) && pairs.iter().flatten().all(|i| *i<n),"invalid waterfall baselines");
            pairs.iter().map(|&[r,t]| [r.min(t),r.max(t)]).collect()
        } else { targets.iter().map(|t|[reference.min(*t),reference.max(*t)]).collect::<BTreeSet<_>>() };
        let mut pairs = self.selected.clone();
        pairs.extend(spectral_pairs.iter().copied());
        pairs.extend(targets.iter().map(|t| [reference.min(*t), reference.max(*t)]));
        pairs.insert(primary_pair);
        pairs.extend((0..n).map(|i| [i, i]));
        let mut snapshots = Vec::new();
        for pair in pairs {
            let mut selection = point.clone();
            if (!waterfall && pair == primary_pair) || (waterfall && spectral_pairs.contains(&pair)) { selection.extend(&spectrum); }
            snapshots.push(self.snapshot_bins(pair, focus, true, Some(&selection))?);
        }
        ensure!(self.fresh(),"preview unavailable: stale or missing visibility");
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
        ensure!(self.fresh(),"preview unavailable: stale or missing visibility");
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
            let slot=self.pairs.binary_search(&pair).ok().map(|p|channel*self.pairs.len()+p);
            let review=slot.filter(|_|full).and_then(|s|self.model.review.get(&s));
            let trial=self.trial.get(ix).copied().flatten().filter(|_| self.active && row.flags[ix]==0 && count>0);
            let corrected = raw.zip(bg).map(|(r,b)|r-b).or_else(||self.reference.as_ref().filter(|r|r.weight_end_sample0.is_some() && self.active).and(raw));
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
            values.push(json!({"review":review,"trial":trial,"bin":bin,"count":count.to_string(),"raw":raw,"background":bg,"corrected":corrected,"rotation":self.rotation.get(ix).copied().flatten(),"coarse":self.coarse.get(ix).and_then(Option::as_ref),"power":power,"raw_flags":row.flags[ix],"quality":self.quality.get(ix),
                "raw_coherence":raw.zip(power).filter(|(_,p)|*p>0.).map(|(v,p)|v.norm()/p),"corrected_coherence":corrected.zip(power).filter(|(_,p)|*p>0.).map(|(v,p)|v.norm()/p)}));
        }
        Ok(
            json!({"schema":SCHEMA,"stream_id":self.manifest.stream_id,"observation_id":self.manifest.observation_id,"receiver_session_id":self.manifest.receiver_session_id,"template_id":self.reference.as_ref().map(|r|&r.template_id),"state":self.state,
            "start_sample0":row.start.to_string(),"end_sample0":row.end.to_string(),"dump_index":row.dump_index.to_string(),"integration_revision":row.provenance["integration_revision"],"pair":pair,"orientation":"Xi*conj(Xj)","focus_bin":focus,"cells":values,"applied":self.active,"age_seconds":self.reference.as_ref().map(|r|row.end.saturating_sub(decimal(&r.train_end_sample0).unwrap()) as f64/320e6)}),
        )
    }
}
