//! CPU benchmark of the same decoder and row path as live reception, without hardware writes.
use super::{tests::*, *};
use xengine_config::node::Input;
use xengine_output::visibility::{decode_row, encode_row};

const N: u64 = 8000;
const STEP: u64 = N * 4096;

fn full_band(fractional: bool) -> Engine {
    let base = setup();
    let mut manifest = base.manifest;
    let c = &mut manifest.contract;
    c.integration_spectra = Some(N.to_string());
    c.selected_blocks = (8..16).collect();
    c.assignments[0].blocks = c.selected_blocks.clone();
    c.inputs = (0..16)
        .map(|id| Input {
            id,
            board_id: if id < 8 { 1 } else { 130 },
            board_input: (id % 8) as u8,
            antenna: format!("A{id}"),
            polarization: "X".into(),
        })
        .collect();
    let mut second = c.boards[0].clone();
    second.board_id = 130;
    c.boards.push(second);
    let models = [1, 130].map(|id| {
        let mut model = fixture_models();
        model["board_id"] = json!(id);
        if fractional {
            for (i, ch) in model["segments"][0]["channels"]
                .as_array_mut()
                .unwrap()
                .iter_mut()
                .enumerate()
            {
                ch["delay_q48"] = json!(((i as u64 + 1) << 43).to_string());
                ch["phase_u64"] = json!(((i as u64 + 1) << 58).to_string());
            }
        }
        model
    });
    let mut e = Engine::new(manifest, base.root, &json!(models), all_pairs(16)).unwrap();
    e.reference(Reference {
        template_id: "e5100000-0000-4000-8000-000000000005".into(),
        policy: ValidationPolicy::default(),
        start_sample0: "0".into(),
        train_end_sample0: (16 * STEP).to_string(),
        validation_end_sample0: (32 * STEP).to_string(),
        source_off: true,
        source_evidence: json!({"synthetic":true}),
        background_epoch: json!({"test":true}),
        inspection_only: false,
        retrain_after_seconds: 0,
    })
    .unwrap();
    e
}

fn wire(index: u64) -> Vec<u8> {
    let mut r = row(index, 100000, 0);
    r.start = index * STEP;
    r.end = r.start + STEP;
    let mut seed: ValidRun = serde_json::from_value(r.provenance["valid_runs"][0].clone()).unwrap();
    seed.first_sample0 = r.start.to_string();
    seed.spectra = N;
    seed.valid_inputs = vec![1; 16];
    seed.flags = vec![0; 16];
    seed.contexts.push(seed.contexts[0]);
    seed.output_scales.push(seed.output_scales[0].clone());
    seed.packet_correction_flags.push(Some(1));
    r.provenance["expected_spectra"] = json!(N);
    r.provenance["valid_runs"] = json!((8..16)
        .map(|block| ValidRun {
            block,
            ..seed.clone()
        })
        .collect::<Vec<_>>());
    r.count = vec![N; 136 * 2048];
    r.flags = vec![0; r.count.len()];
    r.sum = (0..2048)
        .flat_map(|ch| {
            (0..16).flat_map(move |i| {
                (i..16).flat_map(move |j| {
                    [
                        (if i == j {
                            1_000_000
                        } else {
                            10_000 + i * 100 + j + ch
                        }) * N as i64,
                        0,
                    ]
                })
            })
        })
        .collect();
    encode_row(&r, r.count.len()).unwrap()
}

#[test]
#[ignore = "release full-band latency benchmark"]
fn full_band_8000() {
    for fractional in [false, true] {
        let mut e = full_band(fractional);
        let mut times = Vec::new();
        for i in 0..96 {
            if i == 32 {
                finish_evidence(&mut e);
                assert_eq!(e.validation()["passed"], true);
                let id = e.reference.as_ref().unwrap().template_id.clone();
                e.activate(&id).unwrap();
            }
            let bytes = wire(i);
            let now = Instant::now();
            e.row(decode_row(&bytes, e.manifest.cells()).unwrap())
                .unwrap();
            times.push(now.elapsed().as_secs_f64() * 1000.);
            if i >= 32 {
                assert_eq!(
                    e.quality.iter().filter(|&&q| q == "APPLIED").count(),
                    120 * 2048
                );
                for (idx, bg) in e.prediction.iter().enumerate() {
                    if let Some(v) = bg {
                        assert!(
                            (v.re - e.latest.as_ref().unwrap().sum[idx * 2] as f64 / N as f64)
                                .abs()
                                < 1e-6
                                && v.im.abs() < 1e-6
                        );
                    }
                }
            }
        }
        let mut active = times[32..].to_vec();
        active.sort_by(f64::total_cmp);
        let mean = |s: &[f64]| s.iter().sum::<f64>() / s.len() as f64;
        println!(
            "BGCAL_8000 {}",
            json!({"synthetic":true,"fractional":fractional,"training_ms":mean(&times[1..16]),"freeze_ms":times[16],"validation_ms":mean(&times[17..31]),"finish_ms":times[31],"active_mean_ms":mean(&active),"active_p95_ms":active[60],"active_max_ms":active[63],"row_ms":times})
        );
        std::fs::remove_dir_all(&e.root).unwrap();
    }
}
