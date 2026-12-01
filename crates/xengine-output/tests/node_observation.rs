use serde_json::json;
use std::path::PathBuf;
use xengine_config::node::*;
use xengine_output::observation::{review, Row, Writer};
fn directory() -> PathBuf {
    let p = std::env::temp_dir().join(format!(
        "x-node-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir(&p).unwrap();
    p
}
fn contract(node: usize) -> Contract {
    Contract {
        contract_version: 3,
        observation_id: "obs-test".into(),
        node_id: format!("spark-{node}"),
        instance_id: format!("proc-{node}"),
        owner_generation: "9007199254740999".into(),
        sample_rate_hz: 320000000,
        center_hz: 200000000.,
        fft_length: 4096,
        dump_ms: 500,
        start_sample0: "3416".into(),
        end_sample0: "160003416".into(),
        time_kind: "simulated".into(),
        inputs: (0..32)
            .map(|id| Input {
                id,
                board_id: (id / 8) as u16,
                board_input: (id % 8) as u8,
                antenna: format!("A{id}"),
                polarization: "X".into(),
            })
            .collect(),
        boards: (0..4)
            .map(|board_id| Board {
                board_id,
                protocol_version: 6,
                core_version: "0x0001003a".into(),
                local_anchor_sample0: (3416 + u64::from(board_id) * 4096).to_string(),
                common_anchor_sample0: "3416".into(),
                synchronization_id: "digital-only".into(),
                time_qualified: true,
                provenance: json!({"simulation":true,"board":board_id}),
            })
            .collect(),
        assignments: (0..4)
            .map(|n| Assignment {
                node_id: format!("spark-{n}"),
                blocks: (n * 4..n * 4 + 4).map(|x| x as u16).collect(),
            })
            .collect(),
        science: json!({"source":"digital-gate","qualification":"not_hardware"}),
    }
}
fn row(c: &Contract) -> Row {
    let pairs = c.pairs();
    let cells = c.bins().len() * pairs.len();
    let mut sum = vec![0; cells * 2];
    for bin in 0..c.bins().len() {
        for (p, &[a, b]) in pairs.iter().enumerate() {
            sum[(bin * pairs.len() + p) * 2] = i64::from(a + 1) * i64::from(b + 1);
        }
    }
    Row {
        start: 3416,
        end: 160003416,
        dump_index: 0,
        sum,
        count: vec![1; cells],
        flags: vec![1; cells],
        provenance: json!({"valid_runs":[{"sample0":"3416","count":1,"all_inputs":true}],"simulation":true}),
    }
}
#[test]
fn four_nodes_write_only_four_self_contained_files_and_cover_full_band() {
    let root = directory();
    let mut bins = std::collections::BTreeSet::new();
    let mut paths = Vec::new();
    for node in 0..4 {
        let c = contract(node);
        c.validate().unwrap();
        assert_eq!(c.pairs().len(), 528);
        for bin in c.bins() {
            assert!(bins.insert(bin));
        }
        assert_eq!(c.normalize_sample0(3, 3416 + 3 * 4096).unwrap(), 3416);
        let mut w = Writer::create(&root, c.clone()).unwrap();
        w.event(&json!({"event":"digital"})).unwrap();
        w.append(&row(&c)).unwrap();
        let path = w.seal("completed").unwrap();
        paths.push(path.clone());
        let r = review(&path).unwrap();
        assert_eq!(r["bins"], 1024);
        assert_eq!(r["pairs"], 528);
        assert_eq!(r["complete"], true);
        assert!(Writer::create(&root, c).is_err());
    }
    assert_eq!(
        xengine_output::observation::review_set(&paths[..3]).unwrap()["status"],
        "INCOMPLETE"
    );
    assert_eq!(
        xengine_output::observation::review_set(&paths).unwrap()["status"],
        "COMPLETE"
    );
    paths.push(paths[0].clone());
    assert!(xengine_output::observation::review_set(&paths).is_err());
    assert_eq!(bins.len(), 4096);
    assert_eq!(std::fs::read_dir(root.join("obs-test")).unwrap().count(), 4);
    std::fs::remove_dir_all(root).unwrap();
}
#[test]
fn reject_overlap_unqualified_time_and_inconsistent_products() {
    let root = directory();
    let mut c = contract(0);
    c.assignments[1].blocks[0] = 0;
    assert!(c.validate().is_err());
    c = contract(0);
    c.boards[1].time_qualified = false;
    assert!(c.validate().is_err());
    c = contract(0);
    let mut w = Writer::create(&root, c.clone()).unwrap();
    let mut r = row(&c);
    r.count[0] = u64::MAX;
    assert!(w.append(&r).is_err());
    r = row(&c);
    r.sum[1] = 1;
    assert!(w.append(&r).is_err());
    drop(w);
    assert!(review(&root.join("obs-test/spark-0.h5.partial")).is_err());
    std::fs::remove_dir_all(root).unwrap();
}
#[test]
fn abort_is_readable_but_not_complete_and_corruption_is_detected() {
    let root = directory();
    let mut c = contract(0);
    c.end_sample0 = "320003416".into();
    let mut w = Writer::create(&root, c.clone()).unwrap();
    w.append(&row(&c)).unwrap();
    let path = w.seal("operator stop").unwrap();
    assert_eq!(review(&path).unwrap()["complete"], false);
    {
        let f = hdf5::File::open_rw(&path).unwrap();
        let ds = f.dataset("visibility/sum").unwrap();
        let mut v = ds.read_raw::<i64>().unwrap();
        v[2] += 1;
        ds.write_raw(&v).unwrap();
    }
    assert!(review(&path).is_err());
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn actual_v6_packets_four_boards_four_shards_to_integer_products() {
    use xengine_core::node::{correlate_exact, ApprovedContext, Assembler};
    use xengine_output::node_pipeline::Recorder;
    use xengine_protocol::{IndependentIdentity, T510SpecHeader};
    for rate in [160000000, 320000000] {
        let stride = if rate == 320000000 { 4096 } else { 8192 };
        let root = directory();
        for node in 0..4 {
            let mut c = contract(node);
            c.sample_rate_hz = rate;
            c.end_sample0 = (3416 + 3 * stride).to_string();
            c.science["spectrum_origin_sample0"] = json!("3416");
            let mut approvals = Vec::new();
            let mut templates = Vec::new();
            for board in 0..4 {
                let mut h = T510SpecHeader::new_with_sample_rate(board, 0, 0, rate).unwrap();
                h.version = 6;
                h.sample0 = 3416 + u64::from(board) * 4096;
                h.correction_id = 100 + u64::from(board);
                h.model_tag = 200 + u64::from(board);
                h.independent = IndependentIdentity {
                    receive_session_id: 20 + u64::from(board),
                    time_mapping_id: 30 + u64::from(board),
                    time_anchor_sample0: h.sample0,
                    independent_quality: 2u64 << 32,
                    ..Default::default()
                };
                approvals.push(ApprovedContext {
                    board_id: board,
                    start_sample0: c.start_sample0.clone(),
                    end_sample0: c.end_sample0.clone(),
                    header: h.encode(),
                });
                templates.push(h);
            }
            // Save the approval, rather than only the observed identities.
            c.science["approved_contexts"] = serde_json::to_value(&approvals).unwrap();
            let mut assembler = Assembler::new(c.clone(), approvals, 8).unwrap();
            let mut recorder = Recorder::new(&root, c.clone(), 4).unwrap();
            // Reverse arrival order, different local origins and per-board IDs.
            for t in (0..3).rev() {
                for board in (0..4).rev() {
                    for block in &c.assignments[node].blocks {
                        if node == 1 && board == 3 && t == 1 && *block == 4 {
                            continue;
                        }
                        let mut h = templates[board];
                        h.sample0 += t * stride;
                        h.block_index = *block;
                        h.chan0 = u32::from(*block) * 256;
                        h.spec_half_band = *block >= 8;
                        h.frame_id = t * 16 + u64::from(*block);
                        h.seq_no = h.frame_id as u32;
                        if node == 2 && board == 1 && t == 1 {
                            h.correction_flags = 2;
                        }
                        let mut packet = h.encode();
                        for _ch in 0..256 {
                            for lane in 0..8 {
                                // Includes IQ16 negative endpoint and nonzero complex phase.
                                let re = if board == 0 && lane == 0 {
                                    -32768i16
                                } else {
                                    (board * 8 + lane + 1) as i16
                                };
                                let im = (board as i16 - lane as i16) * 11;
                                packet.extend_from_slice(&re.to_le_bytes());
                                packet.extend_from_slice(&im.to_le_bytes());
                            }
                        }
                        assembler
                            .push(&packet, h.source_port(), h.destination_port())
                            .unwrap();
                        if node == 3 && t == 1 && board == 0 && *block == 12 {
                            assembler
                                .push(&packet, h.source_port(), h.destination_port())
                                .unwrap();
                        }
                    }
                }
            }
            let frames = assembler
                .drain_before(decimal(&c.end_sample0).unwrap())
                .unwrap();
            let mut cpu =
                |iq: &[i16], valid: &[u8], t: usize| correlate_exact(iq, valid, t, 256, 32);
            recorder.ingest(frames, &mut cpu).unwrap();
            let path = recorder
                .finish(decimal(&c.end_sample0).unwrap(), "completed", &mut cpu)
                .unwrap();
            assert_eq!(review(&path).unwrap()["complete"], true);
            let file = hdf5::File::open(path).unwrap();
            let sums = file
                .dataset("visibility/sum")
                .unwrap()
                .read_raw::<i64>()
                .unwrap();
            let counts = file
                .dataset("visibility/valid_count")
                .unwrap()
                .read_raw::<u64>()
                .unwrap();
            for (ci, bin) in c.bins().iter().enumerate() {
                for (p, &[a, b]) in c.pairs().iter().enumerate() {
                    let lost = (node == 1 && bin / 256 == 4 && (a / 8 == 3 || b / 8 == 3))
                        || (node == 2 && (a / 8 == 1 || b / 8 == 1));
                    let count = if lost { 2 } else { 3 };
                    let k = ci * 528 + p;
                    assert_eq!(counts[k], count);
                    let value = |i: u32| {
                        let re = if i == 0 { -32768 } else { i64::from(i + 1) };
                        let im = (i64::from(i / 8) - i64::from(i % 8)) * 11;
                        (re, im)
                    };
                    let (ar, ai) = value(a);
                    let (br, bi) = value(b);
                    assert_eq!(sums[k * 2], (ar * br + ai * bi) * count as i64);
                    assert_eq!(sums[k * 2 + 1], (ai * br - ar * bi) * count as i64);
                }
            }
        }
        std::fs::remove_dir_all(root).unwrap();
    }
}

#[test]
fn interrupted_file_exposes_only_verified_commits_without_claiming_complete() {
    let root = directory();
    let c = contract(0);
    let mut w = Writer::create(&root, c.clone()).unwrap();
    w.append(&row(&c)).unwrap();
    let partial = root.join("obs-test/spark-0.h5.partial");
    let report = xengine_output::observation::review_committed(&partial).unwrap();
    assert_eq!(report["status"], "UNSEALED");
    assert_eq!(report["committed_rows"], 1);
    assert_eq!(report["complete"], false);
    drop(w);
    // A write interrupted after resize, before the next commit, is not data.
    {
        let f = hdf5::File::open_rw(&partial).unwrap();
        let ds = f.dataset("visibility/sum").unwrap();
        ds.resize((2, 1024, 528, 2)).unwrap();
    }
    assert_eq!(
        xengine_output::observation::review_committed(&partial).unwrap()["committed_rows"],
        1
    );
    assert!(review(&partial).is_err());
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn selected_dump_grid_has_no_extra_one_second_copy_at_either_rate() {
    use xengine_core::node::{correlate_exact, Block, Frame};
    use xengine_output::node_pipeline::Recorder;
    for rate in [160000000, 320000000] {
        for ms in [100, 500, 1000] {
            let root = directory();
            let mut c = contract(0);
            c.inputs.truncate(2);
            c.boards.truncate(1);
            c.assignments = vec![Assignment {
                node_id: c.node_id.clone(),
                blocks: (0..16).collect(),
            }];
            c.sample_rate_hz = rate;
            c.dump_ms = ms;
            c.science["spectrum_origin_sample0"] = json!("3416");
            let width = u64::from(ms) * 320000;
            c.end_sample0 = (3416 + 2 * width).to_string();
            let stride = if rate == 320000000 { 4096 } else { 8192 };
            let mut r = Recorder::new(&root, c.clone(), 32).unwrap();
            let mut h =
                xengine_protocol::T510SpecHeader::new_with_sample_rate(0, 0, 0, rate).unwrap();
            h.sample0 = 3416;
            let mut frames = Vec::new();
            for t in [3416, 3416 + width.div_ceil(stride) * stride] {
                let blocks = c
                    .bins()
                    .chunks(256)
                    .map(|b| Block {
                        block: (b[0] / 256) as u16,
                        iq: vec![1; 256 * 2 * 2],
                        valid: vec![1, 1],
                        flags: vec![0, 0],
                        contexts: vec![Some(h.encode())],
                    })
                    .collect();
                frames.push(Frame { sample0: t, blocks });
            }
            let mut cpu = |iq: &[i16], v: &[u8], n| correlate_exact(iq, v, n, 256, 2);
            r.ingest(frames, &mut cpu).unwrap();
            let path = r
                .finish(decimal(&c.end_sample0).unwrap(), "completed", &mut cpu)
                .unwrap();
            assert_eq!(review(&path).unwrap()["rows"], 2);
            let f = hdf5::File::open(path).unwrap();
            assert!(!f.link_exists("one_second"));
            assert!(!f.link_exists("native"));
            assert_eq!(
                f.dataset("time/start_sample0")
                    .unwrap()
                    .read_raw::<u64>()
                    .unwrap(),
                [3416, 3416 + width]
            );
            assert!(f
                .dataset("visibility/valid_count")
                .unwrap()
                .read_raw::<u64>()
                .unwrap()
                .iter()
                .all(|&n| n == 1));
            drop(f);
            std::fs::remove_dir_all(root).unwrap();
        }
    }
}
