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

#[test]
fn coverage_checks_every_channel_and_last_baseline_across_block_boundaries() {
    use xengine_output::node_pipeline::{validate_coverage,ValidRun};
    use xengine_protocol::T510SpecHeader;
    let mut c=contract(0);c.science["spectrum_origin_sample0"]=json!("3416");
    let pairs=c.pairs().len();let bins=c.bins();let cells=pairs*bins.len();
    let runs=bins.chunks(256).map(|bins|ValidRun {
        first_sample0:"3416".into(),spectra:1,block:(bins[0]/256) as u16,
        valid_inputs:vec![1;c.inputs.len()],flags:vec![0;c.inputs.len()],
        contexts:c.boards.iter().map(|b|Some(T510SpecHeader::new_with_sample_rate(b.board_id,0,0,320_000_000).unwrap().correction_identity())).collect(),
        output_scales:vec![],packet_correction_flags:vec![],
    }).collect::<Vec<_>>();
    let mut row=Row {start:3416,end:3416+4096,dump_index:0,sum:vec![],count:vec![1;cells],flags:vec![0;cells],
        provenance:json!({"schema":"xengine.valid-runs.v1","spectrum_origin_sample0":"3416","stride":4096,"expected_spectra":1,"valid_runs":runs})};
    validate_coverage(&c,&row).unwrap();
    for channel in [0,255,256,bins.len()-1] {
        let cell=channel*pairs+pairs-1;
        row.count[cell]=2;assert!(validate_coverage(&c,&row).is_err());row.count[cell]=1;
        row.flags[cell]=xengine_core::node::MISSING;assert!(validate_coverage(&c,&row).is_err());row.flags[cell]=0;
    }
    row.provenance["valid_runs"]=json!([]);row.count.fill(0);row.flags.fill(xengine_core::node::MISSING);
    validate_coverage(&c,&row).unwrap();
}

#[test]
fn mapped_integrations_preserve_missing_invalid_and_valid_time_provenance() {
    use xengine_core::node::{correlate_exact, Block, Frame, INVALID, MISSING};
    use xengine_output::node_pipeline::{OutputScale, Recorder, ValidRun};
    use xengine_protocol::{IndependentIdentity, T510SpecHeader};
    for rate in [160_000_000, 320_000_000] {
        let stride = if rate == 320_000_000 { 4096 } else { 8192 };
        let mut c = contract(0);
        c.sample_rate_hz = rate;
        c.dump_ms = 100;
        c.end_sample0 = (3416 + 3 * stride).to_string();
        c.science["spectrum_origin_sample0"] = json!("3416");
        let n = c.inputs.len();
        let pairs = c.pairs();
        let bins = c.bins();
        let cells = bins.len() * pairs.len();
        let mut direct = Recorder::live(c.clone(), 512).unwrap();
        let mut replay = Recorder::live(c.clone(), 512).unwrap();
        let mut sum = vec![0i64; cells * 2];
        let mut count = vec![0u64; cells];
        for t in 0..3 {
            let first = 3416 + t * stride;
            let mut blocks = Vec::new();
            let mut runs = Vec::new();
            for (bi, chunk) in bins.chunks(256).enumerate() {
                let block = (chunk[0] / 256) as u16;
                let headers = c
                    .boards
                    .iter()
                    .map(|board| {
                        if bi == 0 && board.board_id == 3 && t == 1 {
                            return None;
                        }
                        let mut h =
                            T510SpecHeader::new_with_sample_rate(board.board_id, block, t, rate)
                                .unwrap();
                        h.version = 6;
                        h.sample0 = first + u64::from(board.board_id) * 4096;
                        h.correction_id = 100 + u64::from(board.board_id);
                        h.independent = IndependentIdentity {
                            receive_session_id: 20 + u64::from(board.board_id),
                            time_mapping_id: 30 + u64::from(board.board_id),
                            time_anchor_sample0: 3416 + u64::from(board.board_id) * 4096,
                            independent_quality: 2u64 << 32,
                            ..Default::default()
                        };
                        if board.board_id == 1 && t == 2 {
                            h.correction_flags = 2;
                        }
                        Some(h)
                    })
                    .collect::<Vec<_>>();
                let valid = c
                    .inputs
                    .iter()
                    .map(|i| {
                        u8::from(headers[i.board_id as usize].is_some_and(|h| h.correction_valid()))
                    })
                    .collect::<Vec<_>>();
                let flags = c
                    .inputs
                    .iter()
                    .map(|i| match headers[i.board_id as usize] {
                        None => MISSING,
                        Some(h) if !h.correction_valid() => INVALID,
                        _ => 0,
                    })
                    .collect::<Vec<_>>();
                let iq = (0..256)
                    .flat_map(|_| {
                        (0..n).flat_map(|i| {
                            [
                                (i as i16 + 1) * 173,
                                if i == 0 { i16::MIN } else { -(i as i16) * 41 },
                            ]
                        })
                    })
                    .collect::<Vec<_>>();
                let result = correlate_exact(&iq, &valid, 1, 256, n).unwrap();
                let offset = bi * 256 * pairs.len();
                for (dst, v) in sum[offset * 2..(offset + 256 * pairs.len()) * 2]
                    .iter_mut()
                    .zip(result.0)
                {
                    *dst += v;
                }
                for (dst, v) in count[offset..offset + 256 * pairs.len()]
                    .iter_mut()
                    .zip(result.1)
                {
                    *dst += v;
                }
                runs.push(ValidRun {
                    first_sample0: first.to_string(),
                    spectra: 1,
                    block,
                    valid_inputs: valid.clone(),
                    flags: flags.clone(),
                    packet_correction_flags: headers
                        .iter()
                        .map(|h| h.map(|h| h.correction_flags))
                        .collect(),
                    contexts: headers
                        .iter()
                        .map(|h| h.map(|h| h.correction_identity()))
                        .collect(),
                    output_scales: headers
                        .iter()
                        .map(|h| {
                            h.map(|h| OutputScale {
                                scale_id: h.scale_id,
                                scale_mode: h.scale_mode,
                                fft_shift: h.fft_shift,
                            })
                        })
                        .collect(),
                });
                blocks.push(Block {
                    block,
                    iq,
                    valid,
                    flags,
                    contexts: headers.iter().map(|h| h.map(|h| h.encode())).collect(),
                });
            }
            direct.ingest_mapped_metadata(first, 1, runs).unwrap();
            replay
                .ingest(
                    vec![Frame {
                        sample0: first,
                        blocks,
                    }],
                    &mut |iq, mask, nframes| correlate_exact(iq, mask, nframes, 256, n),
                )
                .unwrap();
        }
        let end = decimal(&c.end_sample0).unwrap();
        // Publishing provenance without the completed GPU array is forbidden.
        assert!(direct.advance_mapped(end).is_err());
        direct.set_mapped_products(&sum, &count).unwrap();
        direct.advance_mapped(end).unwrap();
        replay
            .advance(end, &mut |iq, mask, nframes| {
                correlate_exact(iq, mask, nframes, 256, n)
            })
            .unwrap();
        let a = direct.take_products().remove(0);
        let b = replay.take_products().remove(0);
        assert_eq!(a.sum, b.sum);
        assert_eq!(a.count, b.count);
        assert_eq!(a.flags, b.flags);
        assert_eq!(a.provenance, b.provenance);
        assert!(a.flags.iter().any(|f| *f & MISSING != 0));
        assert!(a.flags.iter().any(|f| *f & INVALID != 0));
        assert_eq!(a.count[0], 3);
        let mut bad = count.clone();
        bad[0] += 1;
        let mut wrong = Recorder::live(c, 512).unwrap();
        // Shape/state alone cannot manufacture a completed mapped integration.
        assert!(wrong.set_mapped_products(&sum, &bad).is_err());
    }
}
fn contract(node: usize) -> Contract {
    Contract {
        contract_version: 3,
        data_origin: "simulator".into(),
        selected_blocks: (0..16).collect(),
        routes: vec![],
        observation_id: "obs-test".into(),
        node_id: format!("spark-{node}"),
        instance_id: format!("proc-{node}"),
        owner_generation: "9007199254740999".into(),
        sample_rate_hz: 320000000,
        center_hz: 200000000.,
        fft_length: 4096,
        dump_ms: 500,
        integration_spectra: None,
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
    c.data_origin = "hardware".into();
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
        for ms in [100, 200, 500, 1000] {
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

#[test]
fn actual_output_scales_are_sealed_per_board_and_split_valid_runs() {
    use xengine_core::node::{correlate_exact, Block, Frame, MISSING};
    use xengine_output::node_pipeline::{Recorder, ValidRun};
    use xengine_protocol::T510SpecHeader;
    let root = directory();
    let mut c = contract(0);
    c.boards.truncate(2);
    c.inputs.truncate(2);
    c.inputs[1].board_id = 1;
    c.inputs[1].board_input = 0;
    c.selected_blocks = vec![0];
    c.assignments = vec![Assignment {
        node_id: c.node_id.clone(),
        blocks: vec![0],
    }];
    c.dump_ms = 100;
    c.end_sample0 = (3416 + 4 * 4096).to_string();
    c.science["spectrum_origin_sample0"] = json!("3416");
    let mut recorder = Recorder::new(&root, c.clone(), 4).unwrap();
    let frames = (0..4)
        .map(|n| {
            let mut left = T510SpecHeader::new_with_sample_rate(0, 0, 0, c.sample_rate_hz).unwrap();
            left.scale_id = if n < 2 { 7 } else { 8 };
            left.scale_mode = 1;
            left.fft_shift = 4095;
            let mut right = left;
            right.board_id = 1;
            right.scale_id = 19;
            right.scale_mode = 2;
            right.fft_shift = 1023;
            Frame {
                sample0: 3416 + n * 4096,
                blocks: vec![Block {
                    block: 0,
                    iq: vec![1; 256 * 2 * 2],
                    valid: vec![1, u8::from(n != 3)],
                    flags: vec![0, if n == 3 { MISSING } else { 0 }],
                    contexts: vec![Some(left.encode()), (n != 3).then(|| right.encode())],
                }],
            }
        })
        .collect();
    let mut cpu = |iq: &[i16], mask: &[u8], n| correlate_exact(iq, mask, n, 256, 2);
    recorder.ingest(frames, &mut cpu).unwrap();
    let path = recorder
        .finish(decimal(&c.end_sample0).unwrap(), "completed", &mut cpu)
        .unwrap();
    assert_eq!(review(&path).unwrap()["acquisition_result"], "FAIL");
    let file = hdf5::File::open(&path).unwrap();
    let provenance: serde_json::Value = serde_json::from_slice(
        &file
            .dataset("provenance/bytes")
            .unwrap()
            .read_raw::<u8>()
            .unwrap(),
    )
    .unwrap();
    let runs = provenance["valid_runs"].as_array().unwrap();
    assert_eq!(
        runs.len(),
        3,
        "scale change must split otherwise identical identities"
    );
    assert_eq!(runs[0]["spectra"], 2);
    assert_eq!(runs[0]["contexts"], runs[1]["contexts"]);
    assert_eq!(
        runs[0]["output_scales"],
        json!([
            {"scale_id":7,"scale_mode":1,"fft_shift":4095},
            {"scale_id":19,"scale_mode":2,"fft_shift":1023},
        ])
    );
    assert_eq!(runs[1]["output_scales"][0]["scale_id"], 8);
    assert!(runs[2]["output_scales"][1].is_null());
    // Legacy content remains readable without inventing missing execution data.
    let mut old = runs[0].clone();
    old.as_object_mut().unwrap().remove("output_scales");
    assert!(serde_json::from_value::<ValidRun>(old)
        .unwrap()
        .output_scales
        .is_empty());
    drop(file);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn all_dump_intervals_preserve_joint_counts_and_a_completely_empty_window() {
    use xengine_core::node::{correlate_exact, Block, Frame, MISSING};
    use xengine_output::node_pipeline::Recorder;
    for ms in [100,200,500,1000] {
        let root=directory();let mut c=contract(0);
        c.inputs.truncate(2);c.boards.truncate(1);
        c.selected_blocks=vec![15];c.assignments=vec![Assignment {node_id:c.node_id.clone(),blocks:vec![15]}];
        c.dump_ms=ms;c.science["spectrum_origin_sample0"]=json!("3416");
        let width=u64::from(ms)*320000;c.end_sample0=(3416+2*width).to_string();
        let h=xengine_protocol::T510SpecHeader::new_with_sample_rate(0,15,0,320_000_000).unwrap();
        let frames=[[1,0],[0,1],[1,1]].into_iter().enumerate().map(|(t,valid)| {
            Frame {sample0:3416+t as u64*4096,blocks:vec![Block {block:15,
                iq:(0..256*2).flat_map(|_|[3,4]).collect(),valid:valid.to_vec(),
                flags:valid.map(|v|if v==0 {MISSING}else{0}).to_vec(),contexts:vec![Some(h.encode())]}]}
        }).collect();
        let mut recorder=Recorder::new(&root,c.clone(),32).unwrap();
        let mut cpu=|iq:&[i16],v:&[u8],n|correlate_exact(iq,v,n,256,2);
        recorder.ingest(frames,&mut cpu).unwrap();
        let path=recorder.finish(3416+2*width,"completed",&mut cpu).unwrap();
        let reviewed=review(&path).unwrap();assert_eq!(reviewed["rows"],2);
        let f=hdf5::File::open(path).unwrap();
        let count=f.dataset("visibility/valid_count").unwrap().read_raw::<u64>().unwrap();
        let sums=f.dataset("visibility/sum").unwrap().read_raw::<i64>().unwrap();
        let flags=f.dataset("visibility/flags").unwrap().read_raw::<u32>().unwrap();
        for ch in 0..256 {
            assert_eq!(&count[ch*3..ch*3+3],&[2,1,2]);
            assert_eq!(&sums[ch*6..ch*6+6],&[50,0,25,0,50,0]);
        }
        assert!(count[256*3..].iter().all(|v|*v==0));
        assert!(sums[256*6..].iter().all(|v|*v==0));
        assert!(flags.iter().all(|v|*v==MISSING));
        assert_eq!(f.dataset("time/end_sample0").unwrap().read_raw::<u64>().unwrap(),vec![3416+width,3416+2*width]);
        drop(f);std::fs::remove_dir_all(root).unwrap();
    }
}

#[test]
fn batched_durability_preserves_dump_rows_and_only_publishes_verified_prefixes() {
    for ms in [100,200,500,1000] {
        let root=directory();let mut c=contract(0);
        c.inputs.truncate(1);c.boards.truncate(1);c.selected_blocks=vec![15];
        c.assignments=vec![Assignment {node_id:c.node_id.clone(),blocks:vec![15]}];
        c.dump_ms=ms;c.science["archive_commit_ms"]=json!(1000);
        let width=u64::from(ms)*320000;let batch=1000/ms;
        c.end_sample0=(3416+(u64::from(batch)+2)*width).to_string();
        let mut writer=Writer::create(&root,c.clone()).unwrap();
        let partial=root.join("obs-test/spark-0.h5.partial");
        for i in 0..batch+1 {
            let mut r=row(&c);r.start=3416+u64::from(i)*width;r.end=r.start+width;r.dump_index=u64::from(i);
            writer.append(&r).unwrap();
            let verified=xengine_output::observation::review_committed(&partial).unwrap();
            assert_eq!(verified["committed_rows"],((i+1)/batch)*batch);
            assert_eq!(verified["complete"],false);
        }
        // Normal stop persists the final short batch without changing dump size.
        let path=writer.seal("stopped").unwrap();let verified=review(&path).unwrap();
        assert_eq!(verified["rows"],batch+1);assert_eq!(verified["complete"],false);
        let f=hdf5::File::open(path).unwrap();
        let starts=f.dataset("time/start_sample0").unwrap().read_raw::<u64>().unwrap();
        assert!(starts.windows(2).all(|v|v[1]-v[0]==width));
        drop(f);std::fs::remove_dir_all(root).unwrap();
    }
}

#[test]
fn borrowed_live_row_changes_only_the_file_local_index_and_still_reviews() {
    let root=directory();let mut c=contract(0);
    c.inputs.truncate(1);c.boards.truncate(1);c.selected_blocks=vec![15];
    c.assignments=vec![Assignment {node_id:c.node_id.clone(),blocks:vec![15]}];
    let mut r=row(&c);r.dump_index=9007199254740999;
    let mut writer=Writer::create(&root,c.clone()).unwrap();
    assert!(writer.append(&r).is_err());
    writer.append_reindexed(&r).unwrap();
    assert_eq!(r.dump_index,9007199254740999);
    let path=writer.seal("completed").unwrap();assert_eq!(review(&path).unwrap()["rows"],1);
    let f=hdf5::File::open(path).unwrap();
    assert_eq!(f.dataset("time/dump_index").unwrap().read_raw::<u64>().unwrap(),vec![0]);
    assert_eq!(f.dataset("visibility/sum").unwrap().read_raw::<i64>().unwrap(),r.sum);
    assert_eq!(f.dataset("visibility/valid_count").unwrap().read_raw::<u64>().unwrap(),r.count);
    assert_eq!(f.dataset("visibility/flags").unwrap().read_raw::<u32>().unwrap(),r.flags);
    drop(f);std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn integer_spectrum_windows_preserve_exact_sums_missing_counts_and_v2_archive() {
    use xengine_core::node::{Block,Frame,correlate_exact,MISSING};
    use xengine_output::node_pipeline::Recorder;
    for n in [1u64,3,33] {
        let mut c=contract(0);c.contract_version=4;c.integration_spectra=Some(n.to_string());
        c.inputs.truncate(2);c.boards.truncate(1);c.assignments.truncate(1);c.assignments[0].blocks=vec![15];c.selected_blocks=vec![15];
        c.science["spectrum_origin_sample0"]=json!("3416");c.end_sample0=(3416+(2*n+1)*4096).to_string();
        let dir=directory();let mut r=Recorder::new(&dir,c.clone(),17).unwrap();
        let mut reference=|iq:&[i16],valid:&[u8],spectra|correlate_exact(iq,valid,spectra,256,2);
        let frames=(0..2*n+1).map(|t| {
            let h=xengine_protocol::T510SpecHeader::new_with_sample_rate(0,15,t,320_000_000).unwrap();
            let missing=t==2;let values=[(t+1) as i16,2,3,(t%5) as i16];
            Frame{sample0:3416+t*4096,blocks:vec![Block{block:15,iq:values.repeat(256),valid:vec![1,u8::from(!missing)],flags:vec![0,if missing{MISSING}else{0}],contexts:vec![Some(h.encode())]}]}
        }).collect();
        r.ingest(frames,&mut reference).unwrap();
        let file=r.finish(3416+(2*n+1)*4096,"completed",&mut reference).unwrap();
        review(&file).unwrap();let f=hdf5::File::open(file).unwrap();
        assert_eq!(f.dataset("observation/schema").unwrap().read_raw::<u8>().unwrap(),b"xengine.node-observation.v2");
        let starts=f.dataset("time/start_frame").unwrap().read_raw::<u64>().unwrap();assert_eq!(starts,vec![0,n,2*n]);
        let spans=f.dataset("time/span_frames").unwrap().read_raw::<u64>().unwrap();assert_eq!(spans,vec![n,n,1]);
        let counts=f.dataset("visibility/valid_count").unwrap().read_raw::<u64>().unwrap();
        let sums=f.dataset("visibility/sum").unwrap().read_raw::<i64>().unwrap();
        for row in 0..3 {let first=starts[row];let end=first+spans[row];
            for (p,[a,b]) in c.pairs().into_iter().enumerate() {let mut expected=[0i64;2];let mut count=0;
                for t in first..end {if t==2 && (a==1 || b==1){continue;}let q=[[(t+1) as i64,2],[3,(t%5) as i64]];let x=q[a as usize];let y=q[b as usize];expected[0]+=x[0]*y[0]+x[1]*y[1];expected[1]+=x[1]*y[0]-x[0]*y[1];count+=1;}
                for ch in 0..256 {let k=(row*256+ch)*3+p;assert_eq!(counts[k],count);assert_eq!(&sums[k*2..k*2+2],&expected);}
            }
        }
    }
}
