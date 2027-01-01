//! Native offline checks. Real CUDA, synthetic SPEC; never opens a NIC.
use super::*;
use crate::net::Ring;
use xengine_gpu::{RingInput, RingMemory};

#[test]
#[ignore = "native CUDA masked streaming oracle; synthetic input, no NIC"]
fn streaming_missing_data_matches_masked_cpu_reference() {
    let cpu=std::env::var("XENGINE_GPU_CHECK_CPU").ok().map(|s|s.parse().unwrap()).unwrap_or(18);
    let prepare_cpu=std::env::var("XENGINE_PREPARE_CPU").ok().filter(|s|!s.is_empty()).map(|s|s.parse().unwrap())
        .unwrap_or_else(||affinity::current_mask().unwrap().into_iter().find(|c|*c!=cpu).unwrap());
    affinity::validate_placement(&[prepare_cpu],cpu).unwrap();affinity::pin_current(cpu).unwrap();
    let device=std::env::var("XENGINE_GPU_CHECK_DEVICE").ok().map(|s|s.parse().unwrap()).unwrap_or(0);
    xengine_gpu::memory_info(device).unwrap();
    let (mut c,a)=super::tests::fixture(2,1,0,false);
    c.selected_blocks=vec![15];c.assignments[0].blocks=vec![15];
    let wiring=c.inputs.iter().rev().map(|i|(i.board_id,i.board_input)).collect::<Vec<_>>();
    for (input,(board,lane)) in c.inputs.iter_mut().zip(wiring) {input.board_id=board;input.board_input=lane;}
    let missing=|board:usize,t:usize|match board {0=>t%64==0 || [512,4096,7812].contains(&t),_=>t%97==31 || [32,513,4097].contains(&t)};
    let invalid=|board:usize,t:usize|board==0 && t==1000;
    for memory in [RingMemory::Mapped,RingMemory::Staged] {
    let rings=mapped::allocate(&c,8192).unwrap();
    for r in rings.iter() {
        let board=r.route.board_id as usize;
        let p=super::tests::packet(&c,&a[board],r.route.block_index,3416);
        let (h,payload)=Header::decode_datagram(&p.bytes).unwrap();
        for _ in 0..8175 {r.ring.push(h,payload).unwrap();}
        r.ring.release_through(8175).unwrap();
        for t in 0..8192 {
            if missing(board,t) {continue;}
            let p=super::tests::packet(&c,&a[board],r.route.block_index,3416+t as u64*4096);
            let (mut h,_)=Header::decode_datagram(&p.bytes).unwrap();
            if invalid(board,t) {h.correction_flags=2;}
            let mut payload=vec![0u8;8192];
            for ch in 0..256 {for lane in 0..8 {for part in 0..2 {
                let at=(ch*16+lane*2+part)*2;
                payload[at..at+2].copy_from_slice(&value(t,0,board,lane,ch,part).to_le_bytes());
            }}}
            r.ring.push(h,&payload).unwrap();
        }
    }
    let mut data=mapped::DataPlane::new(&c,rings.clone(),4096,memory).unwrap();
    data.configure_streaming(&Config {prepare_cpu:Some(prepare_cpu),gpu_cpu:cpu,gpu_batch:4096,..Config::default()});
    let view=Arc::new(Mutex::new(View::default()));view.lock().state="RECEIVING".into();
    let mut live=None;let mut probe=Probe::new(&c);let approved=approvals::PacketApprovals::new(&c,&a).unwrap();
    while data.poll(&c,&approved,&mut probe,true,&mut live,&view,true).unwrap() {}
    let v=view.lock();assert_eq!(v.rows,1);let row=v.product.as_ref().unwrap();
    assert_eq!((row.start,row.end),(3416,3416+BASE));
    for (pi,[left,right]) in c.pairs().into_iter().enumerate() {
        let l=&c.inputs[left as usize];let r=&c.inputs[right as usize];
        let valid=|t|!missing(l.board_id as usize,t) && !missing(r.board_id as usize,t)
            && !invalid(l.board_id as usize,t) && !invalid(r.board_id as usize,t);
        let count=(0..7813).filter(|t|valid(*t)).count() as u64;
        let flags=xengine_core::node::MISSING | if l.board_id==0 || r.board_id==0 {xengine_core::node::INVALID} else {0};
        for ch in 0..256 {assert_eq!(row.count[ch*136+pi],count);assert_eq!(row.flags[ch*136+pi],flags);}
        for ch in [0,127,255] {
            let (mut re,mut im)=(0i64,0i64);
            for t in (0..7813).filter(|t|valid(*t)) {
                let ar=i64::from(value(t,0,l.board_id as usize,l.board_input as usize,ch,0));
                let ai=i64::from(value(t,0,l.board_id as usize,l.board_input as usize,ch,1));
                let br=i64::from(value(t,0,r.board_id as usize,r.board_input as usize,ch,0));
                let bi=i64::from(value(t,0,r.board_id as usize,r.board_input as usize,ch,1));
                re+=ar*br+ai*bi;im+=ai*br-ar*bi;
            }
            let cell=ch*136+pi;assert_eq!(&row.sum[cell*2..cell*2+2],&[re,im]);
        }
    }
    assert!(rings.iter().all(|r|r.ring.len()==0));
    assert_eq!(data.batches,3,"missing data must not fragment GPU launches");
    }
}

#[test]
#[ignore = "native CUDA empty-window and non-overlapping validity oracle; no NIC"]
fn streaming_empty_window_keeps_zero_joint_count_and_missing_flags() {
    let cpu=std::env::var("XENGINE_GPU_CHECK_CPU").ok().map(|s|s.parse().unwrap()).unwrap_or(18);
    let prepare=std::env::var("XENGINE_PREPARE_CPU").unwrap().parse().unwrap();
    affinity::pin_current(cpu).unwrap();
    let (mut c,a)=super::tests::fixture(2,1,0,false);
    c.selected_blocks=vec![15];c.assignments[0].blocks=vec![15];
    for memory in [RingMemory::Mapped,RingMemory::Staged] {
        let rings=mapped::allocate(&c,8192).unwrap();
        for r in rings.iter() {
            // The boards each supply one different time in window zero,
            // nothing in window one, then a future packet closes both windows.
            for time in [3416+u64::from(r.route.board_id)*4096,3416+2*BASE] {
                let p=super::tests::packet(&c,&a[r.route.board_id as usize],15,time);
                let (h,payload)=Header::decode_datagram(&p.bytes).unwrap();r.ring.push(h,payload).unwrap();
            }
        }
        let mut data=mapped::DataPlane::new(&c,rings.clone(),4096,memory).unwrap();
        data.configure_streaming(&Config {prepare_cpu:Some(prepare),gpu_cpu:cpu,gpu_batch:4096,..Config::default()});
        let view=Arc::new(Mutex::new(View::default()));view.lock().state="RECEIVING".into();
        let mut probe=Probe::new(&c);let mut live=None;
        let approved=approvals::PacketApprovals::new(&c,&a).unwrap();
        while data.poll(&c,&approved,&mut probe,true,&mut live,&view,true).unwrap() {}
        let v=view.lock();assert_eq!(v.rows,2);
        let row=v.product.as_ref().unwrap();assert_eq!((row.start,row.end),(3416+BASE,3416+2*BASE));
        assert!(row.count.iter().all(|n|*n==0));assert!(row.sum.iter().all(|n|*n==0));
        assert!(row.flags.iter().all(|n|*n==xengine_core::node::MISSING));
    }
}

#[test]
#[ignore = "native CUDA mapped integer windows with explicit mlock; synthetic input, no NIC"]
fn integer_window_batch_diagnostics() {
    check_window_batches(8, 160000);
}

#[test]
#[ignore = "Spark mapped 4096-channel windows, synthetic SPEC, no NIC"]
fn full_band_integer_windows() {
    check_window_batches(16, 5000);
}

fn check_window_batches(blocks: u16, integration: u64) {
    let cpu = std::env::var("XENGINE_GPU_CHECK_CPU").unwrap().parse().unwrap();
    let prepare = std::env::var("XENGINE_PREPARE_CPU").unwrap().parse().unwrap();
    affinity::pin_current(cpu).unwrap();
    let device = std::env::var("XENGINE_GPU_CHECK_DEVICE").unwrap().parse().unwrap();
    xengine_gpu::memory_info(device).unwrap();
    let (mut c, a) = super::tests::fixture(2, 1, 0, false);
    c.contract_version = 4;
    c.integration_spectra = Some(integration.to_string());
    c.selected_blocks = (16 - blocks..16).collect();
    c.assignments[0].blocks = c.selected_blocks.clone();
    c.science["gpu_device"] = json!(device);
    let rings = mapped::allocate(&c, 8192).unwrap();
    for r in rings.iter() { r.ring.prepare_host_pages().unwrap(); }
    let mut data = mapped::DataPlane::new(&c, rings.clone(), 4096, RingMemory::Mapped).unwrap();
    let pages = crate::net::verify_host_pages(rings.iter().map(|r|r.ring.as_ref())).unwrap();
    assert_eq!(pages["iq_locked_bytes"], (u64::from(blocks) * 2 * 8192 * 8192).to_string());
    data.configure_streaming(&Config{prepare_cpu:Some(prepare),gpu_cpu:cpu,gpu_batch:4096,..Default::default()});
    let view = Arc::new(Mutex::new(View::default()));
    {
        let mut v = view.lock();
        v.state = "RECEIVING".into();
        v.integration_spectra = integration;
        v.compute = c.science["compute"].clone();
    }
    let dir = super::tests::root("integer-timing");
    let (sink, observer) = diagnostics::start(&dir,&c.observation_id,rings.clone(),view.clone()).unwrap();
    data.diagnostics = Some(sink);
    let mut live = None;
    let mut probe = Probe::new(&c);
    let approved = approvals::PacketApprovals::new(&c,&a).unwrap();
    for batch in 0..40 {
        for r in rings.iter() {
            let p = super::tests::packet(&c,&a[r.route.board_id as usize],r.route.block_index,3416);
            let (mut h,payload) = Header::decode_datagram(&p.bytes).unwrap();
            for t in 0..4096 {
                h.sample0 += if t==0 {batch*4096*4096} else {4096};
                r.ring.push(h,payload).unwrap();
            }
        }
        let deadline=Instant::now()+Duration::from_secs(5);
        while !data.poll(&c,&approved,&mut probe,true,&mut live,&view,false).unwrap() {
            assert!(Instant::now()<deadline);
            thread::sleep(Duration::from_micros(100));
        }
    }
    let timing = data.timing();
    assert!(timing["gpu_ms"].as_f64().unwrap()>0.);
    assert!(timing["integration_ms"].as_f64().unwrap()>0.);
    assert_eq!(data.batches,40);
    drop(data);
    observer.join().unwrap();
    let v = view.lock();
    assert_eq!(v.rows, 40 * 4096 / integration);
    let product = v.product.as_ref().unwrap();
    assert_eq!(product.count.len(), usize::from(blocks) * 256 * 136);
    assert!(product.count.iter().all(|n| *n == integration));
    assert!(product.flags.iter().all(|f| *f == 0));
    let trace=&v.compute["diagnostics"];
    assert_eq!(trace["telemetry_batches_missed"],"0");
    assert!(trace["last_batch"]["gpu_ms"].as_f64().unwrap()>0.);
    assert!(trace["last_batch"]["release_interval_ms"].as_f64().unwrap()>0.);
    assert!(trace["error"].is_null());
    assert!(Path::new(trace["latest_path"].as_str().unwrap()).is_file());
    eprintln!("{}",json!({"timing":timing,"diagnostics":trace,"pages":pages}));
    fs::remove_dir_all(dir).unwrap();
}

fn value(t: usize, block: usize, board: usize, lane: usize, ch: usize, part: usize) -> i16 {
    match (t + block + board + lane + ch + part) % 11 {
        0 => i16::MIN,
        1 => i16::MAX,
        _ => {
            (t * 317 + block * 101 + board * 173 + lane * 751 + ch * 43 + part * 2221) as u16 as i16
        }
    }
}
#[test]
#[cfg(feature = "cuda")]
#[ignore = "explicit native CUDA mapped/staged exactness and capacity matrix"]
fn node_ring_gpu_profiles() {
    ring_gpu_profiles(&[(1, 16), (8, 16), (16, 16), (32, 4), (64, 2), (128, 1)], true);
}

#[test]
#[ignore = "explicit native CUDA arbitrary-input exactness; no throughput claim"]
fn arbitrary_input_counts_match_both_memory_backends() {
    ring_gpu_profiles(&[(3, 1), (16, 8), (48, 2), (96, 1), (256, 1)], false);
}

fn ring_gpu_profiles(profiles: &[(usize, usize)], benchmark: bool) {
    let cpu = std::env::var("XENGINE_GPU_CHECK_CPU")
        .ok()
        .map(|s| s.parse().unwrap())
        .unwrap_or(18);
    let device = std::env::var("XENGINE_GPU_CHECK_DEVICE")
        .ok()
        .map(|s| s.parse().unwrap())
        .unwrap_or(0);
    affinity::pin_current(cpu).unwrap();
    xengine_gpu::memory_info(device).unwrap();
    eprintln!(
        "memory_capabilities={}",
        xengine_gpu::memory_capabilities(device).unwrap()
    );
    for &(inputs, blocks) in profiles {
        let boards = (inputs + 7) / 8;
        let spectra = 512;
        let rings = (0..boards * blocks)
            .map(|_| Ring::new(520).unwrap())
            .collect::<Vec<_>>();
        for (index, ring) in rings.iter().enumerate() {
            ring.producer.store(515, Ordering::Relaxed);
            ring.consumer.store(515, Ordering::Relaxed);
            for t in 0..spectra {
                let mut bytes = Vec::with_capacity(8192);
                for ch in 0..256 {
                    for lane in 0..8 {
                        for part in 0..2 {
                            bytes.extend_from_slice(
                                &value(t, index / boards, index % boards, lane, ch, part)
                                    .to_le_bytes(),
                            );
                        }
                    }
                }
                ring.push(
                    Header::new_with_sample_rate(
                        (index % boards) as u16,
                        (index / boards) as u16,
                        t as u64,
                        320_000_000,
                    )
                    .unwrap(),
                    &bytes,
                )
                .unwrap();
            }
        }
        let mapped = rings
            .iter()
            .map(|r| r.map_gpu().unwrap())
            .collect::<Vec<_>>();
        let mapping = (0..inputs)
            .rev()
            .map(|i| RingInput {
                board: (i / 8) as u32,
                lane: (i % 8) as u32,
            })
            .collect::<Vec<_>>();
        let mut gpu = GpuCorrelator::new(spectra, blocks * 256, inputs).unwrap();
        for memory in [RingMemory::Mapped, RingMemory::Staged] {
            let views = rings
                .iter()
                .zip(&mapped)
                .map(|(r, m)| {
                    let mut v = r.gpu_view(m);
                    if memory == RingMemory::Staged {
                        v.base = m.host_address();
                    }
                    v
                })
                .collect::<Vec<_>>();
            let mut masks = vec![1; boards * blocks];
            masks[boards * blocks - 1] = 0;
            let check = 17;
            let actual = unsafe {
                gpu.correlate_node_rings(&views, &masks, boards, &mapping, check, memory)
                    .unwrap()
            };
            // Independent per-block CPU oracle: arbitrary input permutation,
            // absent block/board, wrap, nonzero payload offsets and IQ16 extrema.
            for block in 0..blocks {
                let mut iq = Vec::new();
                let mut valid = Vec::new();
                for t in 0..check {
                    valid.extend(
                        mapping
                            .iter()
                            .map(|i| masks[block * boards + i.board as usize]),
                    );
                    for ch in 0..256 {
                        for i in &mapping {
                            for part in 0..2 {
                                iq.push(value(
                                    t,
                                    block,
                                    i.board as usize,
                                    i.lane as usize,
                                    ch,
                                    part,
                                ));
                            }
                        }
                    }
                }
                let expected =
                    xengine_core::node::correlate_exact(&iq, &valid, check, 256, inputs).unwrap();
                let cells = 256 * inputs * (inputs + 1) / 2;
                assert_eq!(
                    &actual.0[block * cells * 2..(block + 1) * cells * 2],
                    expected.0
                );
                assert_eq!(&actual.1[block * cells..(block + 1) * cells], expected.1);
            }
            let expected_sum = actual.0.to_vec();
            let expected_count = actual.1.to_vec();
            unsafe {
                gpu.accumulate_node_rings(&views, &masks, boards, &mapping, check, memory, false)
                    .unwrap();
            }
            let combined = gpu.node_products().unwrap();
            assert!(combined
                .0
                .iter()
                .zip(&expected_sum)
                .all(|(a, b)| *a == 2 * b));
            assert!(combined
                .1
                .iter()
                .zip(&expected_count)
                .all(|(a, b)| *a == 2 * b));
            masks.fill(0);
            let empty = unsafe {
                gpu.correlate_node_rings(&views, &masks, boards, &mapping, check, memory)
                    .unwrap()
            };
            assert!(empty.0.iter().all(|n| *n == 0) && empty.1.iter().all(|n| *n == 0));
            masks.fill(1);
            if inputs == 8 {
                for batch in 0..16 {
                    unsafe {
                        gpu.accumulate_node_rings(
                            &views,
                            &masks,
                            boards,
                            &mapping,
                            512,
                            memory,
                            batch == 0,
                        )
                        .unwrap();
                    }
                }
                assert!(unsafe {
                    gpu.accumulate_node_rings(&views, &masks, boards, &mapping, 1, memory, false)
                }
                .is_err());
                assert!(gpu.node_products().unwrap().1.iter().all(|n| *n == 8192));
            }
            if !benchmark {
                eprintln!(
                    "{}",
                    json!({"scope":"offline_cuda_arbitrary_inputs","memory_mode":memory.name(),"inputs":inputs,"boards":boards,"channels":blocks*256,"integer_oracle":"PASS","network_qualified":false,"throughput_qualified":false})
                );
                continue;
            }
            let start = Instant::now();
            let mut total = 0;
            while start.elapsed() < Duration::from_secs(2) {
                unsafe {
                    gpu.correlate_node_rings(&views, &masks, boards, &mapping, spectra, memory)
                        .unwrap();
                }
                total += spectra;
            }
            let multiple = total as f64 / start.elapsed().as_secs_f64() / 78125.;
            eprintln!(
                "{}",
                json!({"scope":"offline_cuda_rings","memory_mode":memory.name(),"inputs":inputs,"boards":boards,"channels":blocks*256,"realtime_multiple":multiple,"integer_oracle":"PASS","network_qualified":false})
            );
        }
    }
}

#[cfg(feature = "cuda")]
pub(super) fn full_pipeline_profiles() {
    let cpu = std::env::var("XENGINE_GPU_CHECK_CPU")
        .ok()
        .map(|s| s.parse::<usize>().unwrap())
        .unwrap_or(18);
    let rx_cpus: Vec<usize> = serde_json::from_str(
        &std::env::var("XENGINE_RX_CPUS")
            .unwrap_or("[2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17]".into()),
    )
    .unwrap();
    let prepare_cpu=std::env::var("XENGINE_PREPARE_CPU").ok().filter(|s|!s.is_empty()).map(|s|s.parse::<usize>().unwrap());
    let gpu_batch=std::env::var("XENGINE_GPU_BATCH").ok().map(|s|s.parse::<usize>().unwrap()).unwrap_or(512);
    let writer_cpu = std::env::var("XENGINE_WRITER_CPU")
        .ok()
        .map(|s| s.parse::<usize>().unwrap())
        .unwrap_or(19);
    affinity::validate_placement(
        &rx_cpus
            .iter()
            .copied()
            .chain([writer_cpu]).chain(prepare_cpu)
            .collect::<Vec<_>>(),
        cpu,
    )
    .unwrap();
    assert!(
        !rx_cpus.is_empty(),
        "packet qualification requires RX workers"
    );
    affinity::pin_current(cpu).unwrap();
    let device = std::env::var("XENGINE_GPU_CHECK_DEVICE")
        .ok()
        .map(|s| s.parse().unwrap())
        .unwrap_or(0);
    xengine_gpu::memory_info(device).unwrap();
    let capabilities = xengine_gpu::memory_capabilities(device).unwrap();
    let memory = RingMemory::select(
        &std::env::var("XENGINE_GPU_MEMORY_MODE").unwrap_or("auto".into()),
        capabilities,
    )
    .unwrap();
    let mut reports = Vec::new();
    for (inputs, blocks) in [(1, 16), (8, 16), (16, 8), (32, 4), (64, 2), (128, 1)] {
        let boards = (inputs + 7) / 8;
        let (mut c, a) = super::tests::fixture(boards, 1, 0, inputs == 1);
        // Non-contiguous frequency ownership and reversed antenna wiring.
        let selected = (0..blocks)
            .map(|n| ((n * 7) % 16) as u16)
            .collect::<Vec<_>>();
        c.selected_blocks = selected.clone();
        c.assignments[0].blocks = selected;
        let wiring = c
            .inputs
            .iter()
            .rev()
            .map(|i| (i.board_id, i.board_input))
            .collect::<Vec<_>>();
        for (i, (board, lane)) in c.inputs.iter_mut().zip(wiring) {
            i.board_id = board;
            i.board_input = lane;
        }
        c.science["compute"] = json!({"backend":"cuda_integer","memory_mode":memory.name(),"device_index":device,"evidence":"offline_cuda_benchmark","science_qualification":"not_assessed"});
        c.validate().unwrap();
        let approved = approvals::PacketApprovals::new(&c, &a).unwrap();
        let rings = mapped::allocate(&c, 8192).unwrap();
        for r in rings.iter() { r.ring.prepare_host_pages().unwrap(); }
        let mut data = mapped::DataPlane::new(&c, rings.clone(), gpu_batch, memory).unwrap();
        crate::net::verify_host_pages(rings.iter().map(|r|r.ring.as_ref())).unwrap();
        let stream_config=Config {prepare_cpu,gpu_batch,rx_cpus:rx_cpus.clone(),writer_cpu,gpu_cpu:cpu,..Config::default()};
        data.configure_streaming(&stream_config);
        let view = Arc::new(Mutex::new(View::default()));
        view.lock().state = "RECEIVING".into();
        view.lock().compute = c.science["compute"].clone();
        let mut probe = Probe::new(&c);
        let mut live = None;
        let templates = rings
            .iter()
            .map(|r| {
                super::tests::packet(&c, &a[r.route.board_id as usize], r.route.block_index, 3416)
            })
            .collect::<Vec<_>>();
        let root = std::env::temp_dir().join(format!(
            "node-ring-throughput-{}-{}-{inputs}",
            std::process::id(),
            memory.name()
        ));
        let trace_dir = super::tests::root("packet-profile");
        let (sink, observer)=diagnostics::start(&trace_dir,&c.observation_id,rings.clone(),view.clone()).unwrap();
        data.diagnostics=Some(sink);
        let mut rc = c.clone();
        rc.end_sample0 = (3416 + 50 * BASE).to_string();
        rc.dump_ms = 100;
        rc.science["archive_commit_ms"]=json!(1000);
        rc.science["approval_constraints"] = json!(a);
        let (tx, rx) = bounded::<Arc<Row>>(16);
        view.lock().archive_probe = Some(tx);
        let archive_root = root.clone();
        let archive = thread::spawn(move || {
            affinity::pin_prevalidated(writer_cpu).unwrap();
            let mut writer = xengine_output::observation::Writer::create(&archive_root, rc).unwrap();
            for row in rx {
                writer.append_reindexed(&row).unwrap();
            }
            writer.seal("completed").unwrap()
        });
        // Five seconds, rounded up to one producer burst; includes full drain.
        let spectra = 390656usize;
        let finished=Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let abort=Arc::new(AtomicBool::new(false));
        struct AbortOnDrop(Arc<AtomicBool>);
        impl Drop for AbortOnDrop {fn drop(&mut self) {self.0.store(true,Ordering::Release);}}
        let start = Instant::now();
        thread::scope(|scope| {
            let _guard=AbortOnDrop(abort.clone());
            let mut producers = Vec::new();
            for (i, mut p) in templates.into_iter().enumerate() {
                let rings = rings.clone();
                let finished=finished.clone();let abort=abort.clone();
                let rx_cpu = rx_cpus[i % rx_cpus.len()];
                producers.push(scope.spawn(move || {
                    affinity::pin_prevalidated(rx_cpu).unwrap();
                    let r = &rings[i];
                    let mut reorder = crate::net::Reorder::default();
                    for burst in (0..spectra).step_by(512) {
                        for t in burst..burst + 512 {
                            while r.ring.len()>=8191 {
                                if abort.load(Ordering::Acquire) {return;}
                                thread::yield_now();
                            }
                            let local = 3416 + (r.route.board_id as u64 + t as u64) * 4096;
                            p.bytes[32..40].copy_from_slice(&local.to_le_bytes());
                            let seq = t as u64 * 16 + u64::from(r.route.block_index);
                            p.bytes[40..48].copy_from_slice(&seq.to_le_bytes());
                            p.bytes[52..56].copy_from_slice(&(seq as u32).to_le_bytes());
                            let (h, payload) = Header::decode_datagram(&p.bytes).unwrap();
                            assert_eq!(p.source_ip, r.route.source_ip);
                            assert_eq!(p.source_port, r.route.source_port);
                            assert_eq!(p.destination_ip, r.route.destination_ip);
                            assert_eq!(p.destination_port, r.route.destination_port);
                            reorder.push(h, payload, &r.ring, 4096).unwrap();
                        }
                    }
                    reorder.finish(&r.ring, 4096).unwrap();
                    finished.fetch_add(1,Ordering::Release);
                }));
            }
            let deadline=Instant::now()+Duration::from_secs(30);
            while finished.load(Ordering::Acquire)<rings.len() {
                assert!(Instant::now()<deadline,"offline streaming producers/consumer stopped progressing");
                if !data.poll(&c,&approved,&mut probe,true,&mut live,&view,false).unwrap() {
                    thread::sleep(Duration::from_micros(50));
                }
            }
            for producer in producers {
                producer.join().unwrap();
            }
        });
        while data
            .poll(
                &c, &approved, &mut probe, true, &mut live, &view, true,
            )
            .unwrap()
        {}
        view.lock().archive_probe.take();
        let path = archive.join().unwrap();
        let elapsed = start.elapsed().as_secs_f64();
        let recorded = xengine_output::observation::review(&path).unwrap();
        let v = view.lock();
        assert_eq!(v.packets, spectra as u64 * rings.len() as u64);
        assert_eq!(v.rows, 50);
        assert_eq!(recorded["acquisition_result"], "PASS");
        assert_eq!(v.compute["raw_iq_oracle"]["status"], "PASS");
        let row = v.product.as_ref().unwrap();
        assert!(row.flags.iter().all(|f| *f == 0));
        let expected_count = spectra_between(3416, row.start, row.end, 4096);
        for channel in 0..blocks * 256 {
            for (pi, [a, b]) in c.pairs().into_iter().enumerate() {
                let left = &c.inputs[a as usize];
                let right = &c.inputs[b as usize];
                let av = i64::from(left.board_id) * 8 + i64::from(left.board_input) + 1;
                let bv = i64::from(right.board_id) * 8 + i64::from(right.board_input) + 1;
                let cell = channel * inputs * (inputs + 1) / 2 + pi;
                assert_eq!(row.count[cell], expected_count);
                assert_eq!(row.sum[cell * 2], 2 * av * bv * expected_count as i64);
                assert_eq!(row.sum[cell * 2 + 1], 0);
            }
        }
        let report = json!({"scope":"offline_SPEC_decode_reorder_ring_CPU_headers_CUDA_integration_HDF5","inputs":inputs,"boards":boards,"channels":blocks*256,"memory_mode":memory.name(),"processed_spectra":spectra,"data_seconds":spectra as f64/78125.,"record_dump_ms":100,"archive_commit_ms":1000,"timing":data.timing(),"seconds":elapsed,"realtime_multiple":spectra as f64/elapsed/78125.,"exact_products":"PASS","recording":recorded,"network_qualified":false});
        eprintln!("{report}");
        reports.push(report);
        drop(v);
        drop(data);
        observer.join().unwrap();
        fs::remove_dir_all(trace_dir).unwrap();
        // These are synthetic benchmark files, not user observation data.
        fs::remove_dir_all(root).unwrap();
    }
    if let Ok(path) = std::env::var("XENGINE_PIPELINE_REPORT") {
        durable(Path::new(&path),&json!({"schema":"xengine.node-pipeline-gate.v2","memory_mode":memory.name(),"compute_cpu":cpu,"rx_cpus":rx_cpus,"writer_cpu":writer_cpu,"prepare_cpu":prepare_cpu,"gpu_batch":gpu_batch,"record_dump_ms":100,"archive_commit_ms":1000,"gpu_uuid":xengine_gpu::device_identity(device).unwrap().uuid.iter().map(|b|format!("{b:02x}")).collect::<String>(),"profiles":reports})).unwrap();
    }
    for r in reports
        .iter()
        .filter(|r| r["inputs"].as_u64().unwrap() <= 64)
    {
        assert!(
            r["realtime_multiple"].as_f64().unwrap() >= 1.5,
            "complete node packet path below 1.5x realtime: {r}"
        );
    }
}

#[test]
#[ignore = "short native integer-spectrum segmented/carry oracle; synthetic IQ, no NIC"]
fn integer_windows_gpu_exact_oracle() {
    let cpu=std::env::var("XENGINE_GPU_CHECK_CPU").ok().map(|x|x.parse().unwrap()).unwrap_or(18);
    affinity::pin_current(cpu).unwrap();
    let (mut c,_)=super::tests::fixture(2,1,0,false);
    c.selected_blocks=vec![0];c.assignments[0].blocks=vec![0];
    let rings=mapped::allocate(&c,8192).unwrap();
    assert_eq!(rings.len(),2);
    for r in rings.iter() {for t in 0..129 {
        let mut bytes=vec![0u8;8192];
        for ch in 0..256 {for lane in 0..8 {for part in 0..2 {let k=(ch*16+lane*2+part)*2;bytes[k..k+2].copy_from_slice(&value(t,0,r.route.board_id as usize,lane,ch,part).to_le_bytes());}}}
        r.ring.push(Header::new_with_sample_rate(r.route.board_id,0,t as u64,320_000_000).unwrap(),&bytes).unwrap();
    }}
    let mapped=rings.iter().map(|r|r.ring.map_gpu().unwrap()).collect::<Vec<_>>();
    let inputs=(0..16).rev().map(|i|RingInput{board:i/8,lane:i%8}).collect::<Vec<_>>();
    for memory in [RingMemory::Mapped,RingMemory::Staged] {for n in [1usize,3,33,129] {
        let mut gpu=GpuCorrelator::new(129,256,16).unwrap();
        for (begin,end) in [(0,17),(17,89),(89,129)] {
            let views=rings.iter().zip(&mapped).map(|(r,m)|{let mut v=r.ring.gpu_view_at(m,begin as u64);if memory==RingMemory::Staged{v.base=m.host_address();}v}).collect::<Vec<_>>();
            let slots=(begin..end).flat_map(|t|[t as u32 | if t==16 || t==90 {0x8100_0000} else {0},if t==7 {u32::MAX}else{t as u32}]).collect::<Vec<_>>();
            let mut descriptors=Vec::new();let mut cursor=begin;
            while cursor<end {let next=end.min((cursor/n+1)*n);descriptors.push([(cursor-begin) as u32,(next-cursor) as u32]);cursor=next;}
            unsafe{gpu.accumulate_windows(&views,&[1,1],2,&inputs,end-begin,memory,begin%n==0,Some(&slots),&descriptors).unwrap();}
            for (index,[offset,length]) in descriptors.into_iter().enumerate() {
                let last=begin+offset as usize+length as usize;if last%n!=0 {continue;}
                let first=last-n;let (sum,count)=gpu.window_products(index).unwrap();
                for (p,[a,b]) in c.pairs().into_iter().enumerate() {let a=inputs[a as usize];let b=inputs[b as usize];
                    for ch in 0..256 {let mut expected=[0i64;2];let mut valid=0;
                        for t in first..last {if t==7 && (a.board==1 || b.board==1){continue;}
                            if (t==16 || t==90) && [a,b].iter().any(|x|x.board==0 && matches!(x.lane,0|7)){continue;}
                            let ar=i64::from(value(t,0,a.board as usize,a.lane as usize,ch,0));let ai=i64::from(value(t,0,a.board as usize,a.lane as usize,ch,1));
                            let br=i64::from(value(t,0,b.board as usize,b.lane as usize,ch,0));let bi=i64::from(value(t,0,b.board as usize,b.lane as usize,ch,1));
                            expected[0]+=ar*br+ai*bi;expected[1]+=ai*br-ar*bi;valid+=1;
                        }
                        let k=ch*136+p;assert_eq!(count[k],valid,"N={n} end={last}");assert_eq!(&sum[k*2..k*2+2],&expected,"N={n} end={last}");
                    }
                }
            }
        }
    }}
}
#[test]
#[ignore = "local CUDA native SPEC8 ring, synthetic input, no NIC"]
fn native_ring_gpu_exact_oracle() {
    // Eight logical spectra per route, different physical capacities. Start
    // inside a packet and wrap all three rings during the same GPU batch.
    let rings = [0u16, 1, 2].map(|fmt| {
        let n = 1usize << fmt;
        let r = Ring::native(8 / n, fmt).unwrap();
        for first in (0..12).step_by(n) {
            if first == 8 {
                r.release_through(5).unwrap();
            }
            let headers = (0..n)
                .map(|i| {
                    let mut h =
                        Header::new_with_sample_rate(fmt, 0, (first + i) as u64, 320_000_000)
                            .unwrap();
                    h.version = 8; h.spec_status_flags |= 1<<27;
                    h.payload_format = fmt;
                    h.product_id += fmt;
                    h.scale_mode = if fmt == 0 { 0 } else { 257 };
                    h.time_count = n as u16;
                    h.time_index = i as u16;
                    h
                })
                .collect::<Vec<_>>();
            let bytes = (0..8192)
                .map(|i| ((first + i / (8192 / n)) * 39 + i * 17 + i / 13) as u8)
                .collect::<Vec<_>>();
            assert!(r.try_group(&headers, &bytes).unwrap());
        }
        r
    });
    let maps = rings
        .iter()
        .map(|r| r.map_gpu().unwrap())
        .collect::<Vec<_>>();
    for size in [16, 64] {
        let inputs = (0..size)
            .map(|i| RingInput {
                board: (i % 3) as u32,
                lane: (i % 8) as u32,
            })
            .collect::<Vec<_>>();
        let mut gpu = GpuCorrelator::new(7, 256, size).unwrap();
        let mut iq = Vec::new();
        for t in 0..7 {
            let frames = rings.each_ref().map(|r| {
                let mut f = [0; 4096];
                r.copy(t, &mut f);
                f
            });
            for ch in 0..256 {
                for input in &inputs {
                    let off = ch * 16 + input.lane as usize * 2;
                    iq.extend_from_slice(&frames[input.board as usize][off..off + 2]);
                }
            }
        }
        let mut valid = vec![1; 7 * size];
        let expected = xengine_core::node::correlate_exact(&iq, &valid, 7, 256, size).unwrap();
        for (i, input) in inputs.iter().enumerate() {
            if input.board == 2 {
                valid[2 * size + i] = 0;
            }
        }
        let slots = (0..7)
            .flat_map(|t| {
                (0..3).map(move |b| {
                    if t == 2 && b == 2 {
                        u32::MAX
                    } else {
                        (t + 5) % 8
                    }
                })
            })
            .collect::<Vec<_>>();
        for memory in [RingMemory::Mapped, RingMemory::Staged] {
            let views = rings
                .iter()
                .zip(&maps)
                .map(|(r, m)| {
                    let mut v = r.gpu_view(m);
                    if memory == RingMemory::Staged {
                        v.base = m.host_address();
                    }
                    v
                })
                .collect::<Vec<_>>();
            let (s, c) = unsafe {
                gpu.correlate_node_rings(&views, &[1; 3], 3, &inputs, 7, memory)
                    .unwrap()
            };
            assert_eq!(c, expected.1);
            assert!(s == expected.0, "native sums size={size} memory={memory:?}");
            unsafe {
                gpu.accumulate_windows(
                    &views,
                    &[1; 3],
                    3,
                    &inputs,
                    7,
                    memory,
                    true,
                    Some(&slots),
                    &[[0, 2], [2, 5]],
                )
                .unwrap();
            }
            for (idx, (begin, end)) in [(0, 2), (2, 7)].into_iter().enumerate() {
                let stride = size * 512;
                let (es, ec) = xengine_core::node::correlate_exact(
                    &iq[begin * stride..end * stride],
                    &valid[begin * size..end * size],
                    end - begin,
                    256,
                    size,
                )
                .unwrap();
                let (s, c) = gpu.window_products(idx).unwrap();
                assert!(
                    c == ec && s == es,
                    "sparse window {idx}, inputs={size}, memory={memory:?}"
                );
            }
        }
    }
}
