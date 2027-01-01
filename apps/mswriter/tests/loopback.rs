use serde_json::{json, Value};
use std::{
    fs,
    io::{Read, Write},
    net::{Ipv4Addr, SocketAddr, SocketAddrV4, TcpListener, TcpStream, UdpSocket},
    path::PathBuf,
    process::{Child, Command, Stdio},
    sync::Arc,
    thread,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use xengine_output::{
    observation::{review, review_committed, Row},
    visibility::{
        udp::{self, Publisher},
        EndReason, Manifest, SCHEMA,
    },
};

const ORIGIN: u64 = 7512;
const STEP: u64 = 4096;

struct WriterProcess {
    child: Child,
    control: SocketAddr,
    data: SocketAddrV4,
    root: PathBuf,
    next: u64,
}

impl WriterProcess {
    fn launch() -> Self {
        let interpreter =
            std::env::var("MSWRITER_TEST_PYTHON").unwrap_or_else(|_| "python3".into());
        Self::launch_using(|_| PathBuf::from(interpreter), 30_000)
    }

    fn launch_using(
        interpreter: impl FnOnce(&std::path::Path) -> PathBuf,
        io_timeout_ms: u64,
    ) -> Self {
        let serial = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let root =
            std::env::temp_dir().join(format!("mswriter-loopback-{}-{serial}", std::process::id()));
        let http = TcpListener::bind("127.0.0.1:0").unwrap();
        let control = http.local_addr().unwrap();
        drop(http);
        let reserved = UdpSocket::bind("127.0.0.1:0").unwrap();
        let data = SocketAddrV4::new(Ipv4Addr::LOCALHOST, reserved.local_addr().unwrap().port());
        drop(reserved);
        fs::create_dir_all(&root).unwrap();
        let interpreter = interpreter(&root);
        let child = Command::new(env!("CARGO_BIN_EXE_mswriter"))
            .env("BGCAL_ROOT",&root)
            .args([
                "--control-listen",
                &control.to_string(),
                "--data-bind",
                &data.to_string(),
                "--root",
                root.to_str().unwrap(),
                "--idle-timeout-ms",
                "1500",
            ])
            .args(["--io-timeout-ms", &io_timeout_ms.to_string()])
            .arg("--python")
            .arg(interpreter)
            .stdout(Stdio::null())
            .spawn()
            .unwrap();
        let writer = Self {
            child,
            control,
            data,
            root,
            next: 0,
        };
        writer.wait_for(&["IDLE"]);
        writer
    }

    fn restart(&mut self) {
        self.child.kill().unwrap();
        self.child.wait().unwrap();
        self.child = Command::new(env!("CARGO_BIN_EXE_mswriter"))
            .args([
                "--control-listen",
                &self.control.to_string(),
                "--data-bind",
                &self.data.to_string(),
                "--root",
                self.root.to_str().unwrap(),
            ])
            .arg("--python")
            .arg(std::env::var("MSWRITER_TEST_PYTHON").unwrap_or_else(|_|"python3".into()))
            .spawn()
            .unwrap();
    }

    fn request(&self, method: &str, path: &str, body: Value) -> std::io::Result<Value> {
        let mut io = TcpStream::connect_timeout(&self.control, Duration::from_secs(1))?;
        io.set_read_timeout(Some(Duration::from_secs(10)))?;
        let payload = if method == "GET" {
            String::new()
        } else {
            body.to_string()
        };
        write!(io, "{method} /api/mswriter/v1/{path} HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{payload}", payload.len())?;
        let mut reply = String::new();
        io.read_to_string(&mut reply)?;
        Ok(serde_json::from_str(
            reply.split_once("\r\n\r\n").unwrap().1,
        )?)
    }

    fn wait_for(&self, states: &[&str]) -> Value {
        let end = Instant::now() + Duration::from_secs(8);
        loop {
            let status = self.request("GET", "status", Value::Null);
            if let Ok(status) = &status {
                if states.contains(&status["state"].as_str().unwrap_or("")) {
                    return status.clone();
                }
                assert!(
                    status["state"] != "FAILED",
                    "unexpected writer failure: {status}"
                );
            }
            assert!(Instant::now() < end, "waiting for {states:?}: {status:?}");
            thread::sleep(Duration::from_millis(15));
        }
    }

    fn write(&mut self, path: &str, mut body: Value) -> Value {
        self.next += 1;
        body["operation_id"] = json!(format!("f0000000-0000-4000-8000-{:012}", self.next));
        let receipt = self.request("POST", path, body.clone()).unwrap();
        let status = self
            .request(
                "GET",
                &format!("operations/{}", body["operation_id"].as_str().unwrap()),
                Value::Null,
            )
            .unwrap();
        assert_eq!(receipt, status);
        assert_eq!(receipt, self.request("POST", path, body).unwrap());
        receipt
    }

    fn arm(&mut self, manifest: &Manifest, format: &str) -> Value {
        let mut body = identity(manifest);
        body["manifest"] = serde_json::to_value(manifest).unwrap();
        body["format"] = json!(format);
        let prep = self.write("prepare", body);
        assert_eq!(prep["state"], "DONE", "{prep}");
        assert_eq!(prep["result"]["state"], "PREPARED");
        let start = self.write("record/start", identity(manifest));
        assert_eq!(start["state"], "DONE", "{start}");
        start
    }
}

impl Drop for WriterProcess {
    fn drop(&mut self) {
        self.child.kill().ok();
        self.child.wait().ok();
        if !thread::panicking() {
            fs::remove_dir_all(&self.root).ok();
        } else {
            eprintln!("preserved fixture for inspection: {}", self.root.display());
        }
    }
}

fn identity(m: &Manifest) -> Value {
    json!({"stream_id":m.stream_id,"receiver_session_id":m.receiver_session_id,"observation_id":m.observation_id,
        "owner_id":m.owner_id,"owner_generation":m.contract.owner_generation,"recording_id":m.contract.observation_id,
        "manifest_sha256":m.sha256().unwrap()})
}

fn manifest(writer: &WriterProcess, serial: u32) -> (UdpSocket, Manifest) {
    let publish = udp::bind("127.0.0.1:0".parse().unwrap()).unwrap();
    publish.connect(writer.data).unwrap();
    let m = Manifest {
        stream_id: format!("10000000-0000-4000-8000-{serial:012}"), owner_id: "observation-1".into(),
        observation_id: "observation-1".into(), receiver_session_id: "session-1".into(),
        schema: SCHEMA.into(), fragment_bytes: 1200,
        source: publish.local_addr().unwrap().to_string().parse().unwrap(), destination: writer.data,
        contract: serde_json::from_value(json!({
            "contract_version":4,"observation_id":format!("20000000-0000-4000-8000-{serial:012}"),
            "node_id":"spark-fixture","instance_id":"instance-1","owner_generation":"5",
            "sample_rate_hz":320000000,"center_hz":200000000,"fft_length":4096,"integration_spectra":"4",
            "start_sample0":ORIGIN.to_string(),"end_sample0":(ORIGIN+7*STEP).to_string(),"time_kind":"simulated","data_origin":"simulator",
            "boards":[{"board_id":1,"protocol_version":6,"core_version":"0x0001003a","local_anchor_sample0":"0","common_anchor_sample0":"0",
                "time_qualified":false,"synchronization_id":"fixture","provenance":{}}],
            "inputs":[{"id":0,"board_id":1,"board_input":0,"antenna":"B","polarization":"Y"},
                {"id":1,"board_id":1,"board_input":1,"antenna":"A","polarization":"X"},
                {"id":2,"board_id":1,"board_input":2,"antenna":"B","polarization":"X"},
                {"id":3,"board_id":1,"board_input":3,"antenna":"A","polarization":"Y"}],
            "selected_blocks":[0,15],"assignments":[{"node_id":"spark-fixture","blocks":[0,15]}],
            "science":{"receiver_observation_id":"observation-1","receiver_session_id":"session-1","spectrum_origin_sample0":ORIGIN.to_string(),
                "visibility_phase_center":phase(1),"approval_constraints":[],"grid_binding":{},
                "metadata":{"fixture":true},
                "environment":{"array":{"origin":{"longitude_deg":0,"latitude_deg":0,"height_m":0},
                    "antennas":[{"id":"A","enu_m":[0,0,0]},{"id":"B","enu_m":[100,0,0]}]}},
                "model":{"board_times":[{"board_id":1,"time":{"kind":"simulated","anchor_sample0":ORIGIN.to_string(),
                    "anchor_tai_ns":"1700000037000000000"}}]}}
        })).unwrap(),
    };
    m.validate().unwrap();
    (publish, m)
}

fn phase(revision: u64) -> Value {
    json!({"direction":{"frame":"icrs","ra_deg": if revision == 1 {90.0}else{100.0},"dec_deg":0.0},
        "revision_id":revision.to_string(),"compensation":"tracking"})
}

fn product(manifest: &Manifest, first: u64, n: u64, revision: u64, missing: bool) -> Arc<Row> {
    let begin = ORIGIN + first * STEP;
    let mut row = Row {
        start: begin,
        end: begin + n * STEP,
        dump_index: 31 + revision,
        sum: Vec::new(),
        count: Vec::new(),
        flags: Vec::new(),
        provenance: Value::Null,
    };
    let mut runs = Vec::new();
    for block in [15, 0] {
        let mut pair_count = [0; 10];
        let mut pair_flags = [0; 10];
        for index in 0..n {
            let valid = [!(missing && block == 15 && index == 0), true, true, true];
            let per_input = valid.map(|v| if v { 0 } else { 1 });
            runs.push(json!({"first_sample0":(begin+index*STEP).to_string(),"spectra":1,"block":block,
                "valid_inputs":valid.map(u8::from),"flags":per_input,
                "contexts":[{"correction_id":11,"model_tag":revision,"effective_sample0":begin,"configuration_crc32":99}]}));
            for (pi, [a, b]) in manifest.contract.pairs().into_iter().enumerate() {
                pair_count[pi] += u64::from(valid[a as usize] && valid[b as usize]);
                pair_flags[pi] |= per_input[a as usize] | per_input[b as usize];
            }
        }
        let iq = [(0, 2), (3, 0), (4, 0), (1, 0)];
        for _ in 0..256 {
            for (pi, [a, b]) in manifest.contract.pairs().into_iter().enumerate() {
                let (ar, ai) = iq[a as usize];
                let (br, bi) = iq[b as usize];
                row.count.push(pair_count[pi]);
                row.flags.push(pair_flags[pi]);
                let pairs = pair_count[pi] as i64;
                row.sum
                    .extend([pairs * (ar * br + ai * bi), pairs * (ai * br - ar * bi)]);
            }
        }
    }
    row.provenance = json!({"schema":"xengine.valid-runs.v1","spectrum_origin_sample0":ORIGIN.to_string(),
        "stride":STEP,"expected_spectra":n,"integration_spectra":n.to_string(),"integration_revision":revision.to_string(),
        "close_reason":"complete","valid_runs":runs,"visibility_phase_center":phase(revision)});
    Arc::new(row)
}

fn ms_python() -> Option<String> {
    let python = std::env::var("MSWRITER_TEST_PYTHON")
        .ok()
        .unwrap_or_else(|| "python3".into());
    if Command::new(&python)
        .args(["-B", "-c", "import casacore, erfa, astropy"])
        .status()
        .is_ok_and(|r| r.success())
    {
        Some(python)
    } else {
        assert!(
            std::env::var_os("MSWRITER_TEST_PYTHON").is_none(),
            "explicit MS test interpreter cannot import dependencies"
        );
        eprintln!("MS integration tests require apps/mswriter/python/requirements.txt");
        None
    }
}

#[test]
fn standalone_writer_seals_exact_hdf5_and_measurement_set() {
    let ms = ms_python();
    let mut writer = WriterProcess::launch();
    let modes: &[_] = if ms.is_some() {
        &["both", "ms", "hdf5"]
    } else {
        &["hdf5"]
    };
    for (index, mode) in modes.iter().enumerate() {
        let (socket, mut manifest) = manifest(&writer, 1 + index as u32);
        if *mode == "ms" {
            manifest.contract.time_kind = "relative".into();
            manifest.contract.science["sky_time"] = json!({"source":"system_pps","mapping_id":"1",
                "boards":{"1":{"anchor_raw_sample0":(ORIGIN+8_000).to_string(),
                    "anchor_utc_ns":"1700000000000000000","utc_label_source":"synchronized_system_clock"}}});
            manifest.contract.science["raw_sample0_offsets"] = json!({"1":"8000"});
        }
        manifest.contract.science["metadata"]["file_name"] = json!("测试 01-A.2");
        let tid="ace00000-0000-4000-8000-000000000001";
        let t=json!({"reference":{"template_id":tid},"manifest_sha256":"fixture","components":[]});
        let mut v=json!({"template_id":tid,"manifest_sha256":"fixture"});
        let digest=xengine_output::visibility::digest;
        v["validation_sha256"]=json!(digest(&v).unwrap());
        manifest.contract.science["metadata"]["calibration"]=json!({"reference":{
            "template_id":tid,"manifest_sha256":"fixture","template_sha256":digest(&t).unwrap(),
            "validation_sha256":v["validation_sha256"],"review":{"template_id":tid,"revision":"r1","decisions":[{"bin":3850,"pair":[0,1],"action":"keep"}]},"fixed_spurs":[{"pair":[0,1],"bin":3847},{"input":2,"bin":3848},{"all":true,"bin":3849}]}});
        // Single-format runs have no bound calibration. Both must consume
        // the standalone observation mask with identical scientific flags.
        if *mode != "both" {
            let cal=&mut manifest.contract.science["metadata"]["calibration"];
            *cal=json!({"reference":null,"fixed_spurs":cal["reference"]["fixed_spurs"]});
        }
        for (dir,value) in [("templates",json!({"template":t,"sha256":digest(&t).unwrap()})),("validation",v)]{
            fs::create_dir_all(writer.root.join(dir)).unwrap();
            fs::write(writer.root.join(dir).join(format!("{tid}.json")),value.to_string()).unwrap();
        }
        writer.arm(&manifest, mode);
        let publisher = Publisher::start(socket, &manifest, vec![]).unwrap();
        publisher.row(product(&manifest, 0, 4, 1, false));
        publisher.event(json!({"type":"integration_scheduled","integration_spectra":"3","integration_revision":"2"}));
        publisher.row(product(&manifest, 4, 3, 2, true));
        publisher.finish(EndReason::Completed);
        let status = writer.wait_for(&["SEALED"]);
        assert_eq!(status["rows_written"], "2");
        assert_eq!(status["recording_integrity"], "PASS");
        assert_eq!(status["acquisition_result"], "FAIL");
        let files = status["files"].as_array().unwrap();
        assert_eq!(files.len(), if *mode == "both" { 2 } else { 1 });
        for item in files {
            let path = PathBuf::from(item["path"].as_str().unwrap());
            assert_eq!(status["file_name"],"测试 01-A.2");
            let dir=path.parent().unwrap();
            assert!(dir.join("manifest.json").exists());
            assert_eq!(dir.join("background/template.json").exists(),*mode=="both");
            if *mode=="both" {
                let archived:Value=serde_json::from_slice(&fs::read(dir.join("background/review.json")).unwrap()).unwrap();
                assert_eq!(archived,manifest.contract.science["metadata"]["calibration"]["reference"]["review"]);
            }
            assert_eq!(status["node_id"],manifest.contract.node_id);
            let ext = if item["format"]=="hdf5" {"h5"} else {"ms"};
            assert_eq!(path.file_name().unwrap().to_str().unwrap(),format!("测试 01-A.2.{ext}"));
            assert_eq!(path.parent().unwrap().file_name().unwrap(),manifest.contract.observation_id.as_str());
            if item["format"] == "hdf5" {
                let reviewed = review(&path).unwrap();
                assert_eq!(reviewed["rows"], 2);
                assert_eq!(reviewed["complete"], true);
                let file = hdf5::File::open(&path).unwrap();
                let mask=file.dataset("axes/science_flags").unwrap().read_raw::<u8>().unwrap();
                assert_eq!(mask.iter().map(|&x|x as u32).sum::<u32>(),15);
                let uvw = file.dataset("visibility/uvw_m").unwrap();
                assert_eq!(uvw.shape(), [2, 2, 3, 3]);
                let coords = uvw.read_raw::<f64>().unwrap();
                assert_eq!(&coords[0..3], &[0.;3]);
                assert!((coords[3..6].iter().map(|x|x*x).sum::<f64>().sqrt()-100.).abs()<1e-10);
                assert_ne!(&coords[21..24], &coords[30..33]);
                if *mode == "both" {
                    let output = Command::new(ms.as_ref().unwrap())
                        .args(["-B","-c", "from casacore.tables import table; import sys; t=table(sys.argv[1],ack=False); sys.stdout.buffer.write(t.getcol('UVW').astype('<f8').tobytes())"])
                        .arg(path.with_extension("ms")).output().unwrap();
                    assert!(output.status.success());
                    assert_eq!(output.stdout, coords.iter().flat_map(|v| v.to_le_bytes()).collect::<Vec<_>>());
                }
                let offsets=file.dataset("events/index").unwrap().read_raw::<u64>().unwrap();
                let events=file.dataset("events/bytes").unwrap().read_raw::<u8>().unwrap();
                let change=offsets.chunks_exact(2).map(|ix|{
                    let at=ix[0] as usize;
                    serde_json::from_slice::<Value>(&events[at..at+ix[1] as usize]).unwrap()
                }).find(|event|event["type"]=="integration_scheduled").unwrap();
                assert_eq!(change["before_row"],"1");
                let expected = [
                    product(&manifest, 0, 4, 1, false),
                    product(&manifest, 4, 3, 2, true),
                ];
                let sum: Vec<_> = expected
                    .iter()
                    .flat_map(|row| row.sum.iter().copied())
                    .collect();
                let count: Vec<_> = expected
                    .iter()
                    .flat_map(|row| row.count.iter().copied())
                    .collect();
                let flags: Vec<_> = expected
                    .iter()
                    .flat_map(|row| row.flags.iter().copied())
                    .collect();
                assert_eq!(
                    file.dataset("visibility/sum")
                        .unwrap()
                        .read_raw::<i64>()
                        .unwrap(),
                    sum
                );
                assert_eq!(
                    file.dataset("visibility/valid_count")
                        .unwrap()
                        .read_raw::<u64>()
                        .unwrap(),
                    count
                );
                assert_eq!(
                    file.dataset("visibility/flags")
                        .unwrap()
                        .read_raw::<u32>()
                        .unwrap(),
                    flags
                );
                drop(uvw);
                drop(file);
                // Corrupt a disposable fixture after checking its intact seal.
                let writable = hdf5::File::open_rw(&path).unwrap();
                writable.dataset("visibility/uvw_m").unwrap().write_raw(&vec![0.;coords.len()]).unwrap();
                drop(writable);
                assert!(review(&path).unwrap_err().to_string().contains("UVW checksum"));
            } else {
                let output = Command::new(ms.as_ref().unwrap())
                    .args(["-B", "-c", include_str!("verify_ms.py")])
                    .arg(path)
                    .arg(if *mode == "ms" {
                        "system_pps"
                    } else {
                        "simulated"
                    })
                    .output()
                    .unwrap();
                assert!(
                    output.status.success(),
                    "{}",
                    String::from_utf8_lossy(&output.stderr)
                );
            }
        }
    }
}

#[test]
fn missing_terminal_preserves_partial_and_explicit_stop_seals_a_prefix() {
    let mut writer = WriterProcess::launch();
    let (socket, manifest1) = manifest(&writer, 10);
    writer.arm(&manifest1, "hdf5");
    let publisher = Publisher::start(socket, &manifest1, vec![]).unwrap();
    publisher.row(product(&manifest1, 0, 4, 1, false));
    let wrote = Instant::now() + Duration::from_secs(4);
    while writer.request("GET", "status", Value::Null).unwrap()["rows_written"] != "1" {
        assert!(Instant::now() < wrote);
        thread::sleep(Duration::from_millis(10));
    }
    drop(publisher);
    let failed = writer.wait_for(&["FAILED"]);
    assert_eq!(failed["files"][0]["state"], "PARTIAL");
    let path = PathBuf::from(failed["files"][0]["path"].as_str().unwrap());
    assert_eq!(review_committed(&path).unwrap()["committed_rows"], 1);
    assert!(!path.with_extension("").exists());

    let (socket, manifest2) = manifest(&writer, 11);
    writer.arm(&manifest2, "hdf5");
    let mut stop = identity(&manifest2);
    stop["end_sample0"] = json!((ORIGIN + 4 * STEP).to_string());
    assert_eq!(
        writer.write("record/stop", stop)["result"]["state"],
        "DRAINING"
    );
    let publisher = Publisher::start(socket, &manifest2, vec![]).unwrap();
    publisher.row(product(&manifest2, 0, 4, 1, false));
    publisher.finish(EndReason::Stopped);
    let stopped = writer.wait_for(&["SEALED"]);
    assert_eq!(
        stopped["actual_end_sample0"],
        (ORIGIN + 4 * STEP).to_string()
    );
    assert_eq!(stopped["acquisition_result"], "ABORTED");
}

#[test]
fn ms_prepare_requires_utc_and_phase_center() {
    if ms_python().is_none() {
        return;
    }
    let mut writer = WriterProcess::launch();
    let (socket, mut m) = manifest(&writer, 20);
    for bad in ["time", "phase"] {
        let mut invalid = m.clone();
        if bad == "time" {
            invalid.contract.time_kind = "relative".into();
        } else {
            invalid.contract.science["visibility_phase_center"] = Value::Null;
        }
        let mut body = identity(&invalid);
        body["manifest"] = serde_json::to_value(&invalid).unwrap();
        body["format"] = json!("ms");
        let result = writer.write("prepare", body);
        assert_eq!(result["state"], "FAILED");
        assert!(
            result["result"]["error"]
                .as_str()
                .unwrap()
                .contains(if bad == "time" {
                    "UTC mapping"
                } else {
                    "ICRS or Az/El phase center"
                }),
            "{result}"
        );
    }
    m.contract.time_kind = "relative".into();
    writer.arm(&m, "hdf5");
    let publisher = Publisher::start(socket, &m, vec![]).unwrap();
    publisher.row(product(&m, 0, 4, 1, false));
    publisher.finish(EndReason::Stopped);
    let status = writer.wait_for(&["SEALED"]);
    let file = hdf5::File::open(status["files"][0]["path"].as_str().unwrap()).unwrap();
    assert!(!file.link_exists("visibility/uvw_m"));
    let events = file.dataset("events/bytes").unwrap().read_raw::<u8>().unwrap();
    assert!(String::from_utf8(events).unwrap().contains("uvw_unavailable"));
}

#[test]
fn writer_restart_is_idle_and_keeps_partial_and_operation_receipts() {
    let mut writer = WriterProcess::launch();
    let (_socket, manifest) = manifest(&writer, 27);
    let start = writer.arm(&manifest, "hdf5");
    let partial = writer
        .root
        .join("observations")
        .join(&manifest.contract.observation_id)
        .join("spark-fixture.h5.partial");
    assert!(partial.is_file());
    writer.restart();
    let status = writer.wait_for(&["IDLE"]);
    assert!(status.get("stream_id").is_none());
    assert!(!writer.root.join("recording.json").exists());
    assert!(partial.exists());
    let id = start["operation_id"].as_str().unwrap();
    let orig = writer
        .request("GET", &format!("operations/{id}"), Value::Null)
        .unwrap();
    assert_eq!(orig, start);
    let mut replay = identity(&manifest);
    replay["operation_id"] = json!(id);
    assert_eq!(
        writer.request("POST", "record/start", replay).unwrap(),
        start
    );
    assert_eq!(
        writer.request("GET", "status", Value::Null).unwrap()["state"],
        "IDLE"
    );
    let mut stop = identity(&manifest);
    stop["abort"] = json!(true);
    assert_eq!(
        writer.write("record/stop", stop)["state"],
        "FAILED"
    );
    assert_eq!(writer.wait_for(&["IDLE"])["state"], "IDLE");
    assert!(partial.exists());
}

#[test]
#[ignore = "short synthetic local UDP/storage measurement"]
fn fx_sized_loopback_capacity() {
    use xengine_config::node::Input;

    let ms = ms_python();
    let mut writer = WriterProcess::launch();
    let formats: &[_] = if ms.is_some() {
        &["both"]
    } else {
        &["hdf5"]
    };
    let n = 8000;
    let windows = 192;
    for (index, mode) in formats.iter().enumerate() {
        let (socket, mut m) = manifest(&writer, 50 + index as u32);
        m.fragment_bytes = 8192;
        let c = &mut m.contract;
        let mut board = c.boards[0].clone();
        board.board_id = 2;
        c.boards.push(board);
        c.inputs = (0..16)
            .map(|i| Input {
                id: i,
                board_id: 1 + (i / 8) as u16,
                board_input: (i % 8) as u8,
                antenna: format!("ANT-{:02}", i),
                polarization: "X".into(),
            })
            .collect();
        c.selected_blocks = (0..16).collect();
        c.assignments[0].blocks = c.selected_blocks.clone();
        c.end_sample0 = (ORIGIN + n * STEP * windows).to_string();
        c.integration_spectra = Some(n.to_string());
        let mut time = c.science["model"]["board_times"][0].clone();
        time["board_id"] = json!(2);
        c.science["model"]["board_times"]
            .as_array_mut()
            .unwrap()
            .push(time);
        c.science["environment"]["array"]["antennas"] = json!((0..16)
            .map(|i| { json!({"id":format!("ANT-{i:02}"),"enu_m":[i*100,0,0]}) })
            .collect::<Vec<_>>());
        m.validate().unwrap();
        writer.arm(&m, mode);
        let rows = (0..windows).map(|ix| {
            let start = ORIGIN + ix * n * STEP;
            let ctx = json!({"correction_id":11,"model_tag":1,"effective_sample0":start,"configuration_crc32":99});
            let valid_runs = (0..16).map(|block| json!({"first_sample0":start.to_string(),"spectra":n,
                "block":block,"valid_inputs":vec![1;16],"flags":vec![0;16],"contexts":[ctx,ctx]})).collect::<Vec<_>>();
            Arc::new(Row { start,end:start+n*STEP,dump_index:ix,sum:vec![0;m.cells()*2],
                count:vec![n;m.cells()],flags:vec![0;m.cells()],provenance:json!({
                    "schema":"xengine.valid-runs.v1","spectrum_origin_sample0":ORIGIN.to_string(),
                    "stride":STEP,"expected_spectra":n,"integration_spectra":n.to_string(),"integration_revision":"1",
                    "close_reason":"complete","valid_runs":valid_runs,"visibility_phase_center":phase(1)}) })
        });
        let started = Instant::now();
        let publisher = Publisher::start(socket, &m, vec![]).unwrap();
        for (i, row) in rows.enumerate() {
            publisher.row(row);
            thread::sleep((started + Duration::from_micros(102400 * (i as u64 + 1))).saturating_duration_since(Instant::now()));
        }
        publisher.finish(EndReason::Completed);
        let status = writer.wait_for(&["SEALED"]);
        let seconds = started.elapsed().as_secs_f64();
        let bytes = m.cells() as f64 * 28. * windows as f64;
        assert_eq!(status["rows_written"], windows.to_string());
        eprintln!(
            "{}",
            json!({"case":mode,"data_origin":"simulator","transport":"loopback_udp","fragment_bytes":m.fragment_bytes,
            "inputs":16,"bins":4096,"statistics":status["transport"],"windows":windows,"seconds":seconds,"science_bytes":bytes,
            "science_mib_per_second":bytes/seconds/(1024.*1024.),"producer_interval_ms":102.4,"includes_seal":true})
        );
        assert_eq!(status["transport"]["missing"], "0");
        assert!(seconds < 22.0, "writer fell behind: {seconds}s");
    }
}

#[test]
fn stalled_storage_preserves_ms_partial_without_blocking_the_publisher() {
    use std::os::unix::fs::PermissionsExt;

    let Some(interpreter) = ms_python() else {
        return;
    };
    let mut writer = WriterProcess::launch_using(
        |root| {
            let path = root.join("python-with-stalled-write");
            let interpreter = serde_json::to_string(&interpreter).unwrap();
            fs::write(&path, format!(r#"#!/usr/bin/env python3
import os
import sys
assert "writer.row(" in sys.argv[-1]
backend = sys.argv[-1].replace("writer.row(", "__import__('time').sleep(4); writer.row(")
interpreter = {interpreter}
os.execvp(interpreter, [interpreter, *sys.argv[1:-1], backend])
"#)).unwrap();
            fs::set_permissions(&path, fs::Permissions::from_mode(0o700)).unwrap();
            path
        },
        2000,
    );
    let (socket, manifest) = manifest(&writer, 30);
    writer.arm(&manifest, "ms");
    let publisher = Publisher::start(socket, &manifest, vec![]).unwrap();
    publisher.row(product(&manifest, 0, 4, 1, false));
    publisher.row(product(&manifest, 4, 3, 2, false));
    publisher.finish(EndReason::Completed);
    let failure = writer.wait_for(&["FAILED"]);
    assert_eq!(publisher.status()["state"], "SENT");
    assert_eq!(failure["rows_received"], "2");
    assert_eq!(failure["rows_written"], "0");
    assert!(
        failure["error"].as_str().unwrap().contains("I/O deadline"),
        "{failure}"
    );
    assert_eq!(failure["files"][0]["state"], "PARTIAL");
    let partial = PathBuf::from(failure["files"][0]["path"].as_str().unwrap());
    assert!(partial.is_dir() && !partial.with_extension("").exists());
}

#[test]
fn configured_ms_metadata_and_horizon_direction_survive_udp_archive() {
    let python = ms_python().expect("MS configuration acceptance requires casacore");
    let mut writer = WriterProcess::launch();
    let (socket, mut manifest) = manifest(&writer, 901);
    let direction = json!({"frame":"altaz","az_deg":180,"el_deg":45});
    manifest.contract.science["visibility_phase_center"] = json!({"direction":direction,"revision_id":"1","compensation":"fixed_azel"});
    manifest.contract.science["metadata"]["ms"] = json!({"project":"scan-project","observer":"operator","field_name":"south-scan","telescope_name":"Lab"});
    writer.arm(&manifest, "ms");
    let publisher = Publisher::start(socket, &manifest, vec![]).unwrap();
    for (first, count, revision) in [(0, 4, 1), (4, 3, 2)] {
        let mut row = (*product(&manifest, first, count, revision, false)).clone();
        row.provenance["visibility_phase_center"] = json!({"direction":direction,"revision_id":revision.to_string(),"compensation":"fixed_azel"});
        publisher.row(Arc::new(row));
    }
    publisher.finish(EndReason::Completed);
    let status = writer.wait_for(&["SEALED"]);
    assert_eq!(status["rows_written"], "2");
    assert_eq!(status["recording_integrity"], "PASS");
    let output = Command::new(python).args(["-B", "-c", r#"
import sys, numpy as np
from casacore import tables
with tables.table(sys.argv[1], ack=False) as ms:
    assert ms.nrows() == 12
    assert np.isfinite(ms.getcol('UVW')).all()
    with tables.table(ms.getkeyword('OBSERVATION'), ack=False) as obs:
        assert obs.getcell('PROJECT',0)=='scan-project'
        assert obs.getcell('OBSERVER',0)=='operator'
        assert obs.getcell('TELESCOPE_NAME',0)=='Lab'
    with tables.table(ms.getkeyword('FIELD'), ack=False) as field:
        assert set(field.getcol('NAME'))=={'south-scan'}
        assert set(field.getcol('CODE'))=={'fixed_azel'}
        assert np.isfinite(field.getcol('PHASE_DIR')).all()
"#]).arg(status["files"][0]["path"].as_str().unwrap()).output().unwrap();
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
}

#[test]
fn output_stem_is_bound_to_manifest_and_cannot_redirect_products() {
    use xengine_output::observation::product_stem;
    let writer = WriterProcess::launch();
    let (_socket, mut m) = manifest(&writer, 58);
    let old_hash = m.sha256().unwrap();
    assert_eq!(product_stem(&m.contract).unwrap(), "spark-fixture");
    for invalid in ["", ".", "..", "a/b", "a\\b", "a.h5", "a.MS", "a.partial", "a\n", "  a", &"测".repeat(54)] {
        m.contract.science["metadata"]["file_name"] = json!(invalid);
        assert!(product_stem(&m.contract).is_err(), "{invalid:?}");
    }
    m.contract.science["metadata"]["file_name"] = json!("长测 01");
    assert_eq!(product_stem(&m.contract).unwrap(), "长测 01");
    assert_ne!(m.sha256().unwrap(), old_hash);
}

// A complete 8000-spectrum window. The integer delay increases at spectrum
// 107, so PFB windows labelled 100 through 107 must be excluded.
fn guard_fixture(m: &mut Manifest) -> Row {
    let end = ORIGIN + 8000 * STEP;
    let c = &mut m.contract;
    c.end_sample0 = end.to_string();
    c.integration_spectra = Some("8000".into());
    let rate = 1i64 << 22;
    let delay = (1i64 << 47) - rate * 107 * STEP as i64;
    let channels: Vec<_> = (0..8).map(|adc| json!({"adc":adc,
        "delay_q48":delay.to_string(),"delay_rate_q48":rate.to_string()})).collect();
    c.science["metadata"]["receiver_models"] = json!([{"board_id":1,"session_id":"91",
        "configuration_crc32":99,"time_mapping_id":"42","segments":[{"segment_id":"11",
        "revision_id":"1","reference_sample0":ORIGIN.to_string(),"valid_until_sample0":end.to_string(),
        "channels":channels}]}]);
    let mut row = Arc::unwrap_or_clone(product(m, 0, 1, 1, false));
    row.end = end;
    row.count.fill(7992);
    row.flags.fill(2);
    for x in &mut row.sum { *x *= 7992; }
    let mut runs = vec![];
    for block in [15, 0] {
        for (at,n,ok) in [(0,100,true),(100,8,false),(108,7892,true)] {
            runs.push(json!({"first_sample0":(ORIGIN+at*STEP).to_string(),"spectra":n,"block":block,
                "valid_inputs":vec![u8::from(ok);4],"flags":vec![if ok {0}else{2};4],
                "packet_correction_flags":[if ok {1}else{2}],
                "contexts":[{"correction_id":11,"model_tag":1,"effective_sample0":ORIGIN,
                "configuration_crc32":99,"model_reference_sample0":ORIGIN,"model_valid_until_sample0":end,
                "independent":{"receive_session_id":91,"time_mapping_id":42,"independent_quality":17179869184u64,
                "time_anchor_sample0":0,"time_anchor_tai_seconds":0,"time_anchor_tai_fraction_ns":0,
                "source_reference_sample0":0,"source_valid_until_sample0":0}}]}));
        }
    }
    row.provenance["integration_spectra"] = json!("8000");
    row.provenance["expected_spectra"] = json!(8000);
    row.provenance["valid_runs"] = json!(runs);
    row
}

#[test]
fn quality_requires_actual_matching_guard_and_applies_threshold_per_block() {
    use xengine_output::quality::Quality;
    let writer = WriterProcess::launch();
    let (_socket, mut m) = manifest(&writer, 81);
    let row = guard_fixture(&mut m);
    let assess = |r: &Row| {
        let mut q = Quality::new(&m.contract).unwrap();
        let reject = q.observe(&m.contract, r).unwrap();
        (q.grade(),reject)
    };
    assert_eq!(assess(&row).0,"PASS");
    for flag in [16,32,64,112] {
        let mut numeric = row.clone();
        numeric.provenance["valid_runs"][1]["packet_correction_flags"] = json!([1]);
        numeric.provenance["valid_runs"][1]["flags"] = json!([flag,flag,flag,flag]);
        numeric.flags[..2560].fill(flag);
        let mut quality=Quality::new(&m.contract).unwrap();
        assert!(quality.observe(&m.contract,&numeric).unwrap().is_empty());
        assert_eq!(quality.grade(),"WARN");
        assert_eq!(quality.report()["numeric_exclusions"],"80"); // 8 spectra × 10 pairs, block 15 only
        assert_eq!(quality.report()["expected_guard_loss"],"80");
        numeric.count[..2560].fill(7599);
        assert_eq!(assess(&numeric).0,"DEGRADED");
    }
    for flag in [0,1,4,32,64,66] {
        let mut bad = row.clone();
        bad.provenance["valid_runs"][1]["packet_correction_flags"] = json!([flag]);
        let (grade,reject) = assess(&bad);
        assert_eq!(grade,"FAIL");
        assert_eq!(reject.len(),1);
        assert_eq!(reject[&15].len(),10);
    }
    let mut bad = row.clone();
    bad.provenance["valid_runs"][1]["contexts"][0]["model_tag"] = json!(2);
    assert_eq!(assess(&bad).0,"FAIL");
    let mut bad = row.clone();
    bad.provenance["valid_runs"][1]["first_sample0"] = json!((ORIGIN+101*STEP).to_string());
    assert_eq!(assess(&bad).0,"FAIL");
    let mut missing = row.clone();
    missing.provenance["valid_runs"][1]["flags"] = json!([1,1,1,1]);
    missing.provenance["valid_runs"][1]["contexts"] = json!([null]);
    missing.provenance["valid_runs"][1]["packet_correction_flags"] = json!([null]);
    missing.flags[..2560].fill(1);
    assert_eq!(assess(&missing).0,"WARN");
    for (count,grade) in [(7600,"WARN"),(7599,"DEGRADED"),(0,"DEGRADED")] {
        missing.count[..2560].fill(count);
        assert_eq!(assess(&missing).0,grade);
    }
    m.contract.science["metadata"]["receiver_models"]=json!([]);
    let mut q=Quality::new(&m.contract).unwrap();
    q.observe(&m.contract,&row).unwrap();
    assert_eq!(q.grade(),"FAIL");
}

#[test]
fn protected_delay_step_keeps_raw_flags_and_weights_in_both_products() {
    let Some(python)=ms_python() else {return};
    let mut writer=WriterProcess::launch();
    let (socket,mut m)=manifest(&writer,82);
    let row=guard_fixture(&mut m);
    writer.arm(&m,"both");
    let publisher=Publisher::start(socket,&m,vec![]).unwrap();
    publisher.row(Arc::new(row));
    publisher.finish(EndReason::Completed);
    let status=writer.wait_for(&["SEALED"]);
    assert_eq!(status["acquisition_result"],"PASS");
    assert_eq!(status["quality"]["expected_guard_loss"],"160");
    let files=status["files"].as_array().unwrap();
    let path=|fmt|files.iter().find(|f|f["format"]==fmt).unwrap()["path"].as_str().unwrap();
    let review=review(std::path::Path::new(path("hdf5"))).unwrap();
    assert_eq!(review["quality"],status["quality"]);
    assert!(Command::new(python).args(["-B","-c",r#"
import sys,json
from casacore.tables import table
with table(sys.argv[1],ack=False) as t:
    assert not t.getcol('FLAG').any() and not t.getcol('FLAG_ROW').any()
    assert (t.getcol('XENGINE_FLAGS') == 2).all()
    for name in ('WEIGHT','WEIGHT_SPECTRUM','XENGINE_VALID_COUNT'):
        assert (t.getcol(name) == 7992).all()
    assert json.loads(t.getkeyword('XENGINE_RECORDING_RESULT'))['quality']['grade']=='PASS'
"#,path("ms")]).status().unwrap().success());
}

// An isolated bidirectional UDP proxy. The manifest names the proxy endpoint
// visible to the writer. Only sockets created by this test see packet loss.
#[test]
#[ignore = "uses wall-clock 5 s and 35 s outages"]
fn recording_transport_disruptions(){
    let python=ms_python();
    let mut writer=WriterProcess::launch();
    for (case,seconds) in [(0,0),(1,5),(2,35)]{
        let (tx,mut m)=manifest(&writer,801+case);
        let proxy=udp::bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let address=proxy.local_addr().unwrap();
        let source=tx.local_addr().unwrap();
        let dest=writer.data;
        tx.connect(address).unwrap();
        m.source=address.to_string().parse().unwrap();
        writer.arm(&m,if python.is_some(){"both"}else{"hdf5"});
        let relay=thread::spawn(move||{
            let mut packet=[0u8;2048];
            proxy.set_read_timeout(Some(Duration::from_secs(3))).unwrap();
            let mut lost=std::collections::BTreeSet::new();
            let begin=Instant::now();
            let mut ack=false;
            while let Ok((n,peer))=proxy.recv_from(&mut packet){
                let seq=u64::from_le_bytes(packet[56..64].try_into().unwrap());
                if peer==source {
                    let kind=packet[4];
                    let ix=u32::from_le_bytes(packet[68..72].try_into().unwrap());
                    if begin.elapsed().as_secs()<seconds {continue}
                    if case==0 && ((kind==1 && seq==0 && ix==3)||kind==2||kind==3||seq==2) && lost.insert((seq,ix)){continue}
                    if case==0 && kind==1 && seq==0 && ix==5 && lost.insert((seq,ix)){packet[104]^=1;}
                    proxy.send_to(&packet[..n],dest).unwrap();
                    if ix==1 {proxy.send_to(&packet[..n],dest).unwrap();}
                }else{
                    proxy.send_to(&packet[..n],source).unwrap();
                    if seq==4 {ack=true;break}
                }
            }
            assert!(ack);
        });
        let publisher=Publisher::start(tx,&m,vec![]).unwrap();
        publisher.row(product(&m,0,4,1,false));
        publisher.event(json!({"type":"integration_scheduled","integration_spectra":"3","integration_revision":"2"}));
        if seconds>0{thread::sleep(Duration::from_secs(seconds));}
        publisher.row(product(&m,4,3,2,false));
        publisher.finish(EndReason::Completed);
        let s=writer.wait_for(&["SEALED"]);
        relay.join().unwrap();
        eprintln!("outage={seconds}s transport={} sender={}",s["transport"],publisher.status());
        assert_eq!(s["recording_integrity"],"PASS");
        assert_eq!(s["rows_written"],"2");
        assert_eq!(s["transport_result"],if case==2{"FAIL"}else{"PASS"});
        assert_eq!(s["acquisition_result"],if case==2{"FAIL"}else{"PASS"});
        for f in s["files"].as_array().unwrap(){
            let path=PathBuf::from(f["path"].as_str().unwrap());
            if path.extension().unwrap()=="h5"{
                assert_eq!(review(&path).unwrap()["status"],"PASS");
                let file=hdf5::File::open(&path).unwrap();
                let row=xengine_output::observation::integration(&file,0).unwrap();
                if case==2{
                    assert!(row.flags.iter().all(|&v|v==xengine_output::observation::TRANSPORT_MISSING));
                    assert!(row.count.iter().all(|&v|v==0));
                }
                let row=xengine_output::observation::integration(&file,1).unwrap();
                assert_eq!(row.start,ORIGIN+4*STEP);
                assert_eq!(row.provenance["integration_revision"],"2");
                assert_eq!(row.sum,product(&m,4,3,2,false).sum);
            }else if case==2{
                assert!(Command::new(python.as_ref().unwrap()).args(["-c",r#"from casacore.tables import table
import sys, numpy as np
with table(sys.argv[1],ack=False) as t:
 n=t.nrows()//2
 for key in ['FLAG','FLAG_ROW']: assert t.getcol(key,0,n).all()
 for key in ['WEIGHT','WEIGHT_SPECTRUM','EXPOSURE']: assert not t.getcol(key,0,n).any()
 assert t.getcol('FLAG_CATEGORY',0,n)[:,2].all()
 assert np.isfinite(t.getcol('UVW')).all()
 assert t.getcol('WEIGHT',n,n).any()
"#]).arg(path).status().unwrap().success());
            }
        }
    }
}

#[test]
fn startup_ignores_unreadable_history_and_still_validates_new_requests() {
    let mut writer = WriterProcess::launch();
    let (_socket, mut old) = manifest(&writer, 904);
    old.schema = "xengine.visibility.v1".into();
    let mut request = identity(&old);
    request["manifest"] = json!(old);
    request["format"] = json!("hdf5");
    let path = writer.root.join("recording.json");
    fs::write(&path, "obsolete and malformed").unwrap();
    writer.restart();
    writer.wait_for(&["IDLE"]);
    assert_eq!(writer.write("prepare", request)["state"], "FAILED");
    let (_new_socket, current) = manifest(&writer, 905);
    let mut body = identity(&current);
    body["manifest"] = json!(current);
    body["format"] = json!("hdf5");
    assert_eq!(writer.write("prepare", body)["state"], "DONE");
    assert_eq!(fs::read_to_string(path).unwrap(), "obsolete and malformed");
}
