use super::*;
use std::net::{SocketAddr, SocketAddrV4, UdpSocket};
use xengine_output::visibility::{
    self as contract,
    udp::{self, Publisher},
    EndReason, Manifest,
};

const MAX_OUTLETS: usize = 4;

#[derive(Default)]
pub(super) struct Outputs {
    outlets: BTreeMap<String, Outlet>,
    used: BTreeSet<String>,
}

struct Outlet {
    manifest: Manifest,
    hash: String,
    socket: Option<UdpSocket>,
    publisher: Option<Publisher>,
    pending: Vec<Value>,
    pending_bytes: usize,
    start: u64,
    end: u64,
    requested_end: u64,
    closing: bool,
    cancelled: bool,
}

impl Outlet {
    fn active(&self) -> bool {
        !self.closing && self.publisher.as_ref().is_some_and(Publisher::busy)
    }

    fn status(&self) -> Value {
        let mut state = self.publisher.as_ref().map_or_else(
            || json!({"state":if self.cancelled {"CANCELLED"} else {"PREPARED"}}),
            Publisher::status,
        );
        let publisher_active = state["state"] == "SENDING";
        if publisher_active {
            state["state"] = json!(if self.closing {
                "DRAINING"
            } else {
                "PUBLISHING"
            });
        }
        state["publisher_active"] = json!(publisher_active);
        state["stream_id"] = json!(self.manifest.stream_id);
        state["recording_id"] = json!(self.manifest.contract.observation_id);
        state["node_id"] = json!(self.manifest.contract.node_id);
        state["destination"] = json!(self.manifest.destination);
        state["manifest_sha256"] = json!(self.hash);
        state["start_sample0"] = json!(self.start.to_string());
        state["end_sample0"] = json!(self.end.to_string());
        state
    }

    fn finish(&mut self, reason: EndReason) {
        if self.active() {
            self.publisher.as_ref().unwrap().finish(reason);
        } else if self.publisher.is_none() {
            self.cancelled = true;
            self.socket = None;
            self.pending.clear();
        }
        self.closing = true;
    }
}

impl Outputs {
    pub(super) fn status(&self) -> Vec<Value> {
        self.outlets.values().map(Outlet::status).collect()
    }

    pub(super) fn cache_admission(&self,spectra:u64,new:Option<&Manifest>)->Result<()> {
        let mut total=0u64;
        for m in self.outlets.values().filter(|o|!o.cancelled && o.publisher.as_ref().is_none_or(Publisher::busy)).map(|o|&o.manifest).chain(new) {
            total=total.saturating_add(m.cache_budget(spectra));
        }
        ensure!(total<=16u64<<30,"10-second recording cache needs {total} bytes, exceeds 16 GiB node budget");
        Ok(())
    }

    pub(super) fn prepare(
        &mut self,
        body: &Value,
        archive: Contract,
        observation_id: &str,
        receiver_session_id: &str,
    ) -> Result<Value> {
        let stream = text(body, "stream_id")?;
        contract::uuid_bytes(stream)?;
        ensure!(
            !self.used.contains(stream),
            "stream_id has already been prepared"
        );
        self.outlets.retain(|_, outlet| {
            !outlet.cancelled && outlet.publisher.as_ref().is_none_or(Publisher::busy)
        });
        ensure!(
            self.outlets.len() < MAX_OUTLETS,
            "all visibility outlets are in use"
        );
        let (source, destination): (SocketAddrV4, SocketAddrV4) = (
            text(body, "source")?.parse()?,
            text(body, "destination")?.parse()?,
        );
        let fragment = u16::try_from(
            body.get("fragment_bytes")
                .map_or(Ok(if source.ip()==destination.ip(){u64::from(contract::DEFAULT_FRAGMENT)}else{1200}), |value| {
                    value.as_u64().context("fragment_bytes must be an integer")
                })?,
        )?;
        contract::validate_link(source, destination, fragment)?;
        let socket = udp::bind(source)?;
        socket.connect(destination)?;
        let SocketAddr::V4(source) = socket.local_addr()? else {
            unreachable!("IPv4 socket");
        };
        let manifest = Manifest {
            schema: contract::SCHEMA.into(),
            stream_id: stream.into(),
            owner_id: text(body, "owner_id")?.into(),
            observation_id: observation_id.into(),
            receiver_session_id: receiver_session_id.into(),
            source,
            destination,
            fragment_bytes: fragment,
            contract: archive,
        };
        manifest.validate()?;
        self.cache_admission(decimal(manifest.contract.integration_spectra.as_ref().unwrap())?,Some(&manifest))?;
        ensure!(
            manifest.matches_control(body),
            "outlet prepare identity differs from live X session"
        );
        let hash = manifest.sha256()?;
        let (start, end) = manifest.window()?;
        ensure!(
            manifest.contract.science["metadata"]
                .get("background_archive")
                .is_none(),
            "live corrected archives retired; use offline subtraction"
        );
        let result = json!({"state":"PREPARED","manifest":manifest,"manifest_sha256":hash});
        self.used.insert(stream.into());
        self.outlets.insert(
            stream.into(),
            Outlet {
                manifest,
                hash,
                socket: Some(socket),
                publisher: None,
                pending: Vec::new(),
                pending_bytes: 0,
                start,
                end,
                requested_end: end,
                closing: false,
                cancelled: false,
            },
        );
        Ok(result)
    }

    pub(super) fn start(&mut self, body: &Value, frontier: u64) -> Result<Value> {
        let outlet = self.lookup(body)?;
        ensure!(
            !outlet.closing && outlet.socket.is_some(),
            "outlet is already started or cancelled"
        );
        ensure!(
            outlet.start > frontier,
            "output start is no longer in the future"
        );
        let publisher = Publisher::start(
            outlet.socket.as_ref().unwrap().try_clone()?,
            &outlet.manifest,
            outlet.pending.clone(),
        )?;
        outlet.socket.take();
        outlet.pending.clear();
        outlet.publisher = Some(publisher);
        Ok(outlet.status())
    }

    pub(super) fn stop(&mut self, body: &Value, frontier: u64) -> Result<Value> {
        let outlet = self.lookup(body)?;
        if outlet.publisher.is_none() {
            outlet.finish(EndReason::Stopped);
        } else if outlet.active() {
            let end = u64str(body, "end_sample0")?;
            if outlet.end != outlet.requested_end {
                ensure!(end == outlet.end, "outlet cutoff already scheduled");
            } else {
                ensure!(
                    end > frontier
                        && (outlet.start..=outlet.end).contains(&end)
                        && (end - outlet.start)
                            .is_multiple_of(outlet.manifest.contract.spectrum_stride()),
                    "outlet stop must select a future bound spectrum at or before its declared end"
                );
                outlet.end = end;
            }
        } else if let Some(end) = body.get("end_sample0") {
            ensure!(
                end.as_str().and_then(|v| decimal(v).ok()) == Some(outlet.end),
                "outlet cutoff differs from the terminal window"
            );
        }
        Ok(outlet.status())
    }

    fn lookup(&mut self, body: &Value) -> Result<&mut Outlet> {
        let outlet = self
            .outlets
            .get_mut(text(body, "stream_id")?)
            .context("outlet not prepared")?;
        ensure!(
            outlet.manifest.matches_control(body) && body["manifest_sha256"] == outlet.hash,
            "outlet owner or manifest differs"
        );
        Ok(outlet)
    }

    pub(super) fn boundaries(&self) -> impl Iterator<Item = u64> + '_ {
        self.outlets
            .values()
            .filter(|outlet| outlet.active())
            .flat_map(|outlet| [outlet.start, outlet.end])
    }

    pub(super) fn event(&mut self, event: Value) {
        let mut size = None;
        for outlet in self.outlets.values_mut().filter(|outlet| !outlet.closing) {
            if let Some(publisher) = &outlet.publisher {
                publisher.event(event.clone());
            } else {
                let size = *size.get_or_insert_with(|| {
                    serde_json::to_vec(&event).map_or(contract::MAX_METADATA + 1, |v| v.len())
                });
                if outlet.pending_bytes + size > contract::MAX_METADATA || outlet.pending.len() == 8
                {
                    outlet.finish(EndReason::ReceiverFault);
                } else {
                    outlet.pending_bytes += size;
                    outlet.pending.push(event.clone());
                }
            }
        }
    }

    pub(super) fn row(&mut self, row: &Arc<Row>) {
        for outlet in self.outlets.values_mut().filter(|outlet| outlet.active()) {
            if row.start >= outlet.start && row.start < outlet.end {
                outlet.publisher.as_ref().unwrap().row(row.clone());
            }
            if row.end >= outlet.end {
                outlet.finish(if outlet.end == outlet.requested_end {
                    EndReason::Completed
                } else {
                    EndReason::Stopped
                });
            }
        }
    }

    pub(super) fn finish(&mut self, reason: EndReason) {
        for outlet in self.outlets.values_mut().filter(|outlet| !outlet.closing) {
            outlet.finish(reason);
        }
    }
}

/// The revision comes from confirmed F load evidence. The archive independently
/// checks the model tags on the spectra that actually contributed to an MS row.
#[derive(Default)]
pub(super) struct PhaseCenters(BTreeMap<u64, Value>);

impl PhaseCenters {
    fn summary(model: &Value) -> Value {
        json!({"direction":model["target"],"revision_id":model["revision_id"],"compensation":model["compensation"]})
    }

    pub(super) fn initialize(&mut self, model: &Value) {
        self.0.insert(0, Self::summary(model));
    }

    pub(super) fn loaded(&mut self, c: &Contract, evidence: &Value, processed: u64) -> Result<()> {
        if evidence["kind"] != "receiver" {
            return Ok(());
        }
        let payload = &evidence["model_batch"]["payload"];
        let value = Self::summary(&payload["request"]);
        if self
            .0
            .last_key_value()
            .is_some_and(|(_, last)| *last == value)
        {
            return Ok(());
        }
        let boards = payload["boards"]
            .as_array()
            .context("loaded receiver model lacks board boundaries")?;
        let mut boundaries = boards.iter().map(|b| -> Result<u64> {
            let board = u16::try_from(b["board_id"].as_u64().context("model board")?)?;
            c.normalize_sample0(board, u64str(&b["segments"][0], "reference_sample0")?)
        });
        let at = boundaries
            .next()
            .context("loaded receiver model has no boards")??;
        for other in boundaries {
            ensure!(
                other? == at,
                "receiver targets have different model boundaries"
            );
        }
        let origin = decimal(&c.start_sample0)?;
        let stride = c.spectrum_stride();
        let first = origin
            .checked_add(at.saturating_sub(origin).div_ceil(stride) * stride)
            .context("phase boundary overflow")?;
        let current = self
            .0
            .range(..=processed)
            .next_back()
            .map(|(&key, _)| key)
            .unwrap_or(0);
        self.0.retain(|&key, _| key >= current);
        self.0.insert(first, value);
        Ok(())
    }

    pub(super) fn at(&self, sample0: u64) -> Value {
        self.0
            .range(..=sample0)
            .next_back()
            .map_or(Value::Null, |(_, phase)| phase.clone())
    }

    pub(super) fn boundaries(&self) -> impl Iterator<Item = u64> + '_ {
        self.0.keys().copied()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Feed the managed outlet at the cadence of 16 inputs and 2,048 bins.
    // This exercises only the visibility transport, without processing live data.
    #[test]
    #[ignore = "release loopback throughput test, requires a full-sized UDP receive buffer"]
    fn full_band_1000_spectra_loopback() {
        let gbps = full_band_loopback::<1000, 8>();
        assert!(gbps > 2.0, "did not exceed the old software rate cap");
    }

    #[test]
    #[ignore = "release loopback throughput test, requires a full-sized UDP receive buffer"]
    fn full_band_5000_spectra_two_outlets() {
        // Both publishers share the integration cadence. Each consumer verifies
        // every row independently, including the final sample and row count.
        let a = std::thread::spawn(full_band_loopback::<5000, 8>);
        let b = full_band_loopback::<5000, 8>();
        assert!(a.join().unwrap() > 0.90 && b > 0.90);
    }

    #[test]
    #[ignore = "Spark release loopback with two full 4096-channel outputs"]
    fn dual_4096_channels_5000_spectra() {
        let a = std::thread::spawn(full_band_loopback::<5000, 16>);
        let b = full_band_loopback::<5000, 16>();
        assert!(a.join().unwrap() > 1.80 && b > 1.80);
    }

    #[test]
    #[ignore = "Spark isolated UDP cadence sweep, no F or GPU"]
    fn transport_sweep(){
        for (spectra,run) in [(8000,full_band_loopback::<8000,16> as fn()->f64),(5000,full_band_loopback::<5000,16>),(2000,full_band_loopback::<2000,16>),(1000,full_band_loopback::<1000,16>)]{
            eprintln!("spectra={spectra}");
            run();
        }
    }

    fn full_band_loopback<const SPECTRA: u64, const BLOCKS: u16>() -> f64 {
        const WINDOWS: u64 = 64;
        let ticks = SPECTRA * 4096;
        let (mut c, _) = super::super::tests::fixture(2, 1, 0, false);
        let start = decimal(&c.start_sample0).unwrap();
        let end = start + WINDOWS * ticks;
        c.contract_version = 4;
        c.integration_spectra = Some(SPECTRA.to_string());
        c.end_sample0 = end.to_string();
        c.selected_blocks = (16 - BLOCKS..16).collect();
        c.assignments[0].blocks = c.selected_blocks.clone();
        c.science["receiver_observation_id"] = json!(c.observation_id);
        let owner = c.observation_id.clone();
        c.observation_id = "93010000-0000-4000-8000-000000000001".into();
        let sink = udp::bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let mut body = json!({
            "source":"127.0.0.1:0", "destination":sink.local_addr().unwrap().to_string(),
            "stream_id":"93010000-0000-4000-8000-000000000002",
            "owner_id":owner, "owner_generation":c.owner_generation,
            "observation_id":owner, "receiver_session_id":"receiver-session",
            "consumer_session_id":c.observation_id
        });
        let mut outputs = Outputs::default();
        let prepared = outputs
            .prepare(&body, c, &owner, "receiver-session")
            .unwrap();
        let m: Manifest = serde_json::from_value(prepared["manifest"].clone()).unwrap();
        body["manifest_sha256"] = prepared["manifest_sha256"].clone();
        let mut rx = udp::Receiver::new(sink, &m).unwrap();
        outputs.start(&body, 0).unwrap();
        let cells = m.cells();
        assert_eq!(cells, 136 * 256 * usize::from(BLOCKS));
        let reader = std::thread::spawn(move || {
            let timeout = Duration::from_secs(3);
            let mut count = 0;
            let mut bytes = 0;
            loop {
                let Some(msg) = rx.poll(timeout, timeout).unwrap() else {
                    continue;
                };
                if msg.kind == contract::Kind::End {
                    let stop: contract::End = serde_json::from_slice(&msg.bytes).unwrap();
                    assert_eq!(stop.reason, EndReason::Completed);
                    assert_eq!(stop.next_sample0, end.to_string());
                    assert_eq!(stop.rows, WINDOWS.to_string());
                    assert_eq!(count, WINDOWS);
                    return bytes;
                }
                assert_eq!(msg.kind, contract::Kind::Row);
                let row = contract::decode_row(&msg.bytes, cells).unwrap();
                assert_eq!(row.start, start + count * ticks);
                assert_eq!(row.end, row.start + ticks);
                assert_eq!(row.dump_index, count);
                assert!(row.count.iter().all(|&n| n == SPECTRA));
                bytes += msg.bytes.len();
                count += 1;
            }
        });
        let period = Duration::from_nanos(SPECTRA * 12_800);
        let begin = Instant::now();
        for i in 0..WINDOWS {
            let first = start + i * ticks;
            let runs = (16 - BLOCKS..16).map(|block| json!({
                "block":block,"first_sample0":first.to_string(),"spectra":SPECTRA,
                "valid_inputs":vec![1;16],"flags":vec![0;16],
                "contexts":[{"correction_id":1,"model_tag":1},{"correction_id":1,"model_tag":1}]
            })).collect::<Vec<_>>();
            let row = Arc::new(Row {
                start: first,
                end: first + ticks,
                dump_index: i,
                sum: vec![0; cells * 2],
                count: vec![SPECTRA; cells],
                flags: vec![0; cells],
                provenance: json!({
                    "schema":"xengine.valid-runs.v1","spectrum_origin_sample0":start.to_string(),
                    "stride":4096,"expected_spectra":SPECTRA,"valid_runs":runs
                }),
            });
            // Only the simulated producer follows the integration clock.
            std::thread::sleep((period * (i + 1) as u32).saturating_sub(begin.elapsed()));
            outputs.row(&row);
            assert_ne!(
                outputs.status()[0]["state"],
                "FAILED",
                "{:?}",
                outputs.status()
            );
        }
        let result=reader.join();
        eprintln!("outlet evidence: {}",outputs.status()[0]["transport"]);
        let bytes = result.unwrap();
        let elapsed = begin.elapsed().as_secs_f64();
        let gbps = bytes as f64 * 8.0 / elapsed / 1e9;
        eprintln!("synthetic visibility loopback: {WINDOWS} windows, {bytes} bytes, {elapsed:.3} s, {gbps:.3} Gbit/s");
        gbps
    }

    #[test]
    fn confirmed_target_revisions_use_the_first_common_spectrum_on_or_after_the_change() {
        let (mut contract, _) = super::super::tests::fixture(2, 1, 0, false);
        contract.start_sample0 = "7512".into();
        let mut phases = PhaseCenters::default();
        let target = |ra| json!({"frame":"icrs","ra_deg":ra,"dec_deg":30});
        phases.initialize(&json!({"revision_id":"1","target":target(20)}));
        let model_boundary = 16_384u64;
        let manifests = contract
            .boards
            .iter()
            .map(|b| {
                let local = model_boundary + decimal(&b.local_anchor_sample0).unwrap()
                    - decimal(&b.common_anchor_sample0).unwrap();
                json!({"board_id":b.board_id,"segments":[{"reference_sample0":local.to_string()}]})
            })
            .collect::<Vec<_>>();
        phases
            .loaded(
                &contract,
                &json!({"kind":"receiver","model_batch":{"payload":{"request":{
            "revision_id":"2","target":target(40),"compensation":"tracking"},"boards":manifests}}}),
                8000,
            )
            .unwrap();
        let change = 7512 + 3 * 4096;
        assert_eq!(phases.boundaries().collect::<Vec<_>>(), [0, change]);
        assert_eq!(phases.at(change - 4096)["revision_id"], "1");
        assert_eq!(phases.at(change)["revision_id"], "2");
    }
}
