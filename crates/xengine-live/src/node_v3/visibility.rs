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
    rate_mbps: u32,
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
                .map_or(Ok(u64::from(contract::DEFAULT_FRAGMENT)), |value| {
                    value.as_u64().context("fragment_bytes must be an integer")
                })?,
        )?;
        let rate_mbps = u32::try_from(body.get("rate_mbps").map_or(Ok(2000), |value| {
            value.as_u64().context("rate_mbps must be an integer")
        })?)?;
        ensure!(
            (1..=40_000).contains(&rate_mbps),
            "invalid visibility rate_mbps"
        );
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
        ensure!(
            manifest.matches_control(body),
            "outlet prepare identity differs from live X session"
        );
        let hash = manifest.sha256()?;
        let (start, end) = manifest.window()?;
        ensure!(manifest.contract.science["metadata"].get("background_archive").is_none(),
            "live corrected archives retired; use offline subtraction");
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
                rate_mbps,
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
            outlet.rate_mbps,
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
