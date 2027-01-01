//! Single-entry cache. Only publish after every RX/prepare/compute/diagnostic
//! worker joined successfully. A failed observation never lends its DMA cells.
use super::*;
pub(super) type Readers = BTreeMap<(usize, String), verbs::Raw>;
#[derive(Default)]
pub(super) struct Cache {
    pub key: String,
    pub readers: Readers,
    pub gpu: Option<mapped::Resident>,
}
impl Cache {
    pub fn status(&self) -> Value {
        json!({"schema":"xengine.resources.v1","resident":self.gpu.is_some(),
            "layout_sha256":self.key,"readers":self.readers.len()})
    }
    pub fn key(c: &Contract, formats: &BTreeMap<u16, u16>) -> String {
        // Config (port, worker map, GPU, batch and capacity) is immutable for
        // the lifetime of this process. Keep all layout-dependent ordering.
        digest(&json!([
            c.node_id,
            c.sample_rate_hz,
            c.fft_length,
            c.inputs,
            c.selected_blocks,
            c.assignments,
            c.routes,
            c.science["additional_ingresses"],
            c.boards.iter().map(|b| b.board_id).collect::<Vec<_>>(),
            formats
        ]))
    }
    pub fn warm(
        cfg: &Config,
        c: &Contract,
        formats: &BTreeMap<u16, u16>,
        key: String,
    ) -> Result<Self> {
        let rings = mapped::allocate_routes(c, cfg.ring_slots, true, |id| {
            formats.get(&id).copied().context("missing format")
        })?;
        let mut readers = Readers::new();
        let workers = receive_workers(cfg, rings.len())?;
        for (interface, boards) in receive_ingresses(c, cfg)? {
            for worker in 0..workers {
                let indices: Vec<_> = rings
                    .iter()
                    .enumerate()
                    .filter_map(|(i, r)| {
                        (boards.contains(&r.route.board_id) && i % workers == worker).then_some(i)
                    })
                    .collect();
                if indices.is_empty() {
                    continue;
                }
                let verbs::Socket::Verbs(raw) = verbs::Socket::open(&interface, &rings, indices)?
                else {
                    bail!("expected raw reader")
                };
                // No steering rules are installed during reservation.
                readers.insert((worker, interface.clone()), raw.park()?);
            }
        }
        xengine_gpu::memory_info(cfg.gpu_device)?;
        let memory = xengine_gpu::RingMemory::select(
            &cfg.gpu_memory_mode,
            xengine_gpu::memory_capabilities(cfg.gpu_device)?,
        )?;
        ensure!(
            memory == xengine_gpu::RingMemory::Mapped,
            "verbs requires mapped memory"
        );
        for r in rings.iter() {
            r.ring.prepare_host_pages()?;
        }
        let data = mapped::DataPlane::new(c, rings, cfg.gpu_batch, memory)?;
        crate::net::verify_host_pages(data.rings.iter().map(|r| r.ring.as_ref()))?;
        Ok(Self {
            key,
            readers,
            gpu: Some(data.park()),
        })
    }
}
#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Format {
    board_id: u16,
    payload_format: u16,
}
fn layout(cfg: &Config, b: &Value) -> Result<(Contract, BTreeMap<u16, u16>)> {
    let c: Contract = serde_json::from_value(b["contract"].clone())?;
    c.validate_resource_layout()?;
    ensure!(
        c.contract_version == 4
            && !c.routes.is_empty()
            && c.boards.iter().all(|b| b.protocol_version == 8)
            && c.science["interface"] == cfg.interface
            && c.science["gpu_device"] == cfg.gpu_device
            && c.data_origin == cfg.data_origin,
        "resource configuration mismatch"
    );
    receive_ingresses(&c, cfg)?;
    let mut formats = BTreeMap::new();
    for f in serde_json::from_value::<Vec<Format>>(b["formats"].clone())? {
        ensure!(
            f.payload_format <= 2 && formats.insert(f.board_id, f.payload_format).is_none(),
            "invalid or duplicate format"
        );
    }
    ensure!(
        formats.len() == c.boards.len()
            && c.boards.iter().all(|b| formats.contains_key(&b.board_id)),
        "format coverage mismatch"
    );
    Ok((c, formats))
}

// Advisory only. Never reserve, evict, arm steering, or authorize a session.
// Real prepare recomputes this key from the approved formats.
pub(super) async fn check(State(e): State<Arc<Engine>>, Json(b): Json<Value>) -> Reply {
    let (c, formats) = layout(&e.config, &b).map_err(err)?;
    let key = Cache::key(&c, &formats);
    let idle = !e.owner.lock().active && e.config.rx_backend == "verbs_raw";
    let cache = e.idle.lock();
    let hit = idle && cache.gpu.is_some() && cache.key == key;
    Ok(Json(
        json!({"schema":"xengine.resources.check.v1","node_id":c.node_id,
        "observation_id":c.observation_id,"layout_sha256":key,"reusable":hit,"after_probe_v1":true}),
    ))
}

pub(super) fn action(e: &Engine, op: &str, b: &Value) -> Result<Value> {
    ensure!(
        e.pipeline.lock().is_none() && !e.owner.lock().active,
        "resources in use or reconciliation required"
    );
    if op == "resources/release" {
        *e.idle.lock() = Cache::default();
        return Ok(e.idle.lock().status());
    }
    ensure!(
        op == "resources/prepare" && e.config.rx_backend == "verbs_raw",
        "expected verbs resource preparation"
    );
    let (c, formats) = layout(&e.config, b)?;
    let key = Cache::key(&c, &formats);
    let start = Instant::now();
    let hit = e.idle.lock().key == key;
    if !hit {
        *e.idle.lock() = Cache::default();
        let cfg = e.config.clone();
        let ready = thread::Builder::new()
            .name("x-reserve".into())
            .spawn(move || {
                affinity::pin_prevalidated(cfg.gpu_cpu)?;
                Cache::warm(&cfg, &c, &formats, key)
            })?
            .join()
            .map_err(|_| anyhow!("resource preparation panicked"))??;
        *e.idle.lock() = ready;
    }
    let mut status = e.idle.lock().status();
    status["reused"] = json!(hit);
    status["elapsed_ms"] = json!(start.elapsed().as_secs_f64() * 1000.);
    Ok(status)
}
pub(super) async fn status(State(e): State<Arc<Engine>>) -> Json<Value> {
    let mut status = e.idle.lock().status();
    status["observation_active"] = json!(e.owner.lock().active);
    Json(status)
}

// Reject packets from a previous session before they can advance the reorder
// horizon. Segment and model validity are still checked by PacketApprovals.
#[derive(Clone, Copy)]
pub(super) struct Fence {
    session: u64,
    mapping: u64,
    sync: Option<(u64, u64)>,
}
impl Fence {
    pub fn routes(c: &Contract, a: &[Approval], rings: &mapped::Rings) -> Result<Vec<Self>> {
        let sync = c
            .science
            .get("common_pps_commissioning")
            .map(|p| -> Result<_> { Ok((u64str(p, "generation")?, u64str(p, "observation_tag")?)) })
            .transpose()?;
        rings
            .iter()
            .map(|r| {
                let b = a
                    .iter()
                    .find(|b| b.board_id == r.route.board_id)
                    .context("missing session binding")?;
                Ok(Self {
                    session: decimal(&b.receive_session_id)?,
                    mapping: decimal(&b.time_mapping_id)?,
                    sync,
                })
            })
            .collect()
    }
    #[inline]
    pub fn accepts(self, headers: &[Header]) -> bool {
        headers.iter().all(|h| {
            h.independent.receive_session_id == self.session
                && h.independent.time_mapping_id == self.mapping
                && self
                    .sync
                    .is_none_or(|s| s == (h.sync_generation, h.sync_observation_tag))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::super::tests::{fixture, root};
    use super::*;
    #[test]
    fn negotiated_origin_must_still_be_in_the_future() {
        let (mut c, _) = fixture(2, 1, 0, false);
        c.start_sample0 = "8192".into();
        c.end_sample0 = "20480".into();
        c.science["grid_policy"] = json!("after_probe_v1");
        assert!(check_probe_origin(&c, 4096, 0).is_err());
        assert!(check_probe_origin(&c, 12288, 12288).is_err());
        assert!(check_probe_origin(&c, 20480, 12288).is_err());
        check_probe_origin(&c, 16384, 12288).unwrap();
    }
    #[test]
    fn prewarm_layout_cannot_grant_live_authority() {
        let (mut c, _) = fixture(2, 1, 0, false);
        c.contract_version = 4;
        c.integration_spectra = Some("8000".into());
        c.data_origin = "hardware".into();
        c.validate_resource_layout().unwrap();
        assert_eq!(c.integration_frames().unwrap(), Some(8000));
        assert!(c
            .validate_live()
            .unwrap_err()
            .to_string()
            .contains("qualified common time"));
        c.routes.pop();
        assert!(c.validate_resource_layout().is_err());
    }
    #[tokio::test]
    async fn check_is_read_only_and_requires_complete_layout() {
        let dir = root("resource-check");
        let e = Engine::new(Config {
            data_root: dir.clone(),
            ..Default::default()
        })
        .unwrap();
        let (mut c, _) = fixture(2, 1, 0, false);
        c.contract_version = 4;
        c.integration_spectra = Some("8000".into());
        c.science["interface"] = json!(e.config.interface);
        c.science["gpu_device"] = json!(e.config.gpu_device);
        c.data_origin = e.config.data_origin.clone();
        let mut b = json!({"contract":c,"formats":[{"board_id":0,"payload_format":0},{"board_id":1,"payload_format":0}]});
        let before = e.idle.lock().status();
        let Json(reply) = check(State(e.clone()), Json(b.clone())).await.unwrap();
        assert_eq!(reply["reusable"], false);
        assert_eq!(reply["observation_id"], c.observation_id);
        assert_eq!(
            reply["layout_sha256"],
            Cache::key(&c, &BTreeMap::from([(0, 0), (1, 0)]))
        );
        b["formats"][1]["board_id"] = json!(0);
        assert!(check(State(e.clone()), Json(b)).await.is_err());
        assert_eq!(before, e.idle.lock().status());
        assert!(!e.owner.lock().active);
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn cache_key_excludes_observation_but_binds_layout() {
        let (mut c, _) = fixture(2, 1, 0, false);
        let mut f = BTreeMap::from([(0, 0), (1, 0)]);
        let k = Cache::key(&c, &f);
        c.observation_id = "new".into();
        c.owner_generation = "789".into();
        c.integration_spectra = Some("8000".into());
        c.boards[0].local_anchor_sample0 = "100".into();
        assert_eq!(k, Cache::key(&c, &f));
        c.routes[0].destination_port += 1;
        assert_ne!(k, Cache::key(&c, &f));
        c.routes[0].destination_port -= 1;
        f.insert(0, 1);
        assert_ne!(k, Cache::key(&c, &f));
        f.insert(0, 0);
        c.boards.reverse();
        assert_ne!(k, Cache::key(&c, &f));
    }
    #[test]
    fn reset_restores_every_cell_and_hides_stale_slots() {
        for format in 0..=2 {
            let ring = crate::net::Ring::allocate(64, format, true).unwrap();
            let pool = ring.pool.as_ref().unwrap();
            let _posted = pool.free.try_recv().unwrap();
            ring.producer.store(3, Ordering::Relaxed);
            ring.fft_overflow[2].store(12, Ordering::Relaxed);
            ring.reset_parked().unwrap();
            assert_eq!(ring.len(), 0);
            assert!(ring.header_at(0).is_none());
            assert_eq!(ring.fft_overflow[2].load(Ordering::Relaxed), 0);
            let ids = pool.free.try_iter().collect::<BTreeSet<_>>();
            assert_eq!(ids.len(), pool.packets);
        }
    }
    #[test]
    fn previous_session_cannot_poison_reorder_even_in_a_subslot() {
        let mut h = Header::new(0, 0, 0);
        h.independent.receive_session_id = 1;
        h.independent.time_mapping_id = 2;
        h.sync_generation = 3;
        h.sync_observation_tag = 4;
        let fence = Fence {
            session: 1,
            mapping: 2,
            sync: Some((3, 4)),
        };
        assert!(fence.accepts(&[h, h]));
        let mut stale = h;
        stale.independent.receive_session_id = 99;
        assert!(!fence.accepts(&[h, stale]));
        stale = h;
        stale.sync_generation = 1;
        assert!(!fence.accepts(&[stale, h]));
    }
    #[test]
    fn resource_operations_are_fenced_and_replayable() {
        let dir = root("resource-ops");
        let e = Engine::new(Config {
            data_root: dir.clone(),
            ..Default::default()
        })
        .unwrap();
        e.owner.lock().active = true;
        let req = json!({"operation_id":"busy"});
        assert_eq!(
            e.execute("resources/release", req.clone()).unwrap()["state"],
            "FAILED"
        );
        e.owner.lock().active = false;
        assert_eq!(
            e.execute("resources/release", req).unwrap()["state"],
            "FAILED"
        );
        assert_eq!(
            e.execute("resources/release", json!({"operation_id":"free"}))
                .unwrap()["state"],
            "DONE"
        );
        assert!(e
            .execute("resources/prepare", json!({"operation_id":"free"}))
            .is_err());
        fs::remove_dir_all(dir).unwrap();
    }
}
