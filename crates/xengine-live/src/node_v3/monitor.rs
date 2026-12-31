//! Lossy presentation only. No consumer owns a science ring lease. All work,
//! allocation, approval checks and serialization run on an idle-priority worker.
use super::*;
use std::sync::atomic::{AtomicU64, AtomicUsize};
use tokio::sync::oneshot;
use xengine_core::approvals::PacketApprovals;
use xengine_output::node_pipeline::ValidRun;

const QUEUED_PRODUCTS: usize = 1;
const POOL: usize = 1024;
const MAX_REPLY: usize = 4 * 1024 * 1024;
const LEASE: Duration = Duration::from_secs(3);
#[derive(Clone, Debug, Deserialize, PartialEq)]
#[serde(default, deny_unknown_fields)]
pub struct Selection {
    pub split_bins: Option<String>,
    pub slot: usize,
    pub reference: usize,
    pub targets: String,
    pub baselines: Option<String>,
    pub bin: Option<u32>,
    pub from: Option<u32>,
    pub to: Option<u32>,
    pub spectrum_target: Option<usize>,
    pub view: Option<String>,
    pub chart: Option<String>,
}
impl Default for Selection {
    fn default() -> Self {
        Self {
            split_bins: None,
            slot: 0,
            reference: 0,
            targets: "1".into(),
            baselines: None,
            bin: None,
            from: None,
            to: None,
            spectrum_target: None,
            view: None,
            chart: None,
        }
    }
}
impl Selection {
    fn baselines(&self, n: usize) -> Result<Option<Vec<[usize; 2]>>> {
        let Some(raw) = &self.baselines else { return Ok(None) };
        let pairs: Vec<[usize; 2]> = serde_json::from_str(raw)?;
        ensure!((1..=4).contains(&pairs.len()) && pairs.iter().flatten().all(|&i| i < n),
            "invalid waterfall baselines");
        Ok(Some(pairs))
    }
    fn targets(&self, n: usize) -> Result<Vec<usize>> {
        let targets = self
            .targets
            .split(',')
            .map(str::parse)
            .collect::<std::result::Result<Vec<usize>, _>>()?;
        ensure!(
            self.slot < 4
                && self.reference < n
                && !targets.is_empty()
                && targets.len() <= n
                && targets.iter().all(|i| *i < n),
            "invalid display selection for current input axis"
        );
        ensure!(targets.iter().copied().collect::<BTreeSet<_>>().len()==targets.len() && self.spectrum_target.is_none_or(|t|targets.contains(&t)),"duplicate targets or unselected spectrum target");
        Ok(targets)
    }
    fn bins(&self, c: &Contract) -> Vec<u32> {
        c.bins()
            .into_iter()
            .filter(|b| self.from.is_none_or(|f| *b >= f) && self.to.is_none_or(|t| *b <= t))
            .collect()
    }
}
struct Sample {
    h: Header,
    common: u64,
    window: u64,
    offset: usize,
    at: Instant,
    data: Box<[u8]>,
}
struct Request {
    selection: Selection,
    reply: oneshot::Sender<Result<Vec<u8>>>,
}
pub struct Display {
    rows: Sender<(Arc<Row>, Instant)>,
    requests: Sender<Request>,
    samples: Sender<Sample>,
    free: Receiver<Box<[u8]>>,
    enabled: Arc<AtomicBool>,
    pressure: AtomicBool,
    mask: Arc<AtomicU64>,
    dropped: Arc<AtomicU64>,
    dropped_packets: Arc<AtomicU64>,
    clients: Arc<AtomicUsize>,
    origin: Arc<AtomicU64>,
    approvals: Sender<PacketApprovals>,
    prior_approvals: Receiver<PacketApprovals>,
    stride: u64,
}
impl Display {
    pub fn start(c: Contract, approvals: PacketApprovals, config: &Config) -> Option<Arc<Self>> {
        let origin = Arc::new(AtomicU64::new(decimal(&c.start_sample0).ok()?));
        let grid = origin.clone();
        let (approval_tx, approval_rx) = bounded::<PacketApprovals>(1);
        let prior_approvals = approval_rx.clone();
        let stride = if c.sample_rate_hz == 320_000_000 {
            4096
        } else {
            8192
        };
        // A separate optional affinity; never move any science/IRQ thread.
        let reserved = config
            .rx_cpus
            .iter()
            .copied()
            .chain([config.gpu_cpu])
            .chain(config.prepare_cpu)
            .chain([config.writer_cpu])
            .collect::<BTreeSet<_>>();
        let (rows, rx) = bounded::<(Arc<Row>, Instant)>(QUEUED_PRODUCTS);
        let (requests, commands) = bounded::<Request>(4);
        let (samples, packets) = bounded::<Sample>(POOL);
        let (returned, free) = bounded(POOL);
        for _ in 0..POOL {
            returned.try_send(vec![0; 8192].into_boxed_slice()).ok()?;
        }
        let enabled = Arc::new(AtomicBool::new(false));
        let mask = Arc::new(AtomicU64::new(0));
        let dropped = Arc::new(AtomicU64::new(0));
        let dropped_packets = Arc::new(AtomicU64::new(0));
        let clients = Arc::new(AtomicUsize::new(0));
        let dp = dropped_packets.clone();
        let (en, ma, dr, cl) = (
            enabled.clone(),
            mask.clone(),
            dropped.clone(),
            clients.clone(),
        );
        thread::Builder::new().name("x-display".into()).spawn(move || {
            // SCHED_IDLE prevents display work preempting normal science tasks.
            let mut allowed=unsafe {std::mem::zeroed::<libc::cpu_set_t>()};
            if unsafe {libc::sched_getaffinity(0,std::mem::size_of_val(&allowed),&mut allowed)}!=0 {return;}
            for cpu in reserved {if cpu<libc::CPU_SETSIZE as usize {unsafe {libc::CPU_CLR(cpu,&mut allowed)};}}
            if unsafe {libc::CPU_COUNT(&allowed)}==0 || unsafe {libc::sched_setaffinity(0,std::mem::size_of_val(&allowed),&allowed)}!=0 {return;}
            let param=libc::sched_param {sched_priority:0};
            if unsafe {libc::sched_setscheduler(0,libc::SCHED_IDLE,&param)}!=0 {return;}
            let mut current:Option<(Arc<Row>,Instant)>=None;
            let mut leases:Vec<Option<(Selection,Instant)>>=vec![None;4];
            let mut fast:BTreeMap<u64,BTreeMap<(u16,u16,usize),Sample>>=BTreeMap::new();
            let mut approved=approvals;
            let mut cache:Vec<Option<(Selection,String,Vec<u8>)>>=vec![None;4];
            loop {
                if let Ok(next)=approval_rx.try_recv() {approved=next;}
                if let Ok(row)=rx.try_recv() { current=Some(row); }
                for _ in 0..128 {
                    let Ok(p)=packets.try_recv() else {break};
                    if approved.validate_packet(&p.h).is_err() || !p.h.correction_valid() {
                        returned.try_send(p.data).ok();continue;
                    }
                    let win=p.window;let key=(p.h.board_id,p.h.block_index,p.offset);
                    if let Some(old)=fast.entry(win).or_default().insert(key,p) {returned.try_send(old.data).ok();}
                    while fast.len()>2 {let (_,old)=fast.pop_first().unwrap();for (_,p) in old {returned.try_send(p.data).ok();}}
                }
                match commands.try_recv() {
                    Ok(r)=> {
                        let slot=r.selection.slot;
                        if let Err(e)=r.selection.targets(c.inputs.len()) {let _=r.reply.send(Err(e));continue;}
                        leases[slot]=Some((r.selection.clone(),Instant::now()));
                        // Publish a completed sample window, or the previous
                        // window once its deadline passed. Partial arrivals are
                        // not separate display products.
                        let expected=ma.load(Ordering::Relaxed).count_ones() as usize*c.assignments.iter().find(|a|a.node_id==c.node_id).map(|a|a.blocks.len()).unwrap_or(0)*8;
                        let selected_fast=fast.iter().next_back().filter(|(_,p)|p.len()>=expected && expected>0)
                            .or_else(||if fast.len()>1{fast.iter().next()}else{None})
                            .or_else(||fast.iter().next_back().filter(|(_,p)|p.values().map(|p|p.at).min().is_some_and(|at|at.elapsed()>=Duration::from_millis(34))));
                        let selected_fast = selected_fast.filter(|_| r.selection.view.as_deref() != Some("cluster"));
                        let fast_window=selected_fast.map(|(w,_)|*w);
                        // Include data generation in cache; age is supplied separately.
                        let key=format!("{}:{:?}:{}",current.as_ref().map(|(v,_)|v.start).unwrap_or(0),fast_window,selected_fast.map(|(_,p)|p.len()).unwrap_or(0));
                        let result=(|| -> Result<Vec<u8>> {
                            let age=current.as_ref().map(|(_,at)|at.elapsed().as_millis() as u64);
                            let cached=cache[slot].as_ref().filter(|(s,k,_)|s==&r.selection && k==&key).map(|(_,_,v)|v.clone());
                            let body=if let Some(v)=cached {v} else {
                                let science=current.as_ref().filter(|_| r.selection.view.as_deref() != Some("cluster_fast")).map(|(row,_)|science(&c,row,&r.selection)).transpose()?;
                                let preview=selected_fast.map(|(window,p)|preview(&c,*window,p,&r.selection,grid.load(Ordering::Relaxed),stride)).transpose()?;
                                let v=serde_json::to_vec(&json!({"schema":"xengine.monitor.frame.v1","catalog":catalog(&c),"science":science,"fast":preview}))?;
                                ensure!(v.len()<=MAX_REPLY,"display reply exceeds {} bytes",MAX_REPLY);
                                cache[slot]=Some((r.selection.clone(),key,v.clone()));v
                            };
                            let mut v:Value=serde_json::from_slice(&body)?;
                            v["science_age_ms"]=json!(age);
                            v["fast_age_ms"]=json!(selected_fast.and_then(|(_,p)|p.values().map(|p|p.at).max()).map(|t|t.elapsed().as_millis() as u64));v["dropped_products"]=json!(dr.load(Ordering::Relaxed).to_string());v["dropped_packets"]=json!(dp.load(Ordering::Relaxed).to_string());
                            v["active_clients"]=json!(cl.load(Ordering::Relaxed));
                            Ok(serde_json::to_vec(&v)?)
                        })();
                        let _=r.reply.send(result);
                    }
                    Err(crossbeam_channel::TryRecvError::Disconnected)=>break,
                    Err(_)=>(),
                }
                let mut board_mask=0u64;let mut active=0;
                for item in &mut leases {
                    if item.as_ref().is_some_and(|(_,at)|at.elapsed()>LEASE) {*item=None;}
                    if let Some((s,_))=item {
                        active+=1;
                        for id in std::iter::once(s.reference).chain(s.targets(c.inputs.len()).unwrap_or_default()) {
                            if let Some(b)=c.boards.iter().position(|b|b.board_id==c.inputs[id].board_id) {
                                // At most four boards in fast preview; every input still has the 100ms product.
                                if board_mask.count_ones()<4 || board_mask&(1u64<<b)!=0 {board_mask|=1u64<<b;}
                            }
                        }
                    }
                }
                cl.store(active,Ordering::Relaxed);ma.store(board_mask,Ordering::Relaxed);en.store(active>0,Ordering::Relaxed);
                if active==0 {
                    current=None;cache.iter_mut().for_each(|v|*v=None);
                    for (_,old) in std::mem::take(&mut fast) {for (_,p) in old {returned.try_send(p.data).ok();}}
                }
                thread::sleep(Duration::from_millis(1));
            }
            en.store(false,Ordering::Relaxed);
        }).ok()?;
        Some(Arc::new(Self {
            rows,
            requests,
            samples,
            free,
            enabled,
            pressure: AtomicBool::new(false),
            mask,
            dropped,
            dropped_packets,
            clients,
            origin,
            approvals: approval_tx,
            prior_approvals,
            stride,
        }))
    }
    pub fn bind(&self, origin: u64) {
        self.origin.store(origin, Ordering::Relaxed);
    }
    pub fn approve(&self, a: PacketApprovals) {
        let _ = self.prior_approvals.try_recv();
        let _ = self.approvals.try_send(a);
    }
    pub fn offer(&self, row: &Arc<Row>) {
        if !self.enabled.load(Ordering::Relaxed) {
            return;
        }
        // Share the completed row regardless of geometry. Only the current row
        // and one pending Arc can be retained by the display worker.
        if self.rows.try_send((row.clone(), Instant::now())).is_err() {
            self.dropped.fetch_add(1, Ordering::Relaxed);
        }
    }
    pub fn pressure(&self, high: bool) {
        self.pressure.store(high, Ordering::Relaxed);
    }
    pub fn wants_raw(&self, board_index: usize) -> bool {
        self.enabled.load(Ordering::Relaxed)
            && !self.pressure.load(Ordering::Relaxed)
            && self.mask.load(Ordering::Relaxed) & (1u64 << board_index) != 0
    }
    pub fn raw(&self, h: Header, payload: &[u8], common: u64, board_index: usize) {
        let origin = self.origin.load(Ordering::Relaxed);
        if !self.enabled.load(Ordering::Relaxed)
            || self.mask.load(Ordering::Relaxed) & (1u64 << board_index) == 0
            || common < origin
            || (common - origin) % self.stride != 0
        {
            return;
        }
        let index = (common - origin) / self.stride;
        let window = (u128::from(index) * u128::from(self.stride) * 30 / 320_000_000) as u64;
        let first =
            (u128::from(window) * 320_000_000).div_ceil(u128::from(self.stride) * 30) as u64;
        let offset = index.saturating_sub(first) as usize;
        if offset >= 8 || payload.len()*usize::from(h.time_count) != h.payload_bytes as usize {
            return;
        }
        let Ok(mut data) = self.free.try_recv() else {
            self.dropped_packets.fetch_add(1, Ordering::Relaxed);
            return;
        };
        if h.expand_iq(payload, &mut data).is_err() { return; }
        if let Err(e) = self.samples.try_send(Sample {
            h,
            common,
            window,
            offset,
            at: Instant::now(),
            data,
        }) {
            // Capacity equals the pool size, so Full cannot occur with exclusive ownership.
            drop(e);
            self.dropped_packets.fetch_add(1, Ordering::Relaxed);
        }
    }
    pub async fn snapshot(&self, s: Selection) -> Result<Vec<u8>> {
        let (reply, rx) = oneshot::channel();
        self.requests
            .try_send(Request {
                selection: s,
                reply,
            })
            .map_err(|_| anyhow!("display busy; retry later"))?;
        tokio::time::timeout(Duration::from_millis(250), rx)
            .await
            .context("display worker busy")??
    }
    pub fn stats(&self) -> Value {
        json!({"dropped_products":self.dropped.load(Ordering::Relaxed).to_string(),"dropped_packets":self.dropped_packets.load(Ordering::Relaxed).to_string(),"active_clients":self.clients.load(Ordering::Relaxed),"enabled":self.enabled.load(Ordering::Relaxed),"fast_suspended":self.pressure.load(Ordering::Relaxed),"policy":"lossy_no_backpressure","product_queue_capacity":QUEUED_PRODUCTS,"queued_products":self.rows.len()})
    }
}
pub async fn get_catalog(State(e): State<Arc<Engine>>) -> Json<Value> {
    let contract=e.owner.lock().contract.clone();
    Json(contract.as_ref().map(catalog).unwrap_or_else(|| json!({"inputs":[]})))
}
fn catalog(c: &Contract) -> Value {
    let bins = c.bins();
    json!({"node_id":c.node_id,"observation_id":c.observation_id,"receiver_session_id":c.science["receiver_session_id"],"environment_id":c.science["environment_id"],"context_hash":c.science["context_hash"],"hub_base_url":c.science["hub_base_url"],"sky_time":c.science["sky_time"],"raw_sample0_offsets":c.science["raw_sample0_offsets"],"measurement_point":"F_SPEC_output","source_session_id":c.science["source_session_id"],"data_origin":c.data_origin,"time_kind":c.time_kind,"inputs":c.inputs,"boards":c.boards.iter().map(|b|json!({"board_id":b.board_id,"core_version":b.core_version,"synchronization_id":b.synchronization_id,"local_anchor_sample0":b.local_anchor_sample0,"common_anchor_sample0":b.common_anchor_sample0})).collect::<Vec<_>>(),"raw_bins":bins,"sample_rate_hz":c.sample_rate_hz,"center_hz":c.center_hz,"frequency_status":"contract_coordinates_not_absolute_RF_qualified","visibility_definition":"Xi*conj(Xj)","phase_definition":"target_minus_reference","power_unit":"SPEC_output_squared","instrument":c.science["environment"]["instrument"],"array":c.science["environment"]["array"],"band_hz":c.science["environment"]["band_hz"],"observation_geometry":super::initial_observation_geometry(c),"base_dump_ms":if c.integration_spectra.is_none(){json!(100)}else{Value::Null},"integration_spectra":c.integration_spectra,"render_hz":30,"fast_window_spectra":8})
}
fn pair(n: usize, a: usize, b: usize) -> usize {
    let (a, b) = (a.min(b), a.max(b));
    a * n - a * a.saturating_sub(1) / 2 + b - a
}
fn mean(row: &Row, k: usize, reverse: bool) -> Option<[f64; 2]> {
    let n = row.count[k];
    (n > 0).then(|| {
        [
            row.sum[2 * k] as f64 / n as f64,
            if reverse { -1. } else { 1. } * row.sum[2 * k + 1] as f64 / n as f64,
        ]
    })
}
fn same_support(runs: &[ValidRun], block: u16, a: usize, b: usize) -> bool {
    let selected = runs.iter().filter(|r| r.block == block).collect::<Vec<_>>();
    !selected.is_empty()
        && selected.iter().all(|r| {
            r.valid_inputs.get(a) == r.valid_inputs.get(b) && r.valid_inputs.get(a).is_some()
        })
}
fn science(c: &Contract, row: &Row, s: &Selection) -> Result<Value> {
    let all = c.bins();
    let selected = s.bins(c);
    ensure!(!selected.is_empty(), "no owned bins in range");
    let targets = s.targets(c.inputs.len())?;
    let n = c.inputs.len();
    let pairs = n * (n + 1) / 2;
    let focus = s.bin.unwrap_or(selected[0]);
    let fi = all
        .iter()
        .position(|b| *b == focus)
        .context("focus bin not owned")?;
    let runs: Vec<ValidRun> = serde_json::from_value(row.provenance["valid_runs"].clone())?;
    let mut matrix = Vec::with_capacity(pairs);
    for i in 0..n {
        for j in i..n {
            let k = fi * pairs + pair(n, i, j);
            let z = mean(row, k, false);
            let ai = fi * pairs + pair(n, i, i);
            let aj = fi * pairs + pair(n, j, j);
            let coherence = if same_support(&runs, (focus / 256) as u16, i, j)
                && row.count[k] == row.count[ai]
                && row.count[k] == row.count[aj]
            {
                z.and_then(|z| {
                    let p = mean(row, ai, false)?[0] * mean(row, aj, false)?[0];
                    (p > 0.).then(|| z[0].hypot(z[1]) / p.sqrt())
                })
            } else {
                None
            };
            matrix.push(json!({"i":i,"j":j,"mean":z,"coherence":coherence,"count":row.count[k].to_string(),"flags":row.flags[k]}));
        }
    }
    let mut bins = Vec::new();
    // The cluster requests one baseline at native resolution. Avoid serializing
    // the full inputs × bins auto-power cube for every preview tick.
    let cluster = s.view.as_deref() == Some("cluster");
    let need_autos = s.chart.as_deref() == Some("autos") || (s.view.is_none() && s.chart.is_none());
    let mut autos = vec![Vec::<Option<f64>>::new(); if need_autos && !cluster { n } else { 0 }];
    let spectrum_targets = s.baselines(n)?.unwrap_or_else(|| {
        s.spectrum_target.map(|t| vec![t]).unwrap_or_else(|| targets.clone())
            .into_iter().map(|t| [s.reference, t]).collect()
    });
    let mut traces = spectrum_targets
        .iter()
        .map(|[r,t]| json!({"reference":r,"target":t,"real":[],"imag":[],"count":[],"flags":[]}))
        .collect::<Vec<_>>();
    ensure!(!cluster || spectrum_targets.len() == 1, "one cluster baseline required");
    let index: BTreeMap<_,_> = all.iter().copied().enumerate().map(|(i,b)|(b,i)).collect();
    // Never average across a frequency gap or a SPEC block boundary.
    let isolated=s.split_bins.as_deref().unwrap_or_default().split(',').filter_map(|x|x.parse::<u32>().ok()).collect::<std::collections::BTreeSet<_>>();
    for chunk in selected.chunk_by(|a, b| *b == *a + 1 && a / 256 == b / 256 && !isolated.contains(a) && !isolated.contains(b)) {
        let width = 1;
        for group in chunk.chunks(width) {
            bins.push(group[group.len() / 2]);
            let indices = group
                .iter()
                .map(|b| index[b])
                .collect::<Vec<_>>();
            for (i, values) in autos.iter_mut().enumerate() {
                let (mut sum, mut count) = (0i128, 0u128);
                for &bi in &indices {
                    let k = bi * pairs + pair(n, i, i);
                    sum += i128::from(row.sum[2 * k]);
                    count += u128::from(row.count[k]);
                }
                values.push(
                    (count > 0 && sum > 0).then(|| 10. * (sum as f64 / count as f64).log10()),
                );
            }
            for (trace, &[reference, target]) in traces.iter_mut().zip(&spectrum_targets) {
                let (mut re, mut im, mut count, mut flags) = (0i128, 0i128, 0u128, 0u32);
                for &bi in &indices {
                    let k = bi * pairs + pair(n, target, reference);
                    re += i128::from(row.sum[2 * k]);
                    im += i128::from(row.sum[2 * k + 1]);
                    count += u128::from(row.count[k]);
                    flags |= row.flags[k];
                }
                let sign = if target > reference { -1. } else { 1. };
                trace["real"]
                    .as_array_mut()
                    .unwrap()
                    .push(json!((count > 0).then(|| re as f64 / count as f64)));
                trace["imag"]
                    .as_array_mut()
                    .unwrap()
                    .push(json!((count > 0).then(|| sign * im as f64 / count as f64)));
                trace["count"]
                    .as_array_mut()
                    .unwrap()
                    .push(json!(count.to_string()));
                trace["flags"].as_array_mut().unwrap().push(json!(flags));
            }
        }
    }
    Ok(
        json!({"sequence":row.dump_index.to_string(),"integration_spectra":row.provenance["integration_spectra"],"integration_revision":row.provenance["integration_revision"],"duration_ms":(row.end-row.start) as f64/320000.,"start_sample0":row.start.to_string(),"end_sample0":row.end.to_string(),"expected_spectra":row.provenance["expected_spectra"],"reference":s.reference,"targets":targets,"focus_bin":focus,"bins":bins,"auto_db":autos,"traces":traces,"matrix":matrix,"contexts":stringify_u64(row.provenance.clone())}),
    )
}
// Preserve every integer in packet/model identities through JavaScript.
fn stringify_u64(v: Value) -> Value {
    match v {
        Value::Number(n) if n.is_u64() => json!(n.as_u64().unwrap().to_string()),
        Value::Array(a) => Value::Array(a.into_iter().map(stringify_u64).collect()),
        Value::Object(o) => {
            Value::Object(o.into_iter().map(|(k, v)| (k, stringify_u64(v))).collect())
        }
        v => v,
    }
}
fn preview(
    c: &Contract,
    window: u64,
    packets: &BTreeMap<(u16, u16, usize), Sample>,
    s: &Selection,
    origin: u64,
    stride: u64,
) -> Result<Value> {
    let targets = s.targets(c.inputs.len())?;
    let selected = s.bins(c);
    let decimation = selected.len().div_ceil(512).max(1);
    let bins = selected.into_iter().step_by(decimation).collect::<Vec<_>>();
    let focus = s.bin.unwrap_or_else(|| bins.first().copied().unwrap_or(0));
    let ids = std::iter::once(s.reference)
        .chain(targets.iter().copied().filter(|_|s.view.is_none()))
        .collect::<BTreeSet<_>>();
    let iq = |input: usize, bin: u32, t: usize| -> Option<(f64, f64, &Sample)> {
        let i = &c.inputs[input];
        let p = packets.get(&(i.board_id, (bin / 256) as u16, t))?;
        let first = packets.get(&(i.board_id, (bin / 256) as u16, 0))?;
        if first.h.correction_identity() != p.h.correction_identity()
            || first.h.payload_format != p.h.payload_format
            || first.h.scale_id != p.h.scale_id
            || first.h.scale_mode != p.h.scale_mode
            || first.h.fft_shift != p.h.fft_shift
        {
            return None;
        }
        let offset = (bin as usize % 256 * 8 + i.board_input as usize) * 4;
        Some((
            i16::from_le_bytes([p.data[offset], p.data[offset + 1]]) as f64,
            i16::from_le_bytes([p.data[offset + 2], p.data[offset + 3]]) as f64,
            p,
        ))
    };
    let mut power = Vec::new();
    let mut phases = Vec::new();
    let mut counts = Vec::new();
    for &id in &ids {
        let mut spectrum = Vec::new();
        for &bin in &bins {
            let mut sum = 0.;
            let mut n = 0;
            for t in 0..8 {
                if let Some((re, im, _)) = iq(id, bin, t) {
                    sum += re * re + im * im;
                    n += 1;
                }
            }
            spectrum.push((n > 0 && sum > 0.).then(|| 10. * (sum / n as f64).log10()));
        }
        power.push(json!({"input":id,"db":spectrum}));
    }
    for &target in &targets {
        let (mut re, mut im, mut pa, mut pb, mut n) = (0., 0., 0., 0., 0);
        for t in 0..8 {
            if let (Some((ar, ai, a)), Some((br, bi, b))) =
                (iq(target, focus, t), iq(s.reference, focus, t))
            {
                // A model/output-scale change within the short window splits it.
                if a.common != b.common {
                    continue;
                }
                let homogeneous = |p: &Sample| {
                    packets
                        .get(&(p.h.board_id, p.h.block_index, 0))
                        .is_some_and(|first| {
                            first.h.correction_identity() == p.h.correction_identity()
                                && first.h.payload_format == p.h.payload_format
                                && first.h.scale_id == p.h.scale_id
                                && first.h.scale_mode == p.h.scale_mode
                                && first.h.fft_shift == p.h.fft_shift
                        })
                };
                if !homogeneous(a) || !homogeneous(b) {
                    continue;
                }
                re += ar * br + ai * bi;
                im += ai * br - ar * bi;
                pa += ar * ar + ai * ai;
                pb += br * br + bi * bi;
                n += 1;
            }
        }
        phases.push(json!({"target":target,"mean":(n>0).then(||[re/n as f64,im/n as f64]),"coherence":(n>=2 && pa*pb>0.).then(||re.hypot(im)/(pa*pb).sqrt()),"count":n}));
        counts.push(n);
    }
    let first = (u128::from(window) * 320_000_000).div_ceil(u128::from(stride) * 30) as u64;
    let start = origin
        .checked_add(first.checked_mul(stride).context("preview time overflow")?)
        .context("preview time overflow")?;
    let end = start
        .checked_add(8 * stride)
        .context("preview time overflow")?;
    Ok(
        json!({"received_packets":packets.len(),"reference":s.reference,"sequence":window.to_string(),"start_sample0":start.to_string(),"end_sample0":end.to_string(),"focus_bin":focus,"bins":bins,"power":power,"phases":phases,"window_spectra":8,"frequency_decimation":decimation,"scope":"sampled_SPEC_quicklook_not_science_integration","contexts":packets.values().filter(|p|p.offset==0).map(|p|stringify_u64(json!({"board_id":p.h.board_id,"block":p.h.block_index,"identity":p.h.correction_identity(),"payload_format":p.h.payload_format,"shift_bits":p.h.shift_bits(),"quant_clip_mask":p.h.quant_clip_mask,"scale_id":p.h.scale_id,"scale_mode":p.h.scale_mode,"fft_shift":p.h.fft_shift,"packet_correction_flags":p.h.correction_flags,"spec_status_flags":p.h.spec_status_flags}))).collect::<Vec<_>>()}),
    )
}

pub async fn snapshot(
    State(e): State<Arc<Engine>>,
    Query(s): Query<Selection>,
) -> axum::response::Response {
    use axum::{http::header, response::IntoResponse};
    let display = e.view.try_lock().and_then(|v| {
        if v.state == "RECEIVING" {
            v.display.clone()
        } else {
            None
        }
    });
    let Some(display) = display else {
        return (StatusCode::SERVICE_UNAVAILABLE, "no live display producer").into_response();
    };
    match display.snapshot(s).await {
        Ok(bytes) => (
            [
                (header::CONTENT_TYPE, "application/json"),
                (header::CACHE_CONTROL, "no-store"),
            ],
            bytes,
        )
            .into_response(),
        Err(err) => (StatusCode::SERVICE_UNAVAILABLE, err.to_string()).into_response(),
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn triangular_index() {
        for n in 1..257 {
            let mut k = 0;
            for a in 0..n {
                for b in a..n {
                    assert_eq!(pair(n, a, b), k);
                    assert_eq!(pair(n, b, a), k);
                    k += 1;
                }
            }
        }
    }
    #[test]
    fn missing_and_conjugation() {
        let r = Row {
            start: 0,
            end: 1,
            dump_index: 0,
            sum: vec![6, 8, 0, 0],
            count: vec![2, 0],
            flags: vec![0, 1],
            provenance: json!({}),
        };
        assert_eq!(mean(&r, 0, false), Some([3., 4.]));
        assert_eq!(mean(&r, 0, true), Some([3., -4.]));
        assert_eq!(mean(&r, 1, false), None);
    }
    #[test]
    fn identity_is_lossless() {
        assert_eq!(
            stringify_u64(json!({"x":u64::MAX}))["x"],
            u64::MAX.to_string()
        );
    }
    #[test]
    fn selection_limits() {
        assert!(Selection {
            slot: 4,
            ..Selection::default()
        }
        .targets(16)
        .is_err());
        assert!(Selection {
            targets: "1,2,3,4,5".into(),
            ..Selection::default()
        }
        .targets(16)
        .is_ok());
        assert!(Selection {targets:(0..16).map(|i|i.to_string()).collect::<Vec<_>>().join(","),spectrum_target:Some(8),..Selection::default()}.targets(16).is_ok());
        assert!(Selection {targets:"1,1".into(),..Selection::default()}.targets(16).is_err());
        assert!(Selection {baselines:Some("[[0,8],[9,10]]".into()),..Selection::default()}.baselines(16).is_ok());
        assert!(Selection {baselines:Some("[[0,16]]".into()),..Selection::default()}.baselines(16).is_err());
        assert!(Selection {targets:"16".into(),..Selection::default()}.targets(16).is_err());
    }
    #[test]
    fn science_products_preserve_counts_support_and_phase_sign() {
        let (c, _) = super::super::tests::fixture(1, 1, 0, false);
        let bins = c.bins();
        let n = c.inputs.len();
        let pairs = c.pairs().len();
        let mut row = Row {
            start: 3416,
            end: 32003416,
            dump_index: 0,
            sum: vec![0; bins.len() * pairs * 2],
            count: vec![10; bins.len() * pairs],
            flags: vec![0; bins.len() * pairs],
            provenance: json!({"expected_spectra":10,"valid_runs":[]}),
        };
        for bi in 0..bins.len() {
            for i in 0..n {
                let k = bi * pairs + pair(n, i, i);
                row.sum[2 * k] = 10;
            }
            let k = bi * pairs + pair(n, 0, 1);
            row.sum[2 * k + 1] = -10;
        }
        let runs = c
            .selected_blocks
            .iter()
            .map(|b| ValidRun {
                first_sample0: "3416".into(),
                spectra: 10,
                block: *b,
                valid_inputs: vec![1; n],
                flags: vec![0; n],
                contexts: vec![],
                output_scales: vec![],
                packet_correction_flags: vec![],
            })
            .collect::<Vec<_>>();
        row.provenance["valid_runs"] = json!(runs);
        let selection = Selection {
            bin: Some(0),
            ..Selection::default()
        };
        let result = science(&c, &row, &selection).unwrap();
        let cluster = Selection {
            view: Some("cluster".into()),
            spectrum_target: Some(1),
            targets: "1".into(),
            ..selection.clone()
        };
        let native = science(&c, &row, &cluster).unwrap();
        assert_eq!(native["bins"], json!(bins));
        assert_eq!(native["auto_db"], json!([]));
        assert_eq!(native["traces"][0]["count"].as_array().unwrap().len(), bins.len());
        assert_eq!(result["bins"], json!(bins));
        let cell = &result["matrix"][pair(n, 0, 1)];
        assert_eq!(cell["coherence"], 1.0);
        assert_eq!(cell["count"], "10");
        assert_eq!(result["traces"][0]["imag"][0], 1.0);
        let multi = Selection {
            baselines: Some("[[0,1],[1,0],[2,1]]".into()),
            ..selection.clone()
        };
        let mixed = science(&c, &row, &multi).unwrap();
        let traces = &mixed["traces"];
        assert_eq!(traces[0]["imag"][0], 1.0);
        assert_eq!(traces[1]["imag"][0], -1.0);
        assert_eq!(traces[2]["reference"], 2);
        assert_eq!(traces[2]["imag"][0], 0.0);
        // Same counts alone are insufficient when the accepted times differ.
        row.provenance["valid_runs"][0]["valid_inputs"][1] = json!(0);
        let result = science(&c, &row, &selection).unwrap();
        assert!(result["matrix"][pair(n, 0, 1)]["coherence"].is_null());
        let bi = bins.iter().position(|b| *b == 0).unwrap();
        row.count[bi * pairs + pair(n, 0, 1)] = 0;
        assert!(science(&c, &row, &selection).unwrap()["matrix"][pair(n, 0, 1)]["mean"].is_null());
    }
    #[test]
    fn sampled_iq_uses_common_time_and_multiple_spectra() {
        let (c, a) = super::super::tests::fixture(2, 1, 0, false);
        let mut packets = BTreeMap::new();
        for t in 0..8 {
            for board in 0..2 {
                let p = super::super::tests::packet(&c, &a[board], 0, 3416 + t as u64 * 4096);
                let (h, payload) = Header::decode_datagram(&p.bytes).unwrap();
                let mut data = payload.to_vec().into_boxed_slice();
                for bin in 0..256 {
                    let at = bin * 32;
                    data[at..at + 2]
                        .copy_from_slice(&(if board == 0 { 10i16 } else { 0i16 }).to_le_bytes());
                    data[at + 2..at + 4]
                        .copy_from_slice(&(if board == 0 { 0i16 } else { 10i16 }).to_le_bytes());
                }
                packets.insert(
                    (board as u16, 0, t),
                    Sample {
                        h,
                        common: 3416 + t as u64 * 4096,
                        window: 0,
                        offset: t,
                        at: Instant::now(),
                        data,
                    },
                );
            }
        }
        let selection = Selection {
            targets: "8".into(),
            bin: Some(0),
            ..Selection::default()
        };
        let result = preview(&c, 0, &packets, &selection, 3416, 4096).unwrap();
        assert_eq!(result["phases"][0]["mean"], json!([0., 100.]));
        assert_eq!(result["phases"][0]["coherence"], 1.0);
        assert_eq!(result["phases"][0]["count"], 8);
        for ((board, _, _), p) in &mut packets {
            if *board == 1 {
                p.common += 4096;
            }
        }
        let result = preview(&c, 0, &packets, &selection, 3416, 4096).unwrap();
        assert!(result["phases"][0]["mean"].is_null());
    }
    #[test]
    fn stalled_display_never_waits_or_exceeds_packet_pool() {
        let (rows, rx) = bounded(1);
        let (requests, _) = bounded(4);
        let (samples, packets) = bounded(2);
        let (returned, free) = bounded(2);
        for _ in 0..2 {
            returned.try_send(vec![0; 8192].into_boxed_slice()).unwrap();
        }
        let display = Display {
            rows,
            requests,
            samples,
            free,
            enabled: Arc::new(AtomicBool::new(true)),
            pressure: AtomicBool::new(false),
            mask: Arc::new(AtomicU64::new(1)),
            dropped: Arc::new(AtomicU64::new(0)),
            dropped_packets: Arc::new(AtomicU64::new(0)),
            clients: Arc::new(AtomicUsize::new(1)),
            origin: Arc::new(AtomicU64::new(0)),
            approvals: bounded(1).0,
            prior_approvals: bounded(1).1,
            stride: 4096,
        };
        let row = Arc::new(Row {
            start: 0,
            end: 32000000,
            dump_index: 0,
            sum: vec![1, 0],
            count: vec![1],
            flags: vec![0],
            provenance: json!({}),
        });
        let data = vec![0; 8192];
        let h = Header::new(0, 0, 0);
        for _ in 0..10000 {
            display.offer(&row);
            display.raw(h, &data, 0, 0);
        }
        assert_eq!(rx.len(), 1);
        assert_eq!(packets.len(), 2);
        assert_eq!(Arc::strong_count(&row), 2);
        assert_eq!(display.dropped.load(Ordering::Relaxed), 9999);
        assert_eq!(display.dropped_packets.load(Ordering::Relaxed), 9998);
        display.pressure(true);
        assert!(!display.wants_raw(0));
    }
    #[tokio::test]
    async fn worker_uses_bound_grid_and_does_not_require_owner_lock() {
        let (mut c, a) = super::super::tests::fixture(1, 1, 0, false);
        c.start_sample0 = "0".into();
        let display = Display::start(
            c.clone(),
            PacketApprovals::new(&c, &a).unwrap(),
            &Config::default(),
        )
        .unwrap();
        display.bind(3416);
        let selection = Selection {
            bin: Some(0),
            ..Selection::default()
        };
        display.snapshot(selection.clone()).await.unwrap();
        for _ in 0..100 {
            if display.wants_raw(0) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        assert!(display.wants_raw(0));
        for t in 0..8 {
            let common = 3416 + t * 4096;
            let p = super::super::tests::packet(&c, &a[0], 0, common);
            let (h, payload) = Header::decode_datagram(&p.bytes).unwrap();
            display.raw(h, payload, common, 0);
        }
        let cells = c.bins().len() * c.pairs().len();
        let row = Arc::new(Row {
            start: 3416,
            end: 32003416,
            dump_index: 0,
            sum: vec![0; cells * 2],
            count: vec![1; cells],
            flags: vec![0; cells],
            provenance: json!({"expected_spectra":1,"valid_runs":[]}),
        });
        display.offer(&row);
        let mut found = false;
        for _ in 0..100 {
            let value: Value =
                serde_json::from_slice(&display.snapshot(selection.clone()).await.unwrap())
                    .unwrap();
            if value["fast"]["phases"][0]["count"] == 8
                && value["science"]["start_sample0"] == "3416"
            {
                assert_eq!(value["fast"]["start_sample0"], "3416");
                found = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        assert!(found, "worker did not publish bound-grid samples");
    }
    #[tokio::test]
    async fn full_band_single_node_shares_large_row_and_projects_one_baseline() {
        let (mut c, approvals) = super::super::tests::fixture(4, 1, 0, false);
        c.selected_blocks = (0..16).collect();
        c.assignments[0].blocks = c.selected_blocks.clone();
        let cells = c.bins().len() * c.pairs().len();
        assert_eq!(cells, 4096 * 528);
        let display = Display::start(
            c.clone(),
            PacketApprovals::new(&c, &approvals).unwrap(),
            &Config::default(),
        ).unwrap();
        let selection = Selection {
            view: Some("cluster".into()),
            targets: "1".into(),
            spectrum_target: Some(1),
            ..Selection::default()
        };
        display.snapshot(selection.clone()).await.unwrap();
        for _ in 0..100 {
            if display.enabled.load(Ordering::Acquire) { break; }
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        let row = Arc::new(Row {
            start: 3416, end: 32771416, dump_index: 0,
            sum: vec![0; cells * 2], count: vec![8000; cells], flags: vec![0; cells],
            provenance: json!({"expected_spectra":8000,"valid_runs":[]}),
        });
        display.offer(&row);
        assert_eq!(display.dropped.load(Ordering::Relaxed), 0);
        for _ in 0..50 {
            let bytes = display.snapshot(selection.clone()).await.unwrap();
            let frame: Value = serde_json::from_slice(&bytes).unwrap();
            if frame["science"].is_null() { continue; }
            assert_eq!(frame["science"]["bins"], json!(c.bins()));
            assert_eq!(frame["science"]["traces"][0]["real"].as_array().unwrap().len(), 4096);
            assert_eq!(Arc::strong_count(&row), 2);
            return;
        }
        panic!("full-band display row was not published");
    }

    #[test]
    fn catalog_includes_array_and_observation_geometry() {
        let (mut c, _) = super::super::tests::fixture(1, 1, 0, false);
        c.science["environment"] = json!({
            "array": {
                "origin": {"longitude_deg": 116.0, "latitude_deg": 40.0, "height_m": 50.0},
                "reference_antenna": "A0",
                "antennas": [{"id": "A0", "enu_m": [0.0, 0.0, 0.0]}]
            },
            "band_hz": [180_000_000.0, 220_000_000.0]
        });
        c.science["model"] = json!({
            "target": {"frame": "icrs", "ra_deg": 180.0, "dec_deg": 30.0},
            "compensation": "tracking"
        });
        let cat = catalog(&c);
        assert_eq!(cat["array"]["reference_antenna"], "A0");
        assert_eq!(cat["observation_geometry"]["receiver"]["compensation"], "tracking");
        assert_eq!(cat["band_hz"][0], 180_000_000.0);
    }
}
