//! Bounded datagram fragmentation and ordered reassembly. The control plane
//! supplies the manifest out of band before either endpoint starts.
use super::{encode_row, uuid_bytes, End, EndReason, Kind, Manifest, MAX_MESSAGE, MAX_METADATA};
use crate::observation::Row;
use anyhow::{bail, ensure, Context, Result};
use crossbeam_channel::{bounded, RecvTimeoutError, Sender, TrySendError};
use parking_lot::Mutex;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use socket2::{Domain, Protocol, Socket, Type};
use std::{
    collections::{BTreeMap, VecDeque},
    io,
    net::{SocketAddrV4, UdpSocket},
    sync::Arc,
    thread,
    time::{Duration, Instant},
};

mod repair;
pub use repair::Gap;
use repair::*;
const MAGIC: &[u8; 4] = b"XV02";
pub const HEADER_BYTES: usize = 104;

const REASSEMBLY_BYTES: usize = 2 * MAX_MESSAGE;
const HEARTBEAT: Duration = Duration::from_millis(500);
const SOCKET_BUFFER: usize = 16 * 1024 * 1024;

pub fn bind(address: SocketAddrV4) -> Result<UdpSocket> {
    let socket = Socket::new(Domain::IPV4, Type::DGRAM, Some(Protocol::UDP))?;
    socket.set_recv_buffer_size(SOCKET_BUFFER)?;
    socket.set_send_buffer_size(SOCKET_BUFFER)?;
    socket.bind(&address.into())?;
    Ok(socket.into())
}

#[derive(Clone)]
struct Key {
    stream: [u8; 16],
    manifest: [u8; 32],
    fragment: usize,
}

impl Key {
    fn new(m: &Manifest) -> Result<Self> {
        let mut manifest = [0; 32];
        hex::decode_to_slice(m.sha256()?, &mut manifest)?;
        Ok(Self {
            stream: uuid_bytes(&m.stream_id)?,
            manifest,
            fragment: m.fragment_bytes.into(),
        })
    }

    fn header(&self, kind: Kind, at: u64, bytes: &[u8]) -> [u8; HEADER_BYTES] {
        let mut h = [0; HEADER_BYTES];
        h[..4].copy_from_slice(MAGIC);
        h[4] = kind as u8;
        h[8..24].copy_from_slice(&self.stream);
        h[24..56].copy_from_slice(&self.manifest);
        h[56..64].copy_from_slice(&at.to_le_bytes());
        h[64..68].copy_from_slice(&(bytes.len() as u32).to_le_bytes());
        if kind != Kind::Heartbeat {
            h[72..104].copy_from_slice(&Sha256::digest(bytes));
        }
        h
    }
}

fn send_datagram(socket: &UdpSocket, packet: &[u8]) -> Result<()> {
    match socket.send(packet) {
        Ok(n) => ensure!(n == packet.len(), "short UDP datagram"),
        Err(e) if transient(&e) => {}
        Err(e) => return Err(e.into()),
    }
    Ok(())
}

enum Publish {
    Row(Arc<Row>),
    Omitted(Gap),
    Event(Value),
    End(EndReason),
}

#[derive(Default)]
struct TxState {
    state: &'static str,
    row_limit: usize,
    high_water: usize,
    omitted: u64,
    repairs: u64,
    expired: u64,
    cached: u64,
    pending: usize,
    oldest_ms: u64,
    rows: u64,
    end: u64,
    error: Option<String>,
}

/// The producer only enqueues shared rows. Send calls and serialization happen
/// on the outlet worker as soon as each message is available. The bounded
/// queue isolates slow destinations from the correlator without pacing UDP.
pub struct Publisher {
    tx: Sender<Publish>,
    state: Arc<Mutex<TxState>>,
}

impl Publisher {
    pub fn start(
        socket: UdpSocket,
        manifest: &Manifest,
        initial_events: Vec<Value>,
    ) -> Result<Self> {
        manifest.validate()?;
        let key = Key::new(manifest)?;
        let cells = manifest.cells();
        let (start, end) = manifest.window()?;
        socket.set_nonblocking(true)?;
        let budget = if manifest.recording() { 16u64 << 30 } else { 0 };
        let mut ledger = Ledger::new(budget)?;
        let (tx, rx) = bounded(1024);
        let state = Arc::new(Mutex::new(TxState {
            state: "SENDING",
            // A recording can absorb a short burst before serialization. Keep
            // the preview queue short, since stale preview work has low value.
            row_limit: if manifest.recording() {
                let n = manifest
                    .contract
                    .integration_spectra
                    .as_ref()
                    .unwrap()
                    .parse::<u64>()?;
                let per_second = 320_000_000u64.div_ceil(manifest.contract.spectrum_stride() * n);
                (per_second as usize)
                    .clamp(16, 128)
                    .min(((1 << 30) / manifest.row_bytes()).max(2))
            } else {
                (128 * 1024 * 1024 / manifest.row_bytes()).clamp(2, 16)
            },
            end: start,
            ..TxState::default()
        }));
        let shared = state.clone();
        thread::Builder::new()
            .name("visibility-tx".into())
            .spawn(move || {
                let run = || -> Result<()> {
                    let mut beat = Instant::now();
                    let mut sequence = 0u64;
                    let mut last = start;
                    let mut rows = 0u64;
                    let mut initial_events = initial_events.into_iter();
                    loop {
                        if shared.lock().error.is_some() {
                            return Ok(());
                        }
                        ledger.feedback(&socket, &key, &shared)?;
                        let message = if let Some(value) = initial_events.next() {
                            Publish::Event(value)
                        } else {
                            match rx.recv_timeout(Duration::from_millis(3)) {
                                Ok(message) => message,
                                Err(RecvTimeoutError::Timeout) => {
                                    if beat.elapsed() < HEARTBEAT {
                                        continue;
                                    }
                                    beat = Instant::now();
                                    send_datagram(
                                        &socket,
                                        &key.header(Kind::Heartbeat, sequence, &[]),
                                    )?;
                                    continue;
                                }
                                Err(RecvTimeoutError::Disconnected) => {
                                    Publish::End(EndReason::ReceiverFault)
                                }
                            }
                        };
                        let gap = if let Publish::Row(row) = &message {
                            Some(Gap::from_row(row))
                        } else {
                            None
                        };
                        let (kind, bytes) = match message {
                            Publish::Row(row) => {
                                ensure!(
                                    row.start == last && row.end <= end,
                                    "outlet product window is not contiguous"
                                );
                                last = row.end;
                                rows += 1;
                                (Kind::Row, encode_row(&row, cells)?)
                            }
                            Publish::Omitted(mut gap) => {
                                ensure!(
                                    gap.start == last && gap.end <= end,
                                    "invalid omitted window"
                                );
                                last = gap.end;
                                rows += 1;
                                gap.provenance["cause"] = json!("X outlet queue full");
                                (Kind::Gap, serde_json::to_vec(&gap)?)
                            }
                            Publish::Event(event) => (Kind::Event, serde_json::to_vec(&event)?),
                            Publish::End(reason) => {
                                ensure!(
                                    reason != EndReason::Completed || last == end,
                                    "completed without the declared last sample"
                                );
                                (
                                    Kind::End,
                                    serde_json::to_vec(&End {
                                        next_sample0: last.to_string(),
                                        rows: rows.to_string(),
                                        reason,
                                    })?,
                                )
                            }
                        };
                        ensure!(
                            bytes.len()
                                <= if kind == Kind::Row {
                                    MAX_MESSAGE
                                } else {
                                    MAX_METADATA
                                },
                            "visibility message exceeds wire size limit"
                        );
                        let header = key.header(kind, sequence, &bytes);
                        transmit(&socket, &key, header, &bytes, &[])?;
                        ledger.insert(kind, header, bytes, gap)?;
                        sequence += 1;
                        let mut state = shared.lock();
                        state.rows = rows;
                        state.end = last;
                        if kind == Kind::End {
                            drop(state);
                            let wait = Instant::now();
                            while !ledger.feedback(&socket, &key, &shared)? {
                                if beat.elapsed() >= Duration::from_millis(100) {
                                    send_datagram(
                                        &socket,
                                        &key.header(Kind::Heartbeat, sequence, &[]),
                                    )?;
                                    beat = Instant::now();
                                }
                                if Arc::strong_count(&shared) == 1
                                    && wait.elapsed() > Duration::from_secs(12)
                                {
                                    bail!("terminal not acknowledged")
                                }
                                if budget == 0 && wait.elapsed() > Duration::from_secs(2) {
                                    break;
                                }
                                thread::sleep(Duration::from_millis(3));
                            }
                            let mut state = shared.lock();
                            if state.error.is_none() {
                                state.state = "SENT";
                            }
                            return Ok(());
                        }
                    }
                };
                if let Err(error) = run() {
                    let mut state = shared.lock();
                    state.error.get_or_insert_with(|| format!("{error:#}"));
                    state.state = "FAILED";
                }
            })?;
        Ok(Self { tx, state })
    }

    fn enqueue(&self, message: Publish) {
        let mut state = self.state.lock();
        if state.state != "SENDING" {
            return;
        }
        if let Err(error) = self.tx.try_send(message) {
            state.state = "FAILED";
            state.error = Some(match error {
                TrySendError::Full(_) => "visibility send queue full".into(),
                TrySendError::Disconnected(_) => "visibility send worker disconnected".into(),
            });
        }
    }

    pub fn row(&self, row: Arc<Row>) {
        let depth = self.tx.len();
        let full = {
            let mut state = self.state.lock();
            state.high_water = state.high_water.max(depth);
            depth >= state.row_limit
        };
        if full {
            self.state.lock().omitted += 1;
            self.enqueue(Publish::Omitted(Gap::from_row(&row)));
        } else {
            self.enqueue(Publish::Row(row));
        }
    }

    pub fn event(&self, event: Value) {
        // JSON serialization stays on the outlet thread.
        self.enqueue(Publish::Event(event));
    }

    pub fn finish(&self, reason: EndReason) {
        self.enqueue(Publish::End(reason));
    }

    pub fn busy(&self) -> bool {
        self.state.lock().state == "SENDING"
    }

    pub fn status(&self) -> Value {
        let s = self.state.lock();
        json!({"transport":{"queue_peak":s.high_water,"row_limit":s.row_limit,"omitted":s.omitted.to_string(),"unacknowledged":s.pending,"cache_bytes":s.cached.to_string(),"oldest_ms":s.oldest_ms,"repair_fragments":s.repairs.to_string(),"gap_replies":s.expired.to_string()},"state":s.state,"rows_sent":s.rows.to_string(),"sent_through_sample0":s.end.to_string(),"error":s.error})
    }
}

#[derive(Clone, PartialEq, Eq)]
struct Identity {
    kind: Kind,
    size: usize,
    digest: [u8; 32],
}

struct PartialMessage {
    identity: Identity,
    bytes: Vec<u8>,
    fragments: Vec<bool>,
    missing: usize,
    discarded: Option<usize>,
    spool: Option<std::fs::File>,
    since: Instant,
}

pub struct Message {
    pub kind: Kind,
    pub bytes: Vec<u8>,
}

struct Reassembler {
    key: Key,
    row_bytes: usize,
    next: u64,
    highest: u64,
    allocated: usize,
    pending: BTreeMap<u64, PartialMessage>,
}

impl Reassembler {
    fn accept(&mut self, packet: &[u8]) -> Result<bool> {
        if packet.len() < HEADER_BYTES
            || &packet[..4] != MAGIC
            || packet[8..24] != self.key.stream
            || packet[24..56] != self.key.manifest
        {
            return Ok(false);
        }
        ensure!(packet[5..8] == [0; 3], "visibility reserved bits");
        let kind = Kind::try_from(packet[4])?;
        let sequence = u64::from_le_bytes(packet[56..64].try_into().unwrap());
        let size = u32::from_le_bytes(packet[64..68].try_into().unwrap()) as usize;
        let fragment = u32::from_le_bytes(packet[68..72].try_into().unwrap()) as usize;
        let data = &packet[HEADER_BYTES..];
        if kind == Kind::Heartbeat {
            ensure!(
                size == 0 && fragment == 0 && data.is_empty() && packet[72..104] == [0; 32],
                "invalid visibility heartbeat"
            );
            self.highest = self.highest.max(sequence);
            return Ok(true);
        }
        let valid_length = match kind {
            Kind::Row => (self.row_bytes..=self.row_bytes + MAX_METADATA).contains(&size),
            Kind::Event | Kind::Gap => (1..=MAX_METADATA).contains(&size),
            Kind::End => (1..=512).contains(&size),
            Kind::Heartbeat => unreachable!(),
        };
        ensure!(
            valid_length && size <= MAX_MESSAGE,
            "invalid visibility message size"
        );
        let fragments = size.div_ceil(self.key.fragment);
        ensure!(fragment < fragments, "invalid visibility fragment index");
        let start = fragment * self.key.fragment;
        ensure!(
            data.len() == (size - start).min(self.key.fragment),
            "invalid visibility fragment length"
        );
        let identity = Identity {
            kind,
            size,
            digest: packet[72..104].try_into().unwrap(),
        };
        if sequence < self.next {
            return Ok(true);
        }
        self.highest = self.highest.max(sequence.saturating_add(1));
        if sequence - self.next >= 4096
            || (self.pending.len() >= 256
                && sequence != self.next
                && !self.pending.contains_key(&sequence))
        {
            return Ok(true);
        }
        let mut discarded = None;
        if let Some(prior) = self.pending.get(&sequence) {
            if prior.spool.is_some() || prior.identity.kind == Kind::Gap && kind == Kind::Row {
                return Ok(true);
            }
            if kind == Kind::Gap && prior.identity.kind == Kind::Row {
                if prior.missing == 0 {
                    return Ok(true);
                }
                discarded = Some(prior.missing);
                self.allocated -= self.pending.remove(&sequence).unwrap().bytes.len();
            }
        }
        let current = match self.pending.entry(sequence) {
            std::collections::btree_map::Entry::Occupied(entry) => entry.into_mut(),
            std::collections::btree_map::Entry::Vacant(entry) => {
                if sequence != self.next && self.allocated + size > REASSEMBLY_BYTES - MAX_MESSAGE {
                    return Ok(true);
                }
                self.allocated += size;
                entry.insert(PartialMessage {
                    identity: identity.clone(),
                    bytes: vec![0; size],
                    fragments: vec![false; fragments],
                    missing: fragments,
                    discarded,
                    spool: None,
                    since: Instant::now(),
                })
            }
        };
        ensure!(
            identity == current.identity,
            "conflicting visibility message header"
        );
        let slot = &mut current.bytes[start..start + data.len()];
        if current.fragments[fragment] {
            ensure!(slot == data, "conflicting duplicate visibility fragment");
        } else {
            slot.copy_from_slice(data);
            current.fragments[fragment] = true;
            current.missing -= 1;
            if current.missing == 0 && sequence != self.next && self.allocated > 64 * 1024 * 1024 {
                use std::io::Write;
                let mut file = tempfile::tempfile()?;
                file.write_all(&current.bytes)?;
                self.allocated -= current.bytes.len();
                current.bytes = Vec::new();
                current.spool = Some(file);
            }
        }
        Ok(true)
    }

    fn pop(&mut self) -> Result<Option<Message>> {
        if !self.pending.get(&self.next).is_some_and(|p| p.missing == 0) {
            return Ok(None);
        }
        let mut p = self.pending.remove(&self.next).unwrap();
        self.allocated -= p.bytes.len();
        if let Some(mut file) = p.spool {
            use std::io::{Read, Seek};
            file.rewind()?;
            file.read_to_end(&mut p.bytes)?;
        }
        ensure!(
            Sha256::digest(&p.bytes)[..] == p.identity.digest,
            "visibility message SHA256 differs"
        );

        let kind = p.identity.kind;
        if kind == Kind::Gap {
            let mut gap: Gap = serde_json::from_slice(&p.bytes)?;
            gap.provenance["missing_fragments"] = json!(p.discarded);
            gap.provenance["wire_sequence"] = json!(self.next.to_string());
            p.bytes = serde_json::to_vec(&gap)?;
        }
        if kind == Kind::End {
            ensure!(
                self.pending.is_empty() && self.highest <= self.next + 1,
                "more messages after terminal sequence"
            );
        }
        self.next += 1;
        Ok(Some(Message {
            kind,
            bytes: p.bytes,
        }))
    }
}

pub struct Receiver {
    socket: UdpSocket,
    assembler: Reassembler,
    packet: Vec<u8>,
    last_packet: Instant,
    gap_since: Option<Instant>,

    recording: bool,
    retry: Option<Instant>,
    attempts: u32,
    pub requests: u64,
    pub recovered: u64,
    pub gaps: u64,
}

impl Receiver {
    pub fn new(socket: UdpSocket, manifest: &Manifest) -> Result<Self> {
        manifest.validate()?;
        let key = Key::new(manifest)?;
        socket.connect(manifest.source)?;
        socket.set_read_timeout(Some(Duration::from_millis(5)))?;
        Ok(Self {
            packet: vec![0; HEADER_BYTES + key.fragment + 1],
            socket,
            assembler: Reassembler {
                key,
                row_bytes: manifest.row_bytes(),
                next: 0,
                highest: 0,
                allocated: 0,
                pending: BTreeMap::new(),
            },
            last_packet: Instant::now(),
            gap_since: None,

            recording: manifest.recording(),
            retry: None,
            attempts: 0,
            requests: 0,
            recovered: 0,
            gaps: 0,
        })
    }

    /// A heartbeat only advances the sender frontier. It cannot hide a lost
    /// product, including an entirely missing first message or final marker.
    pub fn waiting(&self) -> bool {
        self.last_packet.elapsed() > Duration::from_secs(2)
    }
    pub fn poll(&mut self, _startup: Duration, _idle: Duration) -> Result<Option<Message>> {
        match self.assembler.pop() {
            Ok(Some(message)) => {
                if message.kind == Kind::Gap {
                    self.gaps += 1
                } else if self.attempts > 0 {
                    self.recovered += 1
                }
                self.retry = None;
                self.attempts = 0;
                if self.assembler.next >= self.assembler.highest {
                    self.gap_since = None;
                } else if let Some(p) = self.assembler.pending.get(&self.assembler.next) {
                    self.gap_since = Some(p.since);
                }
                let ack = control(&self.assembler.key, self.assembler.next, false, None);
                for _ in 0..if message.kind == Kind::End { 5 } else { 1 } {
                    send_datagram(&self.socket, &ack)?;
                }
                return Ok(Some(message));
            }
            Err(e) if e.to_string().contains("SHA256") => {
                self.retry = None;
            }
            Err(e) => return Err(e),
            _ => {}
        }
        match self.socket.recv(&mut self.packet) {
            Ok(n) => match self.assembler.accept(&self.packet[..n]) {
                Ok(true) => {
                    self.last_packet = Instant::now();
                }
                Err(e) if e.to_string().contains("conflicting") => {
                    let seq = u64::from_le_bytes(self.packet[56..64].try_into().unwrap());
                    if let Some(p) = self.assembler.pending.remove(&seq) {
                        self.assembler.allocated -= p.bytes.len();
                    }
                }
                Err(e) => return Err(e),
                _ => {}
            },
            Err(e) if transient(&e) => {}
            Err(e) => return Err(e).context("visibility receive"),
        }
        let a = &self.assembler;
        if a.highest > a.next {
            let partial = a.pending.get(&a.next);
            if partial.is_some_and(|p| p.missing == 0) {
                return Ok(None);
            }
            let since = self.gap_since.get_or_insert_with(|| {
                partial
                    .or_else(|| a.pending.first_key_value().map(|(_, v)| v))
                    .map_or_else(Instant::now, |p| p.since)
            });
            let delay = if self.recording { 20 } else { 250 };
            let retry = (20u64 << self.attempts.min(4)).min(250);
            if since.elapsed() >= Duration::from_millis(delay)
                && self
                    .retry
                    .is_none_or(|t| t.elapsed() >= Duration::from_millis(retry))
            {
                send_datagram(&self.socket, &control(&a.key, a.next, true, partial))?;
                self.requests += 1;
                self.attempts += 1;
                self.retry = Some(Instant::now());
            }
        }
        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_full_queue_and_a_disconnected_sender_report_distinct_failures() {
        for disconnected in [false, true] {
            let (tx, rx) = bounded(1);
            let publisher = Publisher {
                tx,
                state: Arc::new(Mutex::new(TxState {
                    state: "SENDING",
                    ..TxState::default()
                })),
            };
            publisher.event(Value::Null);
            assert!(publisher.busy());
            if disconnected {
                drop(rx);
            }
            publisher.event(Value::Null);
            let status = publisher.status();
            assert_eq!(status["state"], "FAILED");
            let expected = if disconnected {
                "visibility send worker disconnected"
            } else {
                "visibility send queue full"
            };
            assert_eq!(status["error"], expected);
            publisher.finish(EndReason::Stopped);
            assert_eq!(publisher.status(), status);
        }
    }

    #[test]
    fn cached_row_nack_sends_only_the_requested_fragment() {
        let key = fixture().key;
        let tx = bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let rx = bind("127.0.0.1:0".parse().unwrap()).unwrap();
        tx.connect(rx.local_addr().unwrap()).unwrap();
        rx.connect(tx.local_addr().unwrap()).unwrap();
        tx.set_read_timeout(Some(Duration::from_secs(1))).unwrap();
        rx.set_read_timeout(Some(Duration::from_secs(1))).unwrap();
        let mut ledger = Ledger::new(4096).unwrap();
        let bytes = vec![7; 1536];
        let header = key.header(Kind::Row, 0, &bytes);
        ledger.insert(Kind::Row, header, bytes, Some(Gap {
            start: 0, end: 1, dump: 0, provenance: json!({}),
        })).unwrap();
        let mut request = control(&key, 0, true, None);
        request.extend_from_slice(&1u32.to_le_bytes());
        let hash = Sha256::digest([&request[..72], &request[104..]].concat());
        request[72..104].copy_from_slice(&hash);
        rx.send(&request).unwrap();
        let state = Mutex::new(TxState::default());
        ledger.feedback(&tx, &key, &state).unwrap();
        assert_eq!(state.lock().repairs, 1);
        let mut buf = [0; 1024];
        assert_eq!(rx.recv(&mut buf).unwrap(), HEADER_BYTES + 512);
        assert_eq!(&buf[68..72], &1u32.to_le_bytes());
    }

    fn fixture() -> Reassembler {
        Reassembler {
            key: Key {
                stream: [5; 16],
                manifest: [6; 32],
                fragment: 512,
            },
            row_bytes: 28,
            next: 0,
            highest: 0,
            allocated: 0,
            pending: BTreeMap::new(),
        }
    }

    fn packets(key: &Key, kind: Kind, seq: u64, bytes: &[u8]) -> Vec<Vec<u8>> {
        let mut header = key.header(kind, seq, bytes);
        bytes
            .chunks(key.fragment)
            .enumerate()
            .map(|(i, chunk)| {
                header[68..72].copy_from_slice(&(i as u32).to_le_bytes());
                [header.as_slice(), chunk].concat()
            })
            .collect()
    }

    #[test]
    fn reordered_messages_and_identical_fragments_do_not_skip_the_first_sequence() {
        let mut rx = fixture();
        let data = vec![42; 1200];
        let first = packets(&rx.key, Kind::Event, 0, &data);
        let second = packets(&rx.key, Kind::End, 1, b"end");
        rx.accept(&second[0]).unwrap();
        rx.accept(&first[2]).unwrap();
        rx.accept(&first[2]).unwrap();
        rx.accept(&first[1]).unwrap();
        assert!(rx.pop().unwrap().is_none());
        rx.accept(&first[0]).unwrap();
        assert_eq!(rx.pop().unwrap().unwrap().bytes, data);
        assert_eq!(rx.pop().unwrap().unwrap().kind, Kind::End);
    }

    #[test]
    fn conflicting_duplicate_and_bad_complete_hash_are_rejected() {
        let mut rx = fixture();
        let mut fragments = packets(&rx.key, Kind::Event, 0, &vec![42; 800]);
        rx.accept(&fragments[1]).unwrap();
        fragments[1][HEADER_BYTES] ^= 1;
        assert!(rx
            .accept(&fragments[1])
            .unwrap_err()
            .to_string()
            .contains("conflicting duplicate"));
        let mut rx = fixture();
        for packet in &fragments {
            rx.accept(packet).unwrap();
        }
        assert!(rx.pop().err().unwrap().to_string().contains("SHA256"));
    }

    #[test]
    fn stale_stream_and_large_hole_cannot_poison_the_prefix() {
        let mut rx = fixture();
        let mut old = rx.key.header(Kind::Heartbeat, 100, &[]);
        old[8] ^= 1;
        assert!(!rx.accept(&old).unwrap());
        assert_eq!(rx.highest, 0);
        assert!(rx
            .accept(&rx.key.header(Kind::Heartbeat, 345, &[]))
            .unwrap());
        assert_eq!(rx.highest, 345);
        assert_eq!(rx.next, 0);
    }
    #[test]
    fn missing_whole_first_message_surfaces_even_with_live_heartbeats() {
        let source = bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let sink = bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let address = sink.local_addr().unwrap();
        sink.connect(source.local_addr().unwrap()).unwrap();
        sink.set_read_timeout(Some(Duration::from_millis(10)))
            .unwrap();
        let timing = Instant::now();
        let mut rx = Receiver {
            socket: sink,
            assembler: fixture(),
            packet: vec![0; 1500],
            last_packet: timing,
            gap_since: None,

            recording: true,
            retry: None,
            attempts: 0,
            requests: 0,
            recovered: 0,
            gaps: 0,
        };
        for _ in 0..100 {
            source
                .send_to(&rx.assembler.key.header(Kind::Heartbeat, 1, &[]), address)
                .unwrap();
            assert!(rx
                .poll(Duration::from_secs(1), Duration::from_millis(20))
                .unwrap()
                .is_none());
            if rx.requests > 0 {
                return;
            }
            thread::sleep(Duration::from_millis(2));
        }
        panic!("heartbeat masked a missing message");
    }
}
