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

const MAGIC: &[u8; 4] = b"XV01";
pub const HEADER_BYTES: usize = 104;
const MESSAGE_WINDOW: u64 = 16;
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
    ensure!(socket.send(packet)? == packet.len(), "short UDP datagram");
    Ok(())
}

enum Publish {
    Row(Arc<Row>),
    Event(Value),
    End(EndReason),
}

#[derive(Default)]
struct TxState {
    state: &'static str,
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
        socket.set_write_timeout(Some(Duration::from_millis(250)))?;
        let (tx, rx) = bounded((128 * 1024 * 1024 / manifest.row_bytes()).clamp(2, 16));
        let state = Arc::new(Mutex::new(TxState {
            state: "SENDING",
            end: start,
            ..TxState::default()
        }));
        let shared = state.clone();
        thread::Builder::new()
            .name("visibility-tx".into())
            .spawn(move || {
                let run = || -> Result<()> {
                    let mut packet = Vec::with_capacity(HEADER_BYTES + key.fragment);
                    let mut sequence = 0u64;
                    let mut last = start;
                    let mut rows = 0u64;
                    let mut initial_events = initial_events.into_iter();
                    loop {
                        if shared.lock().error.is_some() {
                            return Ok(());
                        }
                        let message = if let Some(value) = initial_events.next() {
                            Publish::Event(value)
                        } else {
                            match rx.recv_timeout(HEARTBEAT) {
                                Ok(message) => message,
                                Err(RecvTimeoutError::Timeout) => {
                                    send_datagram(
                                        &socket,
                                        &key.header(Kind::Heartbeat, sequence, &[]),
                                    )?;
                                    continue;
                                }
                                Err(RecvTimeoutError::Disconnected) => {
                                    bail!("X stopped before sending the terminal message")
                                }
                            }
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
                        let mut header = key.header(kind, sequence, &bytes);
                        for (ix, chunk) in bytes.chunks(key.fragment).enumerate() {
                            header[68..72].copy_from_slice(&(ix as u32).to_le_bytes());
                            packet.clear();
                            packet.extend_from_slice(&header);
                            packet.extend_from_slice(chunk);
                            send_datagram(&socket, &packet)?;
                        }
                        sequence += 1;
                        let mut state = shared.lock();
                        state.rows = rows;
                        state.end = last;
                        if kind == Kind::End {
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
        self.enqueue(Publish::Row(row));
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
        json!({"state":s.state,"rows_sent":s.rows.to_string(),"sent_through_sample0":s.end.to_string(),"error":s.error})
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
    recent: VecDeque<(u64, Identity)>,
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
        ensure!(
            sequence < self.next.saturating_add(MESSAGE_WINDOW),
            "visibility reorder window exceeded"
        );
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
            Kind::Event => (1..=MAX_METADATA).contains(&size),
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
            if let Some((_, prior)) = self.recent.iter().find(|(ix, _)| *ix == sequence) {
                ensure!(
                    *prior == identity,
                    "conflicting duplicate visibility message"
                );
            }
            return Ok(true);
        }
        let current = match self.pending.entry(sequence) {
            std::collections::btree_map::Entry::Occupied(entry) => entry.into_mut(),
            std::collections::btree_map::Entry::Vacant(entry) => {
                ensure!(
                    self.allocated + size <= REASSEMBLY_BYTES,
                    "visibility reassembly memory budget exceeded"
                );
                self.allocated += size;
                entry.insert(PartialMessage {
                    identity: identity.clone(),
                    bytes: vec![0; size],
                    fragments: vec![false; fragments],
                    missing: fragments,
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
        }
        Ok(true)
    }

    fn pop(&mut self) -> Result<Option<Message>> {
        if !self.pending.get(&self.next).is_some_and(|p| p.missing == 0) {
            return Ok(None);
        }
        let p = self.pending.remove(&self.next).unwrap();
        ensure!(
            Sha256::digest(&p.bytes)[..] == p.identity.digest,
            "visibility message SHA256 differs"
        );
        self.allocated -= p.bytes.len();
        let kind = p.identity.kind;
        if kind == Kind::End {
            ensure!(
                self.pending.is_empty() && self.highest <= self.next,
                "more messages after terminal sequence"
            );
        }
        self.recent.push_back((self.next, p.identity));
        if self.recent.len() > MESSAGE_WINDOW as usize {
            self.recent.pop_front();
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
    seen: bool,
}

impl Receiver {
    pub fn new(socket: UdpSocket, manifest: &Manifest) -> Result<Self> {
        manifest.validate()?;
        let key = Key::new(manifest)?;
        socket.connect(manifest.source)?;
        socket.set_read_timeout(Some(Duration::from_millis(50)))?;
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
                recent: VecDeque::new(),
            },
            last_packet: Instant::now(),
            gap_since: None,
            seen: false,
        })
    }

    /// A heartbeat only advances the sender frontier. It cannot hide a lost
    /// product, including an entirely missing first message or final marker.
    pub fn poll(&mut self, startup: Duration, idle: Duration) -> Result<Option<Message>> {
        if let Some(message) = self.assembler.pop()? {
            self.gap_since = None;
            return Ok(Some(message));
        }
        match self.socket.recv(&mut self.packet) {
            Ok(n) if self.assembler.accept(&self.packet[..n])? => {
                self.last_packet = Instant::now();
                self.seen = true;
            }
            Ok(_) => {}
            Err(e)
                if matches!(
                    e.kind(),
                    io::ErrorKind::WouldBlock
                        | io::ErrorKind::TimedOut
                        | io::ErrorKind::Interrupted
                ) => {}
            Err(e) => return Err(e).context("visibility receive"),
        }
        if self.assembler.highest > self.assembler.next || !self.assembler.pending.is_empty() {
            let since = self.gap_since.get_or_insert_with(Instant::now);
            ensure!(
                since.elapsed() < idle,
                "missing visibility message or fragments at sequence {}",
                self.assembler.next
            );
        }
        ensure!(
            self.last_packet.elapsed() < if self.seen { idle } else { startup },
            "visibility source timed out before terminal message at sequence {}",
            self.assembler.next
        );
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
            recent: VecDeque::new(),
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
            seen: false,
        };
        for _ in 0..100 {
            source
                .send_to(&rx.assembler.key.header(Kind::Heartbeat, 1, &[]), address)
                .unwrap();
            if let Err(error) = rx.poll(Duration::from_secs(1), Duration::from_millis(20)) {
                assert!(error
                    .to_string()
                    .contains("missing visibility message or fragments at sequence 0"));
                return;
            }
            thread::sleep(Duration::from_millis(2));
        }
        panic!("heartbeat masked a missing message");
    }
}
