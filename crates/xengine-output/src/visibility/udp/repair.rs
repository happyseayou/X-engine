//! Reverse control packets are bound to the connected peer and manifest.
//! ACK advances a contiguous prefix. A NACK also acknowledges that prefix.
use super::*;
use std::io::{Read, Seek, Write};
const CACHE: Duration = Duration::from_secs(10);
const CONTROL: &[u8; 4] = b"XR02";
pub(super) fn control(
    key: &Key,
    next: u64,
    request: bool,
    partial: Option<&PartialMessage>,
) -> Vec<u8> {
    let mut bytes = key.header(Kind::Heartbeat, next, &[]).to_vec();
    bytes[..4].copy_from_slice(CONTROL);
    bytes[4] = request as u8;
    if let Some(p) = partial {
        for (i, received) in p.fragments.iter().enumerate() {
            if !received && bytes.len() < 1200 {
                bytes.extend_from_slice(&(i as u32).to_le_bytes());
            }
        }
    }
    let hash = Sha256::digest([&bytes[..72], &bytes[104..]].concat());
    bytes[72..104].copy_from_slice(&hash);
    bytes
}

#[derive(serde::Serialize, serde::Deserialize)]
pub struct Gap {
    pub start: u64,
    pub end: u64,
    pub dump: u64,
    pub provenance: Value,
}
impl Gap {
    pub fn from_row(row: &Row) -> Self {
        let mut p = json!({"schema":"xengine.transport-missing.v1","valid_runs":[],"x_dump_index":row.dump_index.to_string()});
        for name in [
            "integration_spectra",
            "integration_revision",
            "expected_spectra",
            "visibility_phase_center",
            "close_reason",
        ] {
            p[name] = row.provenance[name].clone();
        }
        Self {
            start: row.start,
            end: row.end,
            dump: row.dump_index,
            provenance: p,
        }
    }
    pub fn placeholder(self, cells: usize) -> Row {
        Row {
            start: self.start,
            end: self.end,
            dump_index: self.dump,
            provenance: self.provenance,
            sum: vec![0; cells * 2],
            count: vec![0; cells],
            flags: vec![crate::observation::TRANSPORT_MISSING; cells],
        }
    }
}
struct Entry {
    at: Instant,
    offset: u64,
    length: usize,
    kind: Kind,
    payload: Option<(Vec<u8>, [u8; HEADER_BYTES])>,
}
pub(super) struct Ledger {
    file: std::fs::File,
    entries: BTreeMap<u64, Entry>,
    cache: VecDeque<u64>,
    budget: u64,
    bytes: u64,
    frontier: u64,
    repairs: u64,
    expired: u64,
}
impl Ledger {
    pub(super) fn new(budget: u64) -> Result<Self> {
        Ok(Self {
            file: tempfile::tempfile()?,
            entries: BTreeMap::new(),
            cache: VecDeque::new(),
            budget,
            bytes: 0,
            frontier: 0,
            repairs: 0,
            expired: 0,
        })
    }
    fn evict(&mut self, now: Instant) {
        while let Some(&seq) = self.cache.front() {
            if let Some(e) = self.entries.get_mut(&seq) {
                if now.duration_since(e.at) < CACHE && self.bytes <= self.budget {
                    break;
                }
                if let Some((bytes, _)) = e.payload.take() {
                    self.bytes -= bytes.len() as u64;
                }
            }
            self.cache.pop_front();
        }
    }
    pub(super) fn insert(
        &mut self,
        kind: Kind,
        header: [u8; HEADER_BYTES],
        bytes: Vec<u8>,
        gap: Option<Gap>,
    ) -> Result<()> {
        let at = Instant::now();
        let seq = self.frontier;
        let offset = self.file.seek(io::SeekFrom::End(0))?;
        let (kind, meta, payload) = if let Some(mut gap) = gap {
            gap.provenance["wire_sha256"] = json!(hex::encode(&header[72..]));
            let payload = if self.budget > 0 {
                self.bytes += bytes.len() as u64;
                self.cache.push_back(seq);
                Some((bytes, header))
            } else {
                None
            };
            (Kind::Gap, serde_json::to_vec(&gap)?, payload)
        } else {
            (kind, bytes, None)
        };
        self.file.write_all(&meta)?;
        self.entries.insert(
            seq,
            Entry {
                at,
                offset,
                length: meta.len(),
                kind,
                payload,
            },
        );
        self.frontier += 1;
        self.evict(at);
        Ok(())
    }
    pub(super) fn feedback(
        &mut self,
        socket: &UdpSocket,
        key: &Key,
        shared: &Mutex<TxState>,
    ) -> Result<bool> {
        self.evict(Instant::now());
        let mut buf = [0; 1201];
        for _ in 0..64 {
            let n = match socket.recv(&mut buf) {
                Ok(n) => n,
                Err(e) if transient(&e) => break,
                Err(e) => return Err(e.into()),
            };
            if !(104..=1200).contains(&n)
                || n % 4 != 0
                || &buf[..4] != CONTROL
                || buf[8..24] != key.stream
                || buf[24..56] != key.manifest
                || Sha256::digest([&buf[..72], &buf[104..n]].concat())[..] != buf[72..104]
            {
                continue;
            }
            let next = u64::from_le_bytes(buf[56..64].try_into().unwrap());
            if next > self.frontier {
                continue;
            }
            while self
                .entries
                .first_key_value()
                .is_some_and(|(&seq, _)| seq < next)
            {
                if let Some((bytes, _)) = self.entries.pop_first().unwrap().1.payload {
                    self.bytes -= bytes.len() as u64;
                }
            }
            if self.entries.is_empty() {
                self.file.set_len(0)?;
            }
            if buf[4] != 1 {
                continue;
            }
            let Some(entry) = self.entries.get(&next) else {
                continue;
            };
            let meta;
            let (bytes, header) = if let Some((bytes, h)) = &entry.payload {
                (bytes, *h)
            } else {
                self.file.seek(io::SeekFrom::Start(entry.offset))?;
                meta = {
                    let mut v = vec![0; entry.length];
                    self.file.read_exact(&mut v)?;
                    v
                };
                if entry.kind == Kind::Gap {
                    self.expired += 1;
                }
                (&meta, key.header(entry.kind, next, &meta))
            };
            // The ledger stores Gap metadata even while the original Row is
            // cached. Row indices are meaningless only AFTER payload eviction.
            let indices = if entry.payload.is_none() && entry.kind == Kind::Gap {
                &[][..]
            } else {
                &buf[104..n]
            };
            self.repairs += transmit(socket, key, header, bytes, indices)?;
            break;
        }
        let mut state = shared.lock();
        state.repairs = self.repairs;
        state.expired = self.expired;
        state.cached = self.bytes;
        state.pending = self.entries.len();
        state.oldest_ms = self
            .entries
            .first_key_value()
            .map_or(0, |(_, e)| e.at.elapsed().as_millis() as u64);
        Ok(self.entries.is_empty())
    }
}
pub(super) fn transient(e: &io::Error) -> bool {
    matches!(
        e.kind(),
        io::ErrorKind::WouldBlock
            | io::ErrorKind::TimedOut
            | io::ErrorKind::Interrupted
            | io::ErrorKind::ConnectionRefused
            | io::ErrorKind::NetworkUnreachable
            | io::ErrorKind::HostUnreachable
            | io::ErrorKind::NetworkDown
            | io::ErrorKind::OutOfMemory
    ) || e.raw_os_error() == Some(105)
}
pub(super) fn transmit(
    socket: &UdpSocket,
    key: &Key,
    mut h: [u8; HEADER_BYTES],
    bytes: &[u8],
    indices: &[u8],
) -> Result<u64> {
    let mut packet = Vec::with_capacity(HEADER_BYTES + key.fragment);
    let mut sent = 0;
    let mut send = |i: usize| -> Result<()> {
        let offset = i * key.fragment;
        if offset >= bytes.len() {
            return Ok(());
        }
        h[68..72].copy_from_slice(&(i as u32).to_le_bytes());
        packet.clear();
        packet.extend_from_slice(&h);
        packet.extend_from_slice(&bytes[offset..bytes.len().min(offset + key.fragment)]);
        send_datagram(socket, &packet)?;
        sent += 1;
        Ok(())
    };
    if indices.is_empty() {
        for i in 0..bytes.len().div_ceil(key.fragment) {
            send(i)?;
        }
    } else {
        for ix in indices.chunks_exact(4) {
            send(u32::from_le_bytes(ix.try_into().unwrap()) as usize)?;
        }
    }
    Ok(sent)
}
