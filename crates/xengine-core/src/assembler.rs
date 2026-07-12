use crate::QualityCounters;
use std::{
    collections::{BTreeMap, HashMap},
    time::{Duration, Instant},
};
use thiserror::Error;
use xengine_protocol::{Stage1Header, PAYLOAD_BYTES};

#[derive(Debug)]
pub struct Packet {
    pub header: Stage1Header,
    pub payload: Box<[u8; PAYLOAD_BYTES]>,
    pub arrival: Instant,
}

#[derive(Debug)]
pub struct AssembledSpectrum {
    pub block_index: u16,
    pub sample0: u64,
    pub board_ids: Vec<u16>,
    pub payloads: Vec<Option<Box<[u8; PAYLOAD_BYTES]>>>,
    pub complete: bool,
}

impl AssembledSpectrum {
    pub fn board_valid(&self, board_slot: usize) -> bool {
        self.payloads.get(board_slot).is_some_and(Option::is_some)
    }
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum AssemblyError {
    #[error("block {0} is not owned by this instance")]
    UnownedBlock(u16),
    #[error("board {0} is not active")]
    UnknownBoard(u16),
    #[error("assembler ring would overwrite uncommitted data")]
    RingFull,
}

struct Slot {
    first_arrival: Instant,
    payloads: Vec<Option<Box<[u8; PAYLOAD_BYTES]>>>,
}

pub struct Assembler {
    blocks: Vec<u16>,
    board_ids: Vec<u16>,
    board_slots: HashMap<u16, usize>,
    ring_depth: usize,
    timeout: Duration,
    slots: BTreeMap<(u16, u64), Slot>,
    committed_through: HashMap<u16, u64>,
    pub counters: QualityCounters,
}

impl Assembler {
    pub fn new(
        blocks: Vec<u16>,
        board_ids: Vec<u16>,
        ring_depth: usize,
        timeout: Duration,
    ) -> Self {
        let board_slots = board_ids
            .iter()
            .enumerate()
            .map(|(i, &id)| (id, i))
            .collect();
        Self {
            blocks,
            board_ids,
            board_slots,
            ring_depth,
            timeout,
            slots: BTreeMap::new(),
            committed_through: HashMap::new(),
            counters: QualityCounters::default(),
        }
    }

    pub fn push(&mut self, packet: Packet) -> Result<Option<AssembledSpectrum>, AssemblyError> {
        let block = packet.header.block_index;
        if !self.blocks.contains(&block) {
            return Err(AssemblyError::UnownedBlock(block));
        }
        let board_slot = *self
            .board_slots
            .get(&packet.header.board_id)
            .ok_or(AssemblyError::UnknownBoard(packet.header.board_id))?;
        if self
            .committed_through
            .get(&block)
            .is_some_and(|&sample0| packet.header.sample0 <= sample0)
        {
            self.counters.late_packets += 1;
            return Ok(None);
        }
        let block_slots = self.slots.keys().filter(|(b, _)| *b == block).count();
        let key = (block, packet.header.sample0);
        if !self.slots.contains_key(&key) && block_slots >= self.ring_depth {
            self.counters.ring_overruns += 1;
            return Err(AssemblyError::RingFull);
        }
        let slot = self.slots.entry(key).or_insert_with(|| Slot {
            first_arrival: packet.arrival,
            payloads: (0..self.board_ids.len()).map(|_| None).collect(),
        });
        if slot.payloads[board_slot].is_some() {
            self.counters.duplicate_packets += 1;
            return Ok(None);
        }
        slot.payloads[board_slot] = Some(packet.payload);
        self.counters.accepted_packets += 1;
        if slot.payloads.iter().all(Option::is_some) {
            return Ok(self.commit(key, true));
        }
        Ok(None)
    }

    pub fn flush_expired(&mut self, now: Instant) -> Vec<AssembledSpectrum> {
        let keys: Vec<_> = self
            .slots
            .iter()
            .filter_map(|(&key, slot)| {
                (now.saturating_duration_since(slot.first_arrival) >= self.timeout).then_some(key)
            })
            .collect();
        keys.into_iter()
            .filter_map(|key| self.commit(key, false))
            .collect()
    }

    pub fn pending(&self) -> usize {
        self.slots.len()
    }

    fn commit(&mut self, key: (u16, u64), expected_complete: bool) -> Option<AssembledSpectrum> {
        let slot = self.slots.remove(&key)?;
        let complete = slot.payloads.iter().all(Option::is_some);
        debug_assert!(!expected_complete || complete);
        self.committed_through
            .entry(key.0)
            .and_modify(|x| *x = (*x).max(key.1))
            .or_insert(key.1);
        if complete {
            self.counters.complete_spectra += 1;
        } else {
            self.counters.timed_out_spectra += 1;
        }
        Some(AssembledSpectrum {
            block_index: key.0,
            sample0: key.1,
            board_ids: self.board_ids.clone(),
            payloads: slot.payloads,
            complete,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use xengine_protocol::Stage1Header;
    fn packet(board: u16, block: u16, spectrum: u64, at: Instant) -> Packet {
        Packet {
            header: Stage1Header::new(board, block, spectrum),
            payload: Box::new([board as u8; PAYLOAD_BYTES]),
            arrival: at,
        }
    }

    #[test]
    fn accepts_out_of_order_and_rejects_duplicate_and_late() {
        let start = Instant::now();
        let mut a = Assembler::new(vec![0], vec![0, 1], 4, Duration::from_millis(5));
        assert!(a.push(packet(1, 0, 0, start)).unwrap().is_none());
        assert!(a.push(packet(1, 0, 0, start)).unwrap().is_none());
        let ready = a.push(packet(0, 0, 0, start)).unwrap().unwrap();
        assert!(ready.complete);
        assert!(a.push(packet(0, 0, 0, start)).unwrap().is_none());
        assert_eq!(a.counters.duplicate_packets, 1);
        assert_eq!(a.counters.late_packets, 1);
    }

    #[test]
    fn timeout_preserves_valid_boards() {
        let start = Instant::now();
        let mut a = Assembler::new(vec![0], vec![0, 1], 4, Duration::from_millis(5));
        a.push(packet(0, 0, 0, start)).unwrap();
        let mut out = a.flush_expired(start + Duration::from_millis(6));
        let ready = out.pop().unwrap();
        assert!(!ready.complete);
        assert!(ready.board_valid(0));
        assert!(!ready.board_valid(1));
    }
}
