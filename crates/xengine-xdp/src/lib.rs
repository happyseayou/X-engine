//! AF_XDP transport primitives for Stage 1.
//!
//! Runtime attachment is intentionally explicit: constructing a socket never
//! replaces an existing XDP program, and dry-run paths do not create a socket.

#[cfg(target_os = "linux")]
pub mod loader;
pub mod packet;
pub mod packet_mmap;
#[cfg(target_os = "linux")]
pub mod socket;

use thiserror::Error;

pub const XDP_PKT_CONTD: u32 = 1;
pub const REQUIRED_JUMBO_SEGMENTS: u32 = 3;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct XdpDescriptor {
    pub addr: u64,
    pub len: u32,
    pub options: u32,
}

impl XdpDescriptor {
    pub fn continues(self) -> bool {
        self.options & XDP_PKT_CONTD != 0
    }
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum ChainError {
    #[error("descriptor has zero length")]
    ZeroLength,
    #[error("packet exceeds configured segment limit {0}")]
    TooManySegments(usize),
    #[error("descriptor data is outside UMEM")]
    OutsideUmem,
}

/// Preserves a descriptor chain across RX-ring peek batch boundaries.
pub struct MultiBufferChain {
    max_segments: usize,
    pending: Vec<Vec<u8>>,
}

impl MultiBufferChain {
    pub fn new(max_segments: usize) -> Self {
        Self {
            max_segments,
            pending: Vec::new(),
        }
    }

    pub fn push(
        &mut self,
        descriptor: XdpDescriptor,
        bytes: &[u8],
    ) -> Result<Option<Vec<u8>>, ChainError> {
        if descriptor.len == 0 {
            self.pending.clear();
            return Err(ChainError::ZeroLength);
        }
        if bytes.len() != descriptor.len as usize {
            self.pending.clear();
            return Err(ChainError::OutsideUmem);
        }
        if self.pending.len() >= self.max_segments {
            self.pending.clear();
            return Err(ChainError::TooManySegments(self.max_segments));
        }
        self.pending.push(bytes.to_vec());
        if descriptor.continues() {
            return Ok(None);
        }
        let size = self.pending.iter().map(Vec::len).sum();
        let mut packet = Vec::with_capacity(size);
        for segment in self.pending.drain(..) {
            packet.extend_from_slice(&segment);
        }
        Ok(Some(packet))
    }

    pub fn pending_segments(&self) -> usize {
        self.pending.len()
    }
    pub fn reset(&mut self) {
        self.pending.clear();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn chain_survives_batches() {
        let mut c = MultiBufferChain::new(3);
        assert!(c
            .push(
                XdpDescriptor {
                    addr: 0,
                    len: 2,
                    options: 1
                },
                b"ab"
            )
            .unwrap()
            .is_none());
        assert_eq!(c.pending_segments(), 1);
        assert!(c
            .push(
                XdpDescriptor {
                    addr: 4096,
                    len: 2,
                    options: 1
                },
                b"cd"
            )
            .unwrap()
            .is_none());
        assert_eq!(
            c.push(
                XdpDescriptor {
                    addr: 8192,
                    len: 2,
                    options: 0
                },
                b"ef"
            )
            .unwrap(),
            Some(b"abcdef".to_vec())
        );
    }
}
