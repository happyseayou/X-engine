//! Temporary Stage 1 wire protocol.
//!
//! Every integer is explicitly encoded little-endian. This module intentionally
//! avoids packed Rust structs so replacing the temporary header cannot leak an
//! ABI dependency into the rest of the pipeline.

use thiserror::Error;

pub const MAGIC: &[u8; 8] = b"X27JSPEC";
pub const VERSION: u16 = 1;
pub const PRODUCT_SPEC: u16 = 1;
pub const SAMPLE_FORMAT_IQ16_LE: u16 = 1;
pub const HEADER_BYTES: usize = 128;
pub const PAYLOAD_BYTES: usize = 8192;
pub const UDP_PAYLOAD_BYTES: usize = HEADER_BYTES + PAYLOAD_BYTES;
pub const CHANNELS_PER_BLOCK: u16 = 256;
pub const INPUTS_PER_BOARD: u16 = 8;
pub const BLOCK_COUNT: u16 = 16;
pub const BASE_PORT: u16 = 4308;
pub const SAMPLE0_STRIDE_RAW: u32 = 8192;
pub const SPECTRUM_RATE_HZ: u32 = 30_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Stage1Header {
    pub flags: u16,
    pub board_id: u16,
    pub block_index: u16,
    pub chan0: u16,
    pub seq_no: u64,
    pub frame_id: u64,
    pub sample0: u64,
    pub sample0_stride_raw: u32,
    pub spectrum_rate_hz: u32,
    pub tx_time_ns: u64,
}

impl Stage1Header {
    pub fn new(board_id: u16, block_index: u16, spectrum_index: u64) -> Self {
        let frame_id = spectrum_index * u64::from(BLOCK_COUNT) + u64::from(block_index);
        Self {
            flags: 0,
            board_id,
            block_index,
            chan0: block_index * CHANNELS_PER_BLOCK,
            seq_no: frame_id,
            frame_id,
            sample0: spectrum_index * u64::from(SAMPLE0_STRIDE_RAW),
            sample0_stride_raw: SAMPLE0_STRIDE_RAW,
            spectrum_rate_hz: SPECTRUM_RATE_HZ,
            tx_time_ns: 0,
        }
    }

    pub fn destination_port(&self) -> u16 {
        BASE_PORT + self.block_index
    }

    pub fn encode(&self) -> [u8; HEADER_BYTES] {
        let mut out = [0u8; HEADER_BYTES];
        out[0..8].copy_from_slice(MAGIC);
        put_u16(&mut out, 8, VERSION);
        put_u16(&mut out, 10, HEADER_BYTES as u16);
        put_u16(&mut out, 12, PRODUCT_SPEC);
        put_u16(&mut out, 14, self.flags);
        put_u32(&mut out, 16, UDP_PAYLOAD_BYTES as u32);
        put_u32(&mut out, 20, PAYLOAD_BYTES as u32);
        put_u16(&mut out, 24, self.board_id);
        put_u16(&mut out, 26, self.block_index);
        put_u16(&mut out, 28, self.chan0);
        put_u16(&mut out, 30, CHANNELS_PER_BLOCK);
        put_u16(&mut out, 32, INPUTS_PER_BOARD);
        put_u16(&mut out, 34, 1);
        put_u16(&mut out, 36, SAMPLE_FORMAT_IQ16_LE);
        put_u64(&mut out, 40, self.seq_no);
        put_u64(&mut out, 48, self.frame_id);
        put_u64(&mut out, 56, self.sample0);
        put_u32(&mut out, 64, self.sample0_stride_raw);
        put_u32(&mut out, 68, self.spectrum_rate_hz);
        // CRC fields at 72 and 76 are frozen to zero in Stage 1.
        put_u64(&mut out, 80, self.tx_time_ns);
        out
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, ProtocolError> {
        if bytes.len() < HEADER_BYTES {
            return Err(ProtocolError::TruncatedHeader(bytes.len()));
        }
        if &bytes[0..8] != MAGIC {
            return Err(ProtocolError::Magic);
        }
        check_u16(bytes, 8, VERSION, "version")?;
        check_u16(bytes, 10, HEADER_BYTES as u16, "header_len")?;
        check_u16(bytes, 12, PRODUCT_SPEC, "product")?;
        check_u32(bytes, 16, UDP_PAYLOAD_BYTES as u32, "udp_payload_bytes")?;
        check_u32(bytes, 20, PAYLOAD_BYTES as u32, "sample_payload_bytes")?;
        check_u16(bytes, 30, CHANNELS_PER_BLOCK, "chan_count")?;
        check_u16(bytes, 32, INPUTS_PER_BOARD, "input_count")?;
        check_u16(bytes, 34, 1, "spectra_per_packet")?;
        check_u16(bytes, 36, SAMPLE_FORMAT_IQ16_LE, "sample_format")?;
        check_u32(bytes, 72, 0, "payload_crc32")?;
        check_u32(bytes, 76, 0, "header_crc32")?;
        if bytes[38..40].iter().any(|&x| x != 0) || bytes[88..128].iter().any(|&x| x != 0) {
            return Err(ProtocolError::ReservedNonZero);
        }

        let block_index = get_u16(bytes, 26);
        if block_index >= BLOCK_COUNT {
            return Err(ProtocolError::Block(block_index));
        }
        let chan0 = get_u16(bytes, 28);
        let expected_chan0 = block_index * CHANNELS_PER_BLOCK;
        if chan0 != expected_chan0 {
            return Err(ProtocolError::Chan0 {
                actual: chan0,
                expected: expected_chan0,
            });
        }

        Ok(Self {
            flags: get_u16(bytes, 14),
            board_id: get_u16(bytes, 24),
            block_index,
            chan0,
            seq_no: get_u64(bytes, 40),
            frame_id: get_u64(bytes, 48),
            sample0: get_u64(bytes, 56),
            sample0_stride_raw: get_u32(bytes, 64),
            spectrum_rate_hz: get_u32(bytes, 68),
            tx_time_ns: get_u64(bytes, 80),
        })
    }

    pub fn validate_datagram(
        datagram: &[u8],
        destination_port: u16,
    ) -> Result<(Self, &[u8]), ProtocolError> {
        if datagram.len() != UDP_PAYLOAD_BYTES {
            return Err(ProtocolError::DatagramLength(datagram.len()));
        }
        let header = Self::decode(&datagram[..HEADER_BYTES])?;
        let expected = BASE_PORT
            .checked_add(header.block_index)
            .ok_or(ProtocolError::Block(header.block_index))?;
        if destination_port != expected {
            return Err(ProtocolError::Port {
                actual: destination_port,
                expected,
            });
        }
        Ok((header, &datagram[HEADER_BYTES..]))
    }
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum ProtocolError {
    #[error("header is truncated: {0} bytes")]
    TruncatedHeader(usize),
    #[error("datagram length is {0}, expected 8320")]
    DatagramLength(usize),
    #[error("invalid magic")]
    Magic,
    #[error("invalid {field}: {actual}, expected {expected}")]
    Constant {
        field: &'static str,
        actual: u64,
        expected: u64,
    },
    #[error("reserved header bytes must be zero")]
    ReservedNonZero,
    #[error("invalid block index {0}")]
    Block(u16),
    #[error("invalid chan0 {actual}, expected {expected}")]
    Chan0 { actual: u16, expected: u16 },
    #[error("destination port {actual} does not match header; expected {expected}")]
    Port { actual: u16, expected: u16 },
}

fn get_u16(bytes: &[u8], offset: usize) -> u16 {
    u16::from_le_bytes(bytes[offset..offset + 2].try_into().unwrap())
}
fn get_u32(bytes: &[u8], offset: usize) -> u32 {
    u32::from_le_bytes(bytes[offset..offset + 4].try_into().unwrap())
}
fn get_u64(bytes: &[u8], offset: usize) -> u64 {
    u64::from_le_bytes(bytes[offset..offset + 8].try_into().unwrap())
}
fn put_u16(bytes: &mut [u8], offset: usize, value: u16) {
    bytes[offset..offset + 2].copy_from_slice(&value.to_le_bytes());
}
fn put_u32(bytes: &mut [u8], offset: usize, value: u32) {
    bytes[offset..offset + 4].copy_from_slice(&value.to_le_bytes());
}
fn put_u64(bytes: &mut [u8], offset: usize, value: u64) {
    bytes[offset..offset + 8].copy_from_slice(&value.to_le_bytes());
}

fn check_u16(
    bytes: &[u8],
    offset: usize,
    expected: u16,
    field: &'static str,
) -> Result<(), ProtocolError> {
    let actual = get_u16(bytes, offset);
    (actual == expected)
        .then_some(())
        .ok_or(ProtocolError::Constant {
            field,
            actual: u64::from(actual),
            expected: u64::from(expected),
        })
}
fn check_u32(
    bytes: &[u8],
    offset: usize,
    expected: u32,
    field: &'static str,
) -> Result<(), ProtocolError> {
    let actual = get_u32(bytes, offset);
    (actual == expected)
        .then_some(())
        .ok_or(ProtocolError::Constant {
            field,
            actual: u64::from(actual),
            expected: u64::from(expected),
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn golden_header_offsets_and_round_trip() {
        let mut h = Stage1Header::new(3, 15, 7);
        h.flags = 5;
        h.tx_time_ns = 42;
        let bytes = h.encode();
        assert_eq!(&bytes[0..8], b"X27JSPEC");
        assert_eq!(&bytes[24..26], &3u16.to_le_bytes());
        assert_eq!(&bytes[26..28], &15u16.to_le_bytes());
        assert_eq!(&bytes[28..30], &3840u16.to_le_bytes());
        assert_eq!(&bytes[48..56], &(127u64).to_le_bytes());
        assert_eq!(Stage1Header::decode(&bytes).unwrap(), h);
    }

    #[test]
    fn rejects_bad_magic_block_and_port() {
        let mut datagram = vec![0u8; UDP_PAYLOAD_BYTES];
        datagram[..HEADER_BYTES].copy_from_slice(&Stage1Header::new(0, 2, 0).encode());
        assert!(matches!(
            Stage1Header::validate_datagram(&datagram, 4308),
            Err(ProtocolError::Port { .. })
        ));
        datagram[0] ^= 1;
        assert_eq!(Stage1Header::decode(&datagram), Err(ProtocolError::Magic));
    }
}
