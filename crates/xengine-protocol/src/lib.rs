//! T510 Stage 27j F-engine SPEC wire protocol.
//!
//! The contract is pinned to happyseayou/t510-fengine commit
//! 3db07526e04b60dfee00a07421dea8942e7268b1.  The header consists of sixteen
//! little-endian AXIS lane-order u64 words followed by an 8192-byte IQ16
//! payload laid out as [time][channel][input][I,Q].

use thiserror::Error;

pub const MAGIC: u32 = 0x5435_3130;
pub const VERSION: u16 = 2;
pub const HEADER_BYTES: usize = 128;
pub const PAYLOAD_BYTES: usize = 8192;
pub const UDP_PAYLOAD_BYTES: usize = HEADER_BYTES + PAYLOAD_BYTES;
pub const CHANNELS_PER_BLOCK: u16 = 256;
pub const INPUTS_PER_BOARD: u16 = 8;
pub const BLOCK_COUNT: u16 = 16;
pub const NCHAN: u16 = 4096;
pub const TIME_COUNT: u16 = 1;
pub const STREAM_SPEC: u16 = 0;
pub const PAYLOAD_FORMAT_IQ16: u16 = 0;
pub const PRODUCT_FENGINE_IQ16: u16 = 0xf101;
pub const SOURCE_BASE_PORT: u16 = 4008;
pub const BASE_PORT: u16 = 4308;
pub const SAMPLE0_STRIDE_RAW: u32 = 8192;
pub const SPECTRUM_RATE_HZ: u32 = 30_000;
pub const SPEC_SAMPLE_RATE_HZ: u32 = 122_880_000;
pub const PFB_TAPS: u16 = 4;
pub const SPEC_FFT_ONLY_FLAG: u32 = 1 << 8;
pub const SPEC_ANTI_ALIAS_100M_FLAG: u32 = 1 << 9;
pub const SPEC_PFB_ACTIVE_FLAG: u32 = 1 << 10;
pub const REQUIRED_STATUS_FLAGS: u32 = SPEC_ANTI_ALIAS_100M_FLAG | SPEC_PFB_ACTIVE_FLAG;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct T510SpecHeader {
    pub board_id: u16,
    pub epoch_mode: u16,
    pub flags: u16,
    pub unix_sec: u64,
    pub pps_count: u64,
    pub sample0: u64,
    pub frame_id: u64,
    pub seq_no: u32,
    pub chan0: u32,
    pub scale_id: u32,
    pub block_index: u16,
    pub pfb_taps: u16,
    pub fft_shift: u16,
    pub spec_status_flags: u32,
    pub spec_sample_rate_hz: u32,
    pub scale_mode: u16,
    pub spec_half_band: bool,
}

impl T510SpecHeader {
    pub fn new(board_id: u16, block_index: u16, spectrum_index: u64) -> Self {
        let packet_sequence = spectrum_index
            .saturating_mul(u64::from(BLOCK_COUNT))
            .saturating_add(u64::from(block_index));
        Self {
            board_id,
            epoch_mode: 0,
            flags: 0,
            unix_sec: 0,
            pps_count: 0,
            sample0: spectrum_index.saturating_mul(u64::from(SAMPLE0_STRIDE_RAW)),
            frame_id: packet_sequence,
            seq_no: packet_sequence as u32,
            chan0: u32::from(block_index) * u32::from(CHANNELS_PER_BLOCK),
            scale_id: 0,
            block_index,
            pfb_taps: PFB_TAPS,
            fft_shift: 0,
            spec_status_flags: REQUIRED_STATUS_FLAGS,
            spec_sample_rate_hz: SPEC_SAMPLE_RATE_HZ,
            scale_mode: 0,
            spec_half_band: block_index >= BLOCK_COUNT / 2,
        }
    }

    pub fn source_port(&self) -> u16 {
        SOURCE_BASE_PORT + self.block_index
    }

    pub fn destination_port(&self) -> u16 {
        BASE_PORT + self.block_index
    }

    pub fn encode(&self) -> [u8; HEADER_BYTES] {
        let words = [
            (u64::from(MAGIC) << 32) | (u64::from(VERSION) << 16) | HEADER_BYTES as u64,
            (u64::from(self.board_id) << 48)
                | (u64::from(STREAM_SPEC) << 32)
                | (u64::from(self.epoch_mode) << 16)
                | u64::from(self.flags),
            self.unix_sec,
            self.pps_count,
            self.sample0,
            self.frame_id,
            (u64::from(self.seq_no) << 32) | u64::from(self.chan0),
            (u64::from(CHANNELS_PER_BLOCK) << 48)
                | (u64::from(TIME_COUNT) << 32)
                | (u64::from(INPUTS_PER_BOARD) << 16)
                | u64::from(PAYLOAD_FORMAT_IQ16),
            (u64::from(self.scale_id) << 32) | PAYLOAD_BYTES as u64,
            (u64::from(PRODUCT_FENGINE_IQ16) << 48)
                | (u64::from(NCHAN) << 32)
                | (u64::from(self.block_index) << 16)
                | u64::from(BLOCK_COUNT),
            (u64::from(self.pfb_taps) << 48)
                | (u64::from(self.fft_shift) << 32)
                | u64::from(self.spec_status_flags),
            (u64::from(self.spec_sample_rate_hz) << 32)
                | (u64::from(self.scale_mode) << 16)
                | u64::from(self.spec_half_band),
            0,
            0,
            0,
            0,
        ];
        let mut out = [0u8; HEADER_BYTES];
        for (index, word) in words.into_iter().enumerate() {
            out[index * 8..index * 8 + 8].copy_from_slice(&word.to_le_bytes());
        }
        out
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, ProtocolError> {
        if bytes.len() < HEADER_BYTES {
            return Err(ProtocolError::TruncatedHeader(bytes.len()));
        }
        let mut words = [0u64; 16];
        for (index, chunk) in bytes[..HEADER_BYTES].chunks_exact(8).enumerate() {
            words[index] = u64::from_le_bytes(chunk.try_into().expect("eight-byte word"));
        }
        check((words[0] >> 32) as u32, MAGIC, "magic")?;
        check(((words[0] >> 16) & 0xffff) as u16, VERSION, "version")?;
        check(
            (words[0] & 0xffff) as u16,
            HEADER_BYTES as u16,
            "header_bytes",
        )?;
        check(
            ((words[1] >> 32) & 0xffff) as u16,
            STREAM_SPEC,
            "stream_type",
        )?;
        check(
            ((words[7] >> 48) & 0xffff) as u16,
            CHANNELS_PER_BLOCK,
            "chan_count",
        )?;
        check(((words[7] >> 32) & 0xffff) as u16, TIME_COUNT, "time_count")?;
        check(
            ((words[7] >> 16) & 0xffff) as u16,
            INPUTS_PER_BOARD,
            "ninput",
        )?;
        check(
            (words[7] & 0xffff) as u16,
            PAYLOAD_FORMAT_IQ16,
            "payload_format",
        )?;
        check(
            (words[8] & 0xffff_ffff) as u32,
            PAYLOAD_BYTES as u32,
            "payload_bytes",
        )?;
        check(
            ((words[9] >> 48) & 0xffff) as u16,
            PRODUCT_FENGINE_IQ16,
            "product_id",
        )?;
        check(((words[9] >> 32) & 0xffff) as u16, NCHAN, "nchan")?;
        check((words[9] & 0xffff) as u16, BLOCK_COUNT, "block_count")?;
        check(((words[10] >> 48) & 0xffff) as u16, PFB_TAPS, "pfb_taps")?;
        if words[12] != 0 || words[13] != 0 || words[14] != 0 || words[15] != 0 {
            return Err(ProtocolError::ReservedNonZero);
        }
        let status = (words[10] & 0xffff_ffff) as u32;
        if status & SPEC_FFT_ONLY_FLAG != 0
            || status & REQUIRED_STATUS_FLAGS != REQUIRED_STATUS_FLAGS
        {
            return Err(ProtocolError::Stage27jStatus(status));
        }
        let block_index = ((words[9] >> 16) & 0xffff) as u16;
        if block_index >= BLOCK_COUNT {
            return Err(ProtocolError::Block(block_index));
        }
        let chan0 = (words[6] & 0xffff_ffff) as u32;
        let expected_chan0 = u32::from(block_index) * u32::from(CHANNELS_PER_BLOCK);
        if chan0 != expected_chan0 {
            return Err(ProtocolError::Chan0 {
                actual: chan0,
                expected: expected_chan0,
            });
        }
        let reserved_word11 = words[11] & 0x0000_0000_0000_fffe;
        if reserved_word11 != 0 {
            return Err(ProtocolError::ReservedNonZero);
        }
        Ok(Self {
            board_id: (words[1] >> 48) as u16,
            epoch_mode: ((words[1] >> 16) & 0xffff) as u16,
            flags: (words[1] & 0xffff) as u16,
            unix_sec: words[2],
            pps_count: words[3],
            sample0: words[4],
            frame_id: words[5],
            seq_no: (words[6] >> 32) as u32,
            chan0,
            scale_id: (words[8] >> 32) as u32,
            block_index,
            pfb_taps: (words[10] >> 48) as u16,
            fft_shift: ((words[10] >> 32) & 0xffff) as u16,
            spec_status_flags: status,
            spec_sample_rate_hz: (words[11] >> 32) as u32,
            scale_mode: ((words[11] >> 16) & 0xffff) as u16,
            spec_half_band: words[11] & 1 != 0,
        })
    }

    pub fn validate_datagram(
        datagram: &[u8],
        source_port: u16,
        destination_port: u16,
    ) -> Result<(Self, &[u8]), ProtocolError> {
        if datagram.len() != UDP_PAYLOAD_BYTES {
            return Err(ProtocolError::DatagramLength(datagram.len()));
        }
        let header = Self::decode(datagram)?;
        let expected_source = header.source_port();
        if source_port != expected_source {
            return Err(ProtocolError::SourcePort {
                actual: source_port,
                expected: expected_source,
            });
        }
        let expected_destination = header.destination_port();
        if destination_port != expected_destination {
            return Err(ProtocolError::DestinationPort {
                actual: destination_port,
                expected: expected_destination,
            });
        }
        Ok((header, &datagram[HEADER_BYTES..]))
    }
}

/// Kept as a source compatibility alias while Stage 2 call sites migrate.
pub type Stage1Header = T510SpecHeader;

fn check<T>(actual: T, expected: T, field: &'static str) -> Result<(), ProtocolError>
where
    T: Copy + Eq + Into<u64>,
{
    if actual == expected {
        Ok(())
    } else {
        Err(ProtocolError::Constant {
            field,
            actual: actual.into(),
            expected: expected.into(),
        })
    }
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum ProtocolError {
    #[error("header is truncated: {0} bytes")]
    TruncatedHeader(usize),
    #[error("datagram length is {0}, expected 8320")]
    DatagramLength(usize),
    #[error("invalid {field}: {actual}, expected {expected}")]
    Constant {
        field: &'static str,
        actual: u64,
        expected: u64,
    },
    #[error("reserved header words/bits or header CRC must be zero")]
    ReservedNonZero,
    #[error("invalid block index {0}")]
    Block(u16),
    #[error("invalid chan0 {actual}, expected {expected}")]
    Chan0 { actual: u32, expected: u32 },
    #[error("source port {actual} does not match header; expected {expected}")]
    SourcePort { actual: u16, expected: u16 },
    #[error("destination port {actual} does not match header; expected {expected}")]
    DestinationPort { actual: u16, expected: u16 },
    #[error("SPEC status 0x{0:08x} is not strict Stage 27j")]
    Stage27jStatus(u32),
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn golden_axis_words_and_round_trip() {
        let mut header = T510SpecHeader::new(3, 15, 7);
        header.unix_sec = 42;
        header.pps_count = 9;
        header.scale_id = 0x1234_5678;
        header.fft_shift = 0x0556;
        let bytes = header.encode();
        let word =
            |index: usize| u64::from_le_bytes(bytes[index * 8..index * 8 + 8].try_into().unwrap());
        assert_eq!(word(0), 0x5435_3130_0002_0080);
        assert_eq!(word(1), 0x0003_0000_0000_0000);
        assert_eq!(word(6), ((127u64) << 32) | 3840);
        assert_eq!(word(7), 0x0100_0001_0008_0000);
        assert_eq!(word(8), 0x1234_5678_0000_2000);
        assert_eq!(word(9), 0xf101_1000_000f_0010);
        assert_eq!(word(10), 0x0004_0556_0000_0600);
        assert_eq!(T510SpecHeader::decode(&bytes).unwrap(), header);
    }

    #[test]
    fn validates_real_ports_and_payload_shape() {
        let header = T510SpecHeader::new(1, 2, 3);
        let mut datagram = vec![0u8; UDP_PAYLOAD_BYTES];
        datagram[..HEADER_BYTES].copy_from_slice(&header.encode());
        let (decoded, payload) = T510SpecHeader::validate_datagram(&datagram, 4010, 4310).unwrap();
        assert_eq!(decoded, header);
        assert_eq!(payload.len(), PAYLOAD_BYTES);
        assert!(matches!(
            T510SpecHeader::validate_datagram(&datagram, 4010, 4308),
            Err(ProtocolError::DestinationPort { .. })
        ));
    }

    #[test]
    fn rejects_fft_only_missing_pfb_and_reserved_words() {
        let header = T510SpecHeader::new(0, 0, 0);
        let mut bytes = header.encode();
        let mut word10 = u64::from_le_bytes(bytes[80..88].try_into().unwrap());
        word10 |= u64::from(SPEC_FFT_ONLY_FLAG);
        bytes[80..88].copy_from_slice(&word10.to_le_bytes());
        assert!(matches!(
            T510SpecHeader::decode(&bytes),
            Err(ProtocolError::Stage27jStatus(_))
        ));
        let mut bytes = header.encode();
        bytes[96] = 1;
        assert_eq!(
            T510SpecHeader::decode(&bytes),
            Err(ProtocolError::ReservedNonZero)
        );
    }

    #[test]
    fn sequence_wrap_preserves_fixed_flow_delta() {
        let a = T510SpecHeader::new(0, 15, u64::from(u32::MAX / 16));
        let b = T510SpecHeader::new(0, 15, u64::from(u32::MAX / 16) + 1);
        assert_eq!(b.seq_no.wrapping_sub(a.seq_no), 16);
        assert_eq!(b.frame_id - a.frame_id, 16);
        assert_eq!(b.sample0 - a.sample0, u64::from(SAMPLE0_STRIDE_RAW));
    }
}
