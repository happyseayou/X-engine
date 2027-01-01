//! T510 SPEC v6 (IQ16/IQ8/IQ4), with historical v2-v5 decoding. AXIS words are little
//! endian. The v6 header is 256 bytes. The legacy constructor defaults to v5.
//! Internal relative time is valid for a single board; it is never labelled TAI.

use serde::{Deserialize, Serialize};
use thiserror::Error;

pub const MAGIC: u32 = 0x5435_3130;
pub const VERSION: u16 = 5;
pub const HEADER_BYTES: usize = 192;
pub const CORRECTION_VALID: u32 = 1;
pub const MODEL_EXPIRED: u32 = 32;
pub const TIME_INVALID: u32 = 64;
/// Fixed base size. For the complete wire header use T510SpecHeader::header_bytes.
pub fn header_bytes(version: u16) -> Option<usize> {
    match version {
        2 | 3 => Some(128),
        4 => Some(160),
        5 => Some(192),
        6..=8 => Some(256),
        _ => None,
    }
}
mod group;
pub use group::SpecGroup;
mod quantization;
pub use quantization::*;

/// Expanded IQ16 ring slot size. Wire payload size depends on the format.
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
pub const SAMPLE0_RATE_HZ: u32 = 320_000_000;
pub const SPEC_SAMPLE_RATE_160_HZ: u32 = 160_000_000;
pub const SPEC_SAMPLE_RATE_320_HZ: u32 = 320_000_000;
pub const SAMPLE0_STRIDE_160_RAW: u32 = 8192;
pub const SAMPLE0_STRIDE_320_RAW: u32 = 4096;
pub const SPECTRUM_RATE_160_HZ: f64 = 39_062.5;
pub const SPECTRUM_RATE_320_HZ: f64 = 78_125.0;
pub const PFB_TAPS: u16 = 8;
pub const SPEC_FFT_ONLY_FLAG: u32 = 1 << 8;
pub const SPEC_HALF_BAND_ACTIVE_FLAG: u32 = 1 << 9;
pub const SPEC_PFB_ACTIVE_FLAG: u32 = 1 << 10;
pub const SPEC_PFB_OVERFLOW_FLAG: u32 = 1 << 3;
pub const SPEC_PFB_DATA_HALT_FLAG: u32 = 1 << 7;
pub const CONTRACT_STATUS_FLAGS: u32 =
    SPEC_FFT_ONLY_FLAG | SPEC_HALF_BAND_ACTIVE_FLAG | SPEC_PFB_ACTIVE_FLAG;

pub const SYNC_SELECTED: u32 = 1 << 0;
pub const SYNC_EPOCH_COMMITTED: u32 = 1 << 3;
pub const SYNC_EPOCH_VALID: u32 = 1 << 4;
pub const SYNC_STREAMING: u32 = 1 << 5;
pub const SYNC_ERROR: u32 = 1 << 6;
pub const SYNC_PPS_RECENT: u32 = 1 << 7;
pub const SYNC_REFERENCE_LOCKED: u32 = 1 << 8;
pub const SYNC_RFDC_READY: u32 = 1 << 9;
pub const SYNC_MTS_VALID: u32 = 1 << 10;
pub const SYNC_TIME_SEEN: u32 = 1 << 11;
pub const SYNC_FIRST_SPEC_SEEN: u32 = 1 << 12;
pub const REQUIRED_STAGE32_SYNC: u32 = SYNC_SELECTED
    | SYNC_EPOCH_COMMITTED
    | SYNC_EPOCH_VALID
    | SYNC_STREAMING
    | SYNC_PPS_RECENT
    | SYNC_REFERENCE_LOCKED
    | SYNC_RFDC_READY
    | SYNC_MTS_VALID
    | SYNC_FIRST_SPEC_SEEN;

pub fn stage32_sample0_stride_raw(spec_sample_rate_hz: u32) -> Option<u32> {
    match spec_sample_rate_hz {
        SPEC_SAMPLE_RATE_160_HZ => Some(SAMPLE0_STRIDE_160_RAW),
        SPEC_SAMPLE_RATE_320_HZ => Some(SAMPLE0_STRIDE_320_RAW),
        _ => None,
    }
}

pub fn stage32_spectrum_rate_hz(spec_sample_rate_hz: u32) -> Option<f64> {
    match spec_sample_rate_hz {
        SPEC_SAMPLE_RATE_160_HZ => Some(SPECTRUM_RATE_160_HZ),
        SPEC_SAMPLE_RATE_320_HZ => Some(SPECTRUM_RATE_320_HZ),
        _ => None,
    }
}

pub fn stage32_product_status_flags(spec_sample_rate_hz: u32) -> Option<u32> {
    match spec_sample_rate_hz {
        SPEC_SAMPLE_RATE_160_HZ => Some(SPEC_HALF_BAND_ACTIVE_FLAG | SPEC_PFB_ACTIVE_FLAG),
        SPEC_SAMPLE_RATE_320_HZ => Some(SPEC_PFB_ACTIVE_FLAG),
        _ => None,
    }
}

/// v6 sideband. Quality low 32 bits are source flags; high 32 bits:
/// bit0 TAI-valid, bit1 simulated, bit2 relative (exclusive), bit8 loopback.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct IndependentIdentity {
    pub receive_session_id: u64,
    pub time_mapping_id: u64,
    pub time_anchor_sample0: u64,
    pub time_anchor_tai_seconds: u64,
    pub time_anchor_tai_fraction_ns: u64,
    pub source_reference_sample0: u64,
    pub source_valid_until_sample0: u64,
    pub independent_quality: u64,
}
impl IndependentIdentity {
    pub fn valid(&self, sample0: u64, source_epoch: u64, source_model_id: u64) -> bool {
        let flags = self.independent_quality >> 32;
        let source_flags = self.independent_quality as u32;
        if self.receive_session_id == 0
            || self.time_mapping_id == 0
            || self.time_anchor_tai_fraction_ns >= 1_000_000_000
            || flags & !0x107 != 0
            || ![1, 2, 4].contains(&(flags & 7))
            || (flags & 1 != 0 && self.time_anchor_tai_seconds == 0)
        {
            return false;
        }
        if flags & 0x100 != 0 {
            source_flags == 1
                && source_epoch != 0
                && source_model_id != 0
                && self.source_reference_sample0 <= sample0
                && sample0 < self.source_valid_until_sample0
        } else {
            source_flags == 0
                && source_epoch == 0
                && source_model_id == 0
                && self.source_reference_sample0 == 0
                && self.source_valid_until_sample0 == 0
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct StreamContract {
    pub version: u16,
    pub nchan: u16,
    pub block_count: u16,
    pub chan_count: u16,
    pub time_count: u16,
    pub ninput: u16,
    pub payload_format: u16,
    pub payload_bytes: u32,
    pub product_id: u16,
    pub pfb_taps: u16,
    pub fft_shift: u16,
    pub spec_status_flags: u32,
    pub spec_sample_rate_hz: u32,
    pub scale_id: u32,
    pub scale_mode: u16,
    pub epoch_mode: u16,
    pub epoch_tai_seconds: u64,
    pub sync_generation: u64,
    pub sync_observation_tag: u64,
    pub sync_metadata: u64,
    pub sync_mts_result_id: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct T510SpecHeader {
    pub version: u16,
    pub board_id: u16,
    pub epoch_mode: u16,
    pub flags: u16,
    pub unix_sec: u64,
    pub pps_count: u64,
    pub sample0: u64,
    /// Derived slot within the physical packet. Never synthesized into frame_id.
    pub time_index: u16,
    pub frame_id: u64,
    pub seq_no: u32,
    pub chan0: u32,
    pub chan_count: u16,
    pub time_count: u16,
    pub ninput: u16,
    pub payload_format: u16,
    pub scale_id: u32,
    pub payload_bytes: u32,
    pub product_id: u16,
    pub nchan: u16,
    pub block_index: u16,
    pub block_count: u16,
    pub pfb_taps: u16,
    pub fft_shift: u16,
    pub spec_status_flags: u32,
    pub spec_sample_rate_hz: u32,
    pub scale_mode: u16,
    pub spec_half_band: bool,
    pub quant_clip_mask: u8,
    pub sync_generation: u64,
    pub sync_observation_tag: u64,
    pub sync_metadata: u64,
    pub sync_status: u64,
    pub correction_id: u64,
    pub model_tag: u64,
    pub effective_sample0: u64,
    pub configuration_crc32: u32,
    pub correction_flags: u32,
    pub model_reference_sample0: u64,
    pub model_valid_until_sample0: u64,
    pub source_epoch: u64,
    pub source_model_id: u64,
    pub independent: IndependentIdentity,
}

impl T510SpecHeader {
    pub fn new(board_id: u16, block_index: u16, spectrum_index: u64) -> Self {
        Self::new_with_sample_rate(
            board_id,
            block_index,
            spectrum_index,
            SPEC_SAMPLE_RATE_160_HZ,
        )
        .expect("the Stage 32 160 MS/s mode is valid")
    }

    pub fn new_with_sample_rate(
        board_id: u16,
        block_index: u16,
        spectrum_index: u64,
        spec_sample_rate_hz: u32,
    ) -> Result<Self, ProtocolError> {
        let sample0_stride = stage32_sample0_stride_raw(spec_sample_rate_hz)
            .ok_or(ProtocolError::SampleRate(spec_sample_rate_hz))?;
        let spec_status_flags = stage32_product_status_flags(spec_sample_rate_hz)
            .ok_or(ProtocolError::SampleRate(spec_sample_rate_hz))?;
        let packet_sequence = spectrum_index
            .saturating_mul(u64::from(BLOCK_COUNT))
            .saturating_add(u64::from(block_index));
        Ok(Self {
            version: VERSION,
            board_id,
            epoch_mode: 2,
            flags: 0,
            unix_sec: 1,
            pps_count: 0,
            sample0: spectrum_index.saturating_mul(u64::from(sample0_stride)),
            time_index: 0,
            frame_id: packet_sequence,
            seq_no: packet_sequence as u32,
            chan0: u32::from(block_index) * u32::from(CHANNELS_PER_BLOCK),
            chan_count: CHANNELS_PER_BLOCK,
            time_count: TIME_COUNT,
            ninput: INPUTS_PER_BOARD,
            payload_format: PAYLOAD_FORMAT_IQ16,
            scale_id: 0,
            payload_bytes: PAYLOAD_BYTES as u32,
            product_id: PRODUCT_FENGINE_IQ16,
            nchan: NCHAN,
            block_index,
            block_count: BLOCK_COUNT,
            pfb_taps: PFB_TAPS,
            fft_shift: 0,
            spec_status_flags,
            spec_sample_rate_hz,
            scale_mode: 0,
            quant_clip_mask: 0,
            spec_half_band: block_index >= BLOCK_COUNT / 2,
            sync_generation: 1,
            sync_observation_tag: 1,
            sync_metadata: (1u64 << 32) | 1,
            sync_status: (1u64 << 32) | u64::from(REQUIRED_STAGE32_SYNC),
            correction_id: 0,
            model_tag: 0,
            effective_sample0: 0,
            configuration_crc32: 0,
            correction_flags: 1,
            model_reference_sample0: 0,
            model_valid_until_sample0: u64::MAX,
            source_epoch: 0,
            source_model_id: 0,
            independent: IndependentIdentity::default(),
        })
    }

    #[inline]
    pub fn correction_identity(&self) -> CorrectionIdentity {
        CorrectionIdentity {
            correction_id: self.correction_id,
            model_tag: self.model_tag,
            effective_sample0: self.effective_sample0,
            configuration_crc32: self.configuration_crc32,
            model_reference_sample0: self.model_reference_sample0,
            model_valid_until_sample0: self.model_valid_until_sample0,
            source_epoch: self.source_epoch,
            source_model_id: self.source_model_id,
            independent: self.independent,
        }
    }
    pub fn quality_masks(&self) -> [u8; 3] {
        if self.version != 8 { return [0; 3]; }
        [(self.spec_status_flags >> 11) as u8, (self.spec_status_flags >> 19) as u8, self.quant_clip_mask]
    }

    #[inline]
    pub fn invalid_lanes(&self) -> u8 {
        let [fir, fft, clip] = self.quality_masks();
        fir | fft | clip
    }

    #[inline]
    pub fn input_valid(&self, lane: u8) -> bool {
        self.correction_valid() && self.invalid_lanes() & (1 << lane) == 0
    }

    pub fn correction_valid(&self) -> bool {
        (self.version < 6
            || self
                .independent
                .valid(self.sample0, self.source_epoch, self.source_model_id))
            && self.correction_flags == CORRECTION_VALID
            && (self.version < 5
                || (self.sample0 >= self.model_reference_sample0
                    && self.sample0 < self.model_valid_until_sample0))
    }
    pub fn header_bytes(&self) -> usize {
        header_bytes(self.version).expect("validated version")
            + if self.version >= 7 {
                128 * usize::from(self.time_count.saturating_sub(1))
            } else {
                0
            }
    }
    pub fn source_port(&self) -> u16 {
        SOURCE_BASE_PORT.saturating_add(self.block_index)
    }

    pub fn destination_port(&self) -> u16 {
        BASE_PORT.saturating_add(self.block_index)
    }

    #[inline]
    pub fn contract(&self) -> StreamContract {
        StreamContract {
            version: self.version,
            nchan: self.nchan,
            block_count: self.block_count,
            chan_count: self.chan_count,
            time_count: self.time_count,
            ninput: self.ninput,
            payload_format: self.payload_format,
            payload_bytes: self.payload_bytes,
            product_id: self.product_id,
            pfb_taps: self.pfb_taps,
            fft_shift: self.fft_shift,
            // Low status bits contain live FIFO/output state and are expected
            // to toggle packet-to-packet. Freeze only product-mode bits; fatal
            // overflow/halt bits are checked independently during decode.
            spec_status_flags: self.spec_status_flags & CONTRACT_STATUS_FLAGS,
            spec_sample_rate_hz: self.spec_sample_rate_hz,
            scale_id: self.scale_id,
            scale_mode: self.scale_mode,
            epoch_mode: self.epoch_mode,
            epoch_tai_seconds: self.unix_sec,
            sync_generation: self.sync_generation,
            sync_observation_tag: self.sync_observation_tag,
            sync_metadata: self.sync_metadata,
            // The low word contains live scheduler health/state. It is checked
            // on every packet but is deliberately not frozen as identity.
            sync_mts_result_id: (self.sync_status >> 32) as u32,
        }
    }

    /// Encode just the base record. For a packed header use SpecGroup::encode.
    pub fn encode(&self) -> Vec<u8> {
        let words = [
            (u64::from(MAGIC) << 32) | (u64::from(self.version) << 16) | self.header_bytes() as u64,
            (u64::from(self.board_id) << 48)
                | (u64::from(STREAM_SPEC) << 32)
                | (u64::from(self.epoch_mode) << 16)
                | u64::from(self.flags),
            self.unix_sec,
            self.pps_count,
            self.sample0,
            self.frame_id,
            (u64::from(self.seq_no) << 32) | u64::from(self.chan0),
            (u64::from(self.chan_count) << 48)
                | (u64::from(self.time_count) << 32)
                | (u64::from(self.ninput) << 16)
                | u64::from(self.payload_format),
            (u64::from(self.scale_id) << 32) | u64::from(self.payload_bytes),
            (u64::from(self.product_id) << 48)
                | (u64::from(self.nchan) << 32)
                | (u64::from(self.block_index) << 16)
                | u64::from(self.block_count),
            (u64::from(self.pfb_taps) << 48)
                | (u64::from(self.fft_shift) << 32)
                | u64::from(self.spec_status_flags),
            (u64::from(self.spec_sample_rate_hz) << 32)
                | (u64::from(self.scale_mode) << 16)
                | (u64::from(self.quant_clip_mask) << 8)
                | u64::from(self.spec_half_band),
            self.sync_generation,
            self.sync_observation_tag,
            self.sync_metadata,
            self.sync_status,
            self.correction_id,
            self.model_tag,
            self.effective_sample0,
            (u64::from(self.configuration_crc32) << 32) | u64::from(self.correction_flags),
            self.model_reference_sample0,
            self.model_valid_until_sample0,
            self.source_epoch,
            self.source_model_id,
            self.independent.receive_session_id,
            self.independent.time_mapping_id,
            self.independent.time_anchor_sample0,
            self.independent.time_anchor_tai_seconds,
            self.independent.time_anchor_tai_fraction_ns,
            self.independent.source_reference_sample0,
            self.independent.source_valid_until_sample0,
            self.independent.independent_quality,
        ];
        // Only the base record. Use SpecGroup::encode for any additional descriptors.
        let mut out = vec![0u8; header_bytes(self.version).unwrap()];
        for (index, word) in words.into_iter().take(out.len() / 8).enumerate() {
            out[index * 8..index * 8 + 8].copy_from_slice(&word.to_le_bytes());
        }
        out
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, ProtocolError> {
        Ok(SpecGroup::decode(bytes)?.headers()[0])
    }

    fn decode_base(bytes: &[u8]) -> Result<([u64; 32], Self), ProtocolError> {
        if bytes.len() < 8 {
            return Err(ProtocolError::TruncatedHeader(bytes.len()));
        }
        let first = u64::from_le_bytes(bytes[..8].try_into().unwrap());
        check((first >> 32) as u32, MAGIC, "magic")?;
        let version = ((first >> 16) & 0xffff) as u16;
        let size = header_bytes(version).ok_or(ProtocolError::Version(version))?;
        if version < 7 {
            check(first as u16, size as u16, "header_bytes")?;
        }
        if bytes.len() < size {
            return Err(ProtocolError::TruncatedHeader(bytes.len()));
        }
        let mut words = [0u64; 32];
        for (index, chunk) in bytes[..size].chunks_exact(8).enumerate() {
            words[index] = u64::from_le_bytes(chunk.try_into().unwrap());
        }
        let h = Self::from_words(&words, version)?;
        check(first as u16, h.header_bytes() as u16, "header_bytes")?;
        Ok((words, h))
    }
    fn from_words(words: &[u64; 32], version: u16) -> Result<Self, ProtocolError> {
        check(
            ((words[1] >> 32) & 0xffff) as u16,
            STREAM_SPEC,
            "stream_type",
        )?;

        let chan_count = ((words[7] >> 48) & 0xffff) as u16;
        let time_count = ((words[7] >> 32) & 0xffff) as u16;
        let ninput = ((words[7] >> 16) & 0xffff) as u16;
        let payload_format = (words[7] & 0xffff) as u16;
        let payload_bytes = (words[8] & 0xffff_ffff) as u32;
        let product_id = ((words[9] >> 48) & 0xffff) as u16;
        let nchan = ((words[9] >> 32) & 0xffff) as u16;
        let block_index = ((words[9] >> 16) & 0xffff) as u16;
        let block_count = (words[9] & 0xffff) as u16;
        if chan_count == 0 || time_count == 0 || ninput == 0 || block_count == 0 {
            return Err(ProtocolError::ZeroDimension);
        }
        let mode = (words[11] >> 16) as u16;
        let size_bytes = spec_payload_size(version, payload_format, mode)?;
        check(
            product_id,
            PRODUCT_FENGINE_IQ16 + payload_format,
            "product_id",
        )?;
        check(chan_count, CHANNELS_PER_BLOCK, "chan_count")?;
        check(
            time_count,
            if version >= 7 {
                1 << payload_format
            } else {
                TIME_COUNT
            },
            "time_count",
        )?;
        check(ninput, INPUTS_PER_BOARD, "ninput")?;
        check(payload_bytes, size_bytes as u32, "payload_bytes")?;
        check(nchan, NCHAN, "nchan")?;
        check(block_count, BLOCK_COUNT, "block_count")?;
        let implied = u64::from(chan_count)
            .checked_mul(u64::from(time_count))
            .and_then(|x| x.checked_mul(u64::from(ninput)))
            .and_then(|x| x.checked_mul(4 >> payload_format))
            .ok_or(ProtocolError::PayloadShape)?;
        if implied != u64::from(payload_bytes) {
            return Err(ProtocolError::PayloadShape);
        }
        if block_index >= block_count {
            return Err(ProtocolError::Block(block_index));
        }
        let chan0 = (words[6] & 0xffff_ffff) as u32;
        let expected_chan0 = u32::from(block_index) * u32::from(chan_count);
        if chan0 != expected_chan0 {
            return Err(ProtocolError::Chan0 {
                actual: chan0,
                expected: expected_chan0,
            });
        }
        if u32::from(nchan) != u32::from(block_count) * u32::from(chan_count) {
            return Err(ProtocolError::FrequencyShape);
        }
        let status = (words[10] & 0xffff_ffff) as u32;
        let pfb_taps = (words[10] >> 48) as u16;
        let spec_sample_rate_hz = (words[11] >> 32) as u32;
        let required_product_status = if version >= 4 {
            stage32_product_status_flags(spec_sample_rate_hz)
                .ok_or(ProtocolError::SampleRate(spec_sample_rate_hz))?
        } else {
            status & CONTRACT_STATUS_FLAGS
        };
        if status & SPEC_FFT_ONLY_FLAG != 0
            || status & SPEC_PFB_ACTIVE_FLAG == 0
            // SPEC7 bit 3 reflects a cumulative board counter. It cannot
            // identify a bad frame. Preserve it for observation diagnostics.
            || (version == 8 && status & 0xf800_0088 != 1 << 27)
            || (version != 7 && status & SPEC_PFB_OVERFLOW_FLAG != 0)
            || status & SPEC_PFB_DATA_HALT_FLAG != 0
            || status & CONTRACT_STATUS_FLAGS != required_product_status
            || (version >= 4 && pfb_taps != PFB_TAPS)
        {
            return Err(ProtocolError::Stage32Status(status));
        }
        let reserved = if payload_format == 0 { 0xfffe } else { 0x00fe };
        if words[11] & reserved != 0 {
            return Err(ProtocolError::ReservedNonZero);
        }
        let expected_half = block_index >= BLOCK_COUNT / 2;
        if (words[11] & 1 != 0) != expected_half {
            return Err(ProtocolError::HalfBand {
                block: block_index,
                actual: words[11] & 1 != 0,
            });
        }
        let sync = words[15] as u32;
        let mts_result_id = (words[15] >> 32) as u32;
        let signal_chain_tag = (words[14] >> 32) as u32;
        let epoch_mode = ((words[1] >> 16) & 0xffff) as u16;
        if epoch_mode > 2 {
            return Err(ProtocolError::Stage32Identity);
        }
        if version >= 3
            && version < 6
            && epoch_mode == 2
            && (words[2] == 0 || words[12] == 0 || mts_result_id == 0 || signal_chain_tag == 0)
        {
            return Err(ProtocolError::Stage32Identity);
        }
        if sync & SYNC_ERROR != 0
            || (version >= 3
                && version < 6
                && epoch_mode == 2
                && sync & REQUIRED_STAGE32_SYNC != REQUIRED_STAGE32_SYNC)
        {
            return Err(ProtocolError::Stage32SyncStatus(sync));
        }
        Ok(Self {
            version,
            board_id: (words[1] >> 48) as u16,
            epoch_mode: ((words[1] >> 16) & 0xffff) as u16,
            flags: (words[1] & 0xffff) as u16,
            unix_sec: words[2],
            pps_count: words[3],
            sample0: words[4],
            time_index: 0,
            frame_id: words[5],
            seq_no: (words[6] >> 32) as u32,
            chan0,
            chan_count,
            time_count,
            ninput,
            payload_format,
            scale_id: (words[8] >> 32) as u32,
            payload_bytes,
            product_id,
            nchan,
            block_index,
            block_count,
            pfb_taps,
            fft_shift: ((words[10] >> 32) & 0xffff) as u16,
            spec_status_flags: status,
            spec_sample_rate_hz,
            scale_mode: ((words[11] >> 16) & 0xffff) as u16,
            quant_clip_mask: (words[11] >> 8) as u8,
            spec_half_band: words[11] & 1 != 0,
            sync_generation: words[12],
            sync_observation_tag: words[13],
            sync_metadata: words[14],
            sync_status: words[15],
            correction_id: words[16],
            model_tag: words[17],
            effective_sample0: words[18],
            configuration_crc32: (words[19] >> 32) as u32,
            correction_flags: if version >= 4 { words[19] as u32 } else { 1 },
            model_reference_sample0: words[20],
            model_valid_until_sample0: if version >= 5 { words[21] } else { u64::MAX },
            source_epoch: words[22],
            source_model_id: words[23],
            independent: IndependentIdentity {
                receive_session_id: words[24],
                time_mapping_id: words[25],
                time_anchor_sample0: words[26],
                time_anchor_tai_seconds: words[27],
                time_anchor_tai_fraction_ns: words[28],
                source_reference_sample0: words[29],
                source_valid_until_sample0: words[30],
                independent_quality: words[31],
            },
        })
    }
    pub fn validate_datagram(
        datagram: &[u8],
        source_port: u16,
        destination_port: u16,
    ) -> Result<(Self, &[u8]), ProtocolError> {
        Self::validate_datagram_with_ports(
            datagram,
            source_port,
            destination_port,
            SOURCE_BASE_PORT,
            BASE_PORT,
        )
    }

    /// Payload validation is independent of deployment-specific UDP routes.
    pub fn decode_datagram(datagram: &[u8]) -> Result<(Self, &[u8]), ProtocolError> {
        let header = Self::decode(datagram)?;
        let expected = header.header_bytes() + header.payload_bytes as usize;
        if datagram.len() != expected {
            return Err(ProtocolError::DatagramLength {
                actual: datagram.len(),
                expected,
            });
        }
        Ok((header, &datagram[header.header_bytes()..]))
    }

    pub fn validate_datagram_with_ports(
        datagram: &[u8],
        source_port: u16,
        destination_port: u16,
        source_base_port: u16,
        destination_base_port: u16,
    ) -> Result<(Self, &[u8]), ProtocolError> {
        let header = Self::decode(datagram)?;
        let expected_len = header
            .header_bytes()
            .checked_add(header.payload_bytes as usize)
            .ok_or(ProtocolError::PayloadShape)?;
        if datagram.len() != expected_len {
            return Err(ProtocolError::DatagramLength {
                actual: datagram.len(),
                expected: expected_len,
            });
        }
        let expected_source = source_base_port
            .checked_add(header.block_index)
            .ok_or(ProtocolError::PortRange)?;
        if source_port != expected_source {
            return Err(ProtocolError::SourcePort {
                actual: source_port,
                expected: expected_source,
            });
        }
        let expected_destination = destination_base_port
            .checked_add(header.block_index)
            .ok_or(ProtocolError::PortRange)?;
        if destination_port != expected_destination {
            return Err(ProtocolError::DestinationPort {
                actual: destination_port,
                expected: expected_destination,
            });
        }
        Ok((header, &datagram[header.header_bytes()..]))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct CorrectionIdentity {
    pub correction_id: u64,
    pub model_tag: u64,
    pub effective_sample0: u64,
    pub configuration_crc32: u32,
    #[serde(default)]
    pub model_reference_sample0: u64,
    #[serde(default = "unbounded")]
    pub model_valid_until_sample0: u64,
    #[serde(default)]
    pub source_epoch: u64,
    #[serde(default)]
    pub source_model_id: u64,
    #[serde(default)]
    pub independent: IndependentIdentity,
}

fn unbounded() -> u64 {
    u64::MAX
}
impl Default for CorrectionIdentity {
    fn default() -> Self {
        Self {
            correction_id: 0,
            model_tag: 0,
            effective_sample0: 0,
            configuration_crc32: 0,
            model_reference_sample0: 0,
            model_valid_until_sample0: u64::MAX,
            source_epoch: 0,
            source_model_id: 0,
            independent: IndependentIdentity::default(),
        }
    }
}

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
    #[error("unsupported T510 version {0}")]
    Version(u16),
    #[error("unsupported Stage 32 SPEC sample rate {0} Hz")]
    SampleRate(u32),
    #[error("datagram length is {actual}, expected {expected}")]
    DatagramLength { actual: usize, expected: usize },
    #[error("invalid {field}: {actual}, expected {expected}")]
    Constant {
        field: &'static str,
        actual: u64,
        expected: u64,
    },
    #[error("reserved header words/bits must be zero")]
    ReservedNonZero,
    #[error("stream dimensions must be non-zero")]
    ZeroDimension,
    #[error("unsupported SPEC v{version} payload_format={format}, scale_mode={mode:#06x}")]
    Quantization { version: u16, format: u16, mode: u16 },
    #[error("payload dimensions do not match payload_bytes")]
    PayloadShape,
    #[error("frequency dimensions do not match nchan")]
    FrequencyShape,
    #[error("invalid block index {0}")]
    Block(u16),
    #[error("invalid chan0 {actual}, expected {expected}")]
    Chan0 { actual: u32, expected: u32 },
    #[error("source port {actual} does not match header; expected {expected}")]
    SourcePort { actual: u16, expected: u16 },
    #[error("destination port {actual} does not match header; expected {expected}")]
    DestinationPort { actual: u16, expected: u16 },
    #[error("UDP port range overflows u16")]
    PortRange,
    #[error("Stage 32 SPEC status 0x{0:08x} is not healthy for the selected sample rate")]
    Stage32Status(u32),
    #[error("Stage 32 block {block} half-band marker is {actual}")]
    HalfBand { block: u16, actual: bool },
    #[error("Stage 32 synchronization identity is incomplete")]
    Stage32Identity,
    #[error("Stage 32 synchronization status 0x{0:08x} is not healthy")]
    Stage32SyncStatus(u32),
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn v4_internal_epoch_and_correction_provenance() {
        let mut h = T510SpecHeader::new(1, 7, 9);
        h.epoch_mode = 1;
        h.unix_sec = 0;
        h.sync_generation = 0;
        h.sync_metadata = 0;
        h.sync_status = 0;
        h.correction_id = u64::MAX - 3;
        h.model_tag = 9007199254740999;
        h.effective_sample0 = 123456789;
        h.configuration_crc32 = 0xaabbccdd;
        let d = T510SpecHeader::decode(&h.encode()).unwrap();
        assert_eq!(d, h);
        assert!(d.correction_valid());
        h.correction_flags = 3;
        assert!(!T510SpecHeader::decode(&h.encode())
            .unwrap()
            .correction_valid());
    }

    #[test]
    fn rejects_legacy_header_instead_of_reading_payload_as_metadata() {
        let mut raw = T510SpecHeader::new(1, 0, 0).encode();
        raw[2] = 3;
        assert!(matches!(
            T510SpecHeader::decode(&raw),
            Err(ProtocolError::Constant {
                field: "header_bytes",
                ..
            })
        ));
    }

    #[test]
    fn stage32_160_golden_words_and_round_trip() {
        let mut header = T510SpecHeader::new(3, 15, 7);
        header.unix_sec = 1_784_000_000;
        header.pps_count = 9;
        header.scale_id = 0x1234_5678;
        let bytes = header.encode();
        let word =
            |index: usize| u64::from_le_bytes(bytes[index * 8..index * 8 + 8].try_into().unwrap());
        assert_eq!(word(0), 0x5435_3130_0005_00c0);
        assert_eq!(word(7), 0x0100_0001_0008_0000);
        assert_eq!(word(9), 0xf101_1000_000f_0010);
        assert_eq!(word(11) >> 32, u64::from(SPEC_SAMPLE_RATE_160_HZ));
        assert_eq!(header.sample0, 7 * u64::from(SAMPLE0_STRIDE_160_RAW));
        assert_eq!(T510SpecHeader::decode(&bytes).unwrap(), header);
    }

    #[test]
    fn stage32_320_golden_stride_and_status() {
        let header =
            T510SpecHeader::new_with_sample_rate(0, 8, 11, SPEC_SAMPLE_RATE_320_HZ).unwrap();
        assert_eq!(header.sample0, 11 * u64::from(SAMPLE0_STRIDE_320_RAW));
        assert_eq!(header.spec_status_flags, SPEC_PFB_ACTIVE_FLAG);
        assert!(header.spec_half_band);
        assert_eq!(T510SpecHeader::decode(&header.encode()).unwrap(), header);
    }

    #[test]
    fn validates_stage32_layout_and_ports() {
        let header = T510SpecHeader::new(1, 2, 3);
        let mut datagram = vec![0u8; HEADER_BYTES + header.payload_bytes as usize];
        datagram[..HEADER_BYTES].copy_from_slice(&header.encode());
        let (decoded, payload) = T510SpecHeader::validate_datagram(&datagram, 4010, 4310).unwrap();
        assert_eq!(decoded, header);
        assert_eq!(payload.len(), PAYLOAD_BYTES);
    }

    #[test]
    fn rejects_unhealthy_sync_wrong_pfb_mode_and_unknown_sample_rate() {
        let mut header = T510SpecHeader::new(0, 0, 0);
        header.sync_status |= u64::from(SYNC_ERROR);
        assert!(matches!(
            T510SpecHeader::decode(&header.encode()),
            Err(ProtocolError::Stage32SyncStatus(_))
        ));

        let mut wrong_pfb = T510SpecHeader::new(0, 0, 0);
        wrong_pfb.spec_status_flags = SPEC_PFB_ACTIVE_FLAG;
        assert!(matches!(
            T510SpecHeader::decode(&wrong_pfb.encode()),
            Err(ProtocolError::Stage32Status(_))
        ));

        let mut wrong_rate = T510SpecHeader::new(0, 0, 0);
        wrong_rate.spec_sample_rate_hz = 240_000_000;
        assert!(matches!(
            T510SpecHeader::decode(&wrong_rate.encode()),
            Err(ProtocolError::SampleRate(240_000_000))
        ));
    }

    #[test]
    fn rejects_illegal_payload_and_exposes_contract_mutation() {
        let header = T510SpecHeader::new(0, 0, 0);
        let mut short = vec![0u8; HEADER_BYTES + PAYLOAD_BYTES - 1];
        short[..HEADER_BYTES].copy_from_slice(&header.encode());
        assert!(matches!(
            T510SpecHeader::validate_datagram(&short, SOURCE_BASE_PORT, BASE_PORT),
            Err(ProtocolError::DatagramLength { .. })
        ));

        let a = T510SpecHeader::new(0, 0, 0).contract();
        let b = T510SpecHeader::new_with_sample_rate(0, 0, 0, SPEC_SAMPLE_RATE_320_HZ)
            .unwrap()
            .contract();
        assert_ne!(a, b);
    }

    #[test]
    fn sequence_wrap_preserves_fixed_flow_delta() {
        let a = T510SpecHeader::new(0, 15, u64::from(u32::MAX / 16));
        let b = T510SpecHeader::new(0, 15, u64::from(u32::MAX / 16) + 1);
        assert_eq!(b.seq_no.wrapping_sub(a.seq_no), 16);
        assert_eq!(b.frame_id - a.frame_id, 16);
        assert_eq!(b.sample0 - a.sample0, u64::from(SAMPLE0_STRIDE_160_RAW));
    }

    #[test]
    fn live_sync_bits_are_checked_but_not_frozen_as_identity() {
        let a = T510SpecHeader::new(0, 0, 0);
        let mut b = a;
        b.sync_status |= u64::from(SYNC_TIME_SEEN);
        assert_eq!(a.contract(), b.contract());
        T510SpecHeader::decode(&b.encode()).unwrap();
    }
}

#[cfg(test)]
mod independent_tests {
    use super::*;
    #[test]
    fn external_v6_does_not_depend_on_dac_and_all_identity_words_round_trip() {
        let mut h = T510SpecHeader::new_with_sample_rate(1, 0, 1, SPEC_SAMPLE_RATE_320_HZ).unwrap();
        h.version = 6;
        h.independent = IndependentIdentity {
            receive_session_id: (1 << 63) + 1,
            time_mapping_id: (1 << 63) + 9,
            independent_quality: 4 << 32,
            ..Default::default()
        };
        let encoded = h.encode();
        assert_eq!(encoded.len(), 256);
        let got = T510SpecHeader::decode(&encoded).unwrap();
        assert_eq!(got, h);
        assert!(got.correction_valid());
        h.source_epoch = 8;
        assert!(!h.correction_valid());
        h.source_model_id = 12;
        h.independent.independent_quality = (0x104 << 32) | 1;
        h.independent.source_reference_sample0 = h.sample0;
        h.independent.source_valid_until_sample0 = h.sample0 + 4096;
        assert!(h.correction_valid());
        h.sample0 += 4096;
        assert!(!h.correction_valid());
        assert!(T510SpecHeader::decode(&encoded[..255]).is_err());
    }
    #[test]
    fn v6_session_time_and_source_provenance_split_assembly_identity() {
        let mut h = T510SpecHeader::new(1, 0, 0);
        h.version = 6;
        h.independent = IndependentIdentity {
            receive_session_id: 1,
            time_mapping_id: 2,
            independent_quality: 4 << 32,
            ..Default::default()
        };
        let original = h.correction_identity();
        h.independent.time_mapping_id += 1;
        assert_ne!(original, h.correction_identity());
        h.independent.time_mapping_id -= 1;
        h.independent.receive_session_id += 1;
        assert_ne!(original, h.correction_identity());
        h.independent.independent_quality = 3 << 32;
        assert!(!h.correction_valid());
        h.independent.independent_quality = 1 << 32;
        assert!(!h.correction_valid());
    }
}

#[cfg(test)]
mod independent_golden {
    use super::*;
    #[test]
    fn decode_python_axis_fixture_with_nonzero_residue_and_large_identity() {
        let v: serde_json::Value =
            serde_json::from_str(include_str!("../tests/data/spec_v6_external.json")).unwrap();
        let bytes: Vec<u8> = v["words_hex"]
            .as_array()
            .unwrap()
            .iter()
            .flat_map(|s| {
                u64::from_str_radix(s.as_str().unwrap(), 16)
                    .unwrap()
                    .to_le_bytes()
            })
            .collect();
        let h = T510SpecHeader::decode(&bytes).unwrap();
        assert_eq!(h.independent.receive_session_id, (1 << 63) + 99);
        assert_eq!(h.sample0, (1 << 63) + 12);
        assert!(h.correction_valid());
        assert_eq!(h.encode(), bytes);
    }
}
