use super::*;

/// One physical UDP packet. No heap allocation on the receive path.
#[derive(Clone, Debug)]
pub struct SpecGroup {
    slots: [T510SpecHeader; 4],
}

impl SpecGroup {
    pub fn headers(&self) -> &[T510SpecHeader] {
        &self.slots[..self.slots[0].time_count as usize]
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, ProtocolError> {
        let (mut words, base) = T510SpecHeader::decode_base(bytes)?;
        if bytes.len() < base.header_bytes() {
            return Err(ProtocolError::TruncatedHeader(bytes.len()));
        }
        let mut group = Self { slots: [base; 4] };
        if base.time_count > 1 {
            let stride = u64::from(
                stage32_sample0_stride_raw(base.spec_sample_rate_hz)
                    .ok_or(ProtocolError::SampleRate(base.spec_sample_rate_hz))?,
            );
            for (i, desc) in bytes[256..base.header_bytes()]
                .chunks_exact(128)
                .enumerate()
            {
                let d: [u64; 16] = std::array::from_fn(|k| {
                    u64::from_le_bytes(desc[k * 8..k * 8 + 8].try_into().unwrap())
                });
                words[1] = (words[1] & !0xffff_ffff) | u64::from(d[0] as u32);
                words[15] = (words[15] & !0xffff_ffff) | (d[0] >> 32);
                words[2..4].copy_from_slice(&d[1..3]);
                words[4] = base
                    .sample0
                    .checked_add((i + 1) as u64 * stride)
                    .ok_or(ProtocolError::PayloadShape)?;
                words[10..12].copy_from_slice(&d[3..5]);
                words[16..24].copy_from_slice(&d[5..13]);
                words[29..32].copy_from_slice(&d[13..]);
                let mut h = T510SpecHeader::from_words(&words, base.version)?;
                h.time_index = (i + 1) as u16;
                if h.spec_sample_rate_hz != base.spec_sample_rate_hz
                    || h.fft_shift != base.fft_shift
                    || h.scale_mode != base.scale_mode
                    || h.epoch_mode != base.epoch_mode
                {
                    return Err(ProtocolError::PayloadShape);
                }
                group.slots[i + 1] = h;
            }
        }
        Ok(group)
    }

    pub fn datagram(bytes: &[u8]) -> Result<(Self, &[u8]), ProtocolError> {
        let group = Self::decode(bytes)?;
        let h = &group.slots[0];
        let expected = h.header_bytes() + h.payload_bytes as usize;
        if bytes.len() != expected {
            return Err(ProtocolError::DatagramLength {
                actual: bytes.len(),
                expected,
            });
        }
        let data = &bytes[h.header_bytes()..];
        Ok((group, data))
    }

    /// Build a complete wire header, checking shared fields and derived times.
    pub fn encode(headers: &[T510SpecHeader]) -> Result<Vec<u8>, ProtocolError> {
        let first = headers.first().ok_or(ProtocolError::PayloadShape)?;
        if headers.len() != first.time_count as usize || headers.len() > 4 {
            return Err(ProtocolError::PayloadShape);
        }
        let mut bytes = first.encode();
        for h in &headers[1..] {
            if h.version < 7 || h.version != first.version {
                return Err(ProtocolError::PayloadShape);
            }
            let b = h.encode();
            for part in [
                &b[8..12],
                &b[120..124],
                &b[16..32],
                &b[80..96],
                &b[128..192],
                &b[232..256],
            ] {
                bytes.extend_from_slice(part);
            }
        }
        if Self::decode(&bytes)?.headers() != headers {
            return Err(ProtocolError::PayloadShape);
        }
        Ok(bytes)
    }
}

impl T510SpecHeader {
    /// Compare two blocks of the same board at the same science time.
    #[inline]
    pub fn same_spectrum_group(&self, other: &Self) -> bool {
        if self.version != other.version || self.quality_masks()[..2] != other.quality_masks()[..2] { return false; }
        self.version < 7
            || (self.time_index == other.time_index
                && self.frame_id / u64::from(BLOCK_COUNT)
                    == other.frame_id / u64::from(BLOCK_COUNT)
                && self.seq_no.wrapping_sub(u32::from(self.block_index))
                    == other.seq_no.wrapping_sub(u32::from(other.block_index)))
    }
}
