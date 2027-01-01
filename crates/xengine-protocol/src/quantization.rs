use super::*;

pub const PAYLOAD_FORMAT_IQ8: u16 = 1;
pub const PAYLOAD_FORMAT_IQ4: u16 = 2;
pub const QUANT_SCALE_MODE: u16 = 0x0101;

#[inline]
pub fn spec_payload_size(version: u16, format: u16, mode: u16) -> Result<usize, ProtocolError> {
    match (version, format, mode) {
        (2..=5, PAYLOAD_FORMAT_IQ16, _) => Ok(PAYLOAD_BYTES),
        (6..=8, PAYLOAD_FORMAT_IQ16, _) if mode != QUANT_SCALE_MODE => Ok(PAYLOAD_BYTES),
        (6..=8, PAYLOAD_FORMAT_IQ8 | PAYLOAD_FORMAT_IQ4, QUANT_SCALE_MODE) => Ok(if version >= 7 {
            PAYLOAD_BYTES
        } else {
            PAYLOAD_BYTES >> format
        }),
        _ => Err(ProtocolError::Quantization {
            version,
            format,
            mode,
        }),
    }
}

impl T510SpecHeader {
    pub fn shift_bits(&self) -> [u8; 8] {
        if self.payload_format == PAYLOAD_FORMAT_IQ16 {
            return [0; 8];
        }
        std::array::from_fn(|i| ((self.scale_id >> (4 * i)) & 15) as u8)
    }

    /// Sign extend raw quantized counts without applying the digital gain.
    /// A left shift here would overflow i16 and silently change visibility units.
    #[inline]
    pub fn expand_iq(&self, src: &[u8], dst: &mut [u8]) -> Result<(), ProtocolError> {
        if dst.len() != PAYLOAD_BYTES
            || src.len() * self.time_count as usize != self.payload_bytes as usize
            || src.len()
                != PAYLOAD_BYTES
                    .checked_shr(self.payload_format.into())
                    .ok_or(ProtocolError::PayloadShape)?
            || self.payload_bytes as usize
                != spec_payload_size(self.version, self.payload_format, self.scale_mode)?
        {
            return Err(ProtocolError::PayloadShape);
        }
        match self.payload_format {
            PAYLOAD_FORMAT_IQ16 => dst.copy_from_slice(src),
            PAYLOAD_FORMAT_IQ8 => {
                for (&x, out) in src.iter().zip(dst.chunks_exact_mut(2)) {
                    out.copy_from_slice(&(x as i8 as i16).to_le_bytes());
                }
            }
            PAYLOAD_FORMAT_IQ4 => {
                for (&x, out) in src.iter().zip(dst.chunks_exact_mut(4)) {
                    let i = ((x << 4) as i8 >> 4) as i16;
                    let q = (x as i8 >> 4) as i16;
                    out[..2].copy_from_slice(&i.to_le_bytes());
                    out[2..].copy_from_slice(&q.to_le_bytes());
                }
            }
            _ => return Err(ProtocolError::PayloadShape),
        }
        Ok(())
    }
}
