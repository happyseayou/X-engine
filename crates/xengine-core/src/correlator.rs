use crate::assembler::AssembledSpectrum;
use xengine_protocol::{CHANNELS_PER_BLOCK, INPUTS_PER_BOARD, PAYLOAD_BYTES};

pub fn baseline_pairs(input_count: usize) -> Vec<(u16, u16)> {
    (0..input_count)
        .flat_map(|i| (i..input_count).map(move |j| (i as u16, j as u16)))
        .collect()
}

pub struct ReferenceAccumulator {
    board_count: usize,
    pairs: Vec<(u16, u16)>,
    pub visibility_sum: Vec<f64>,
    pub valid_count: Vec<u64>,
}

impl ReferenceAccumulator {
    pub fn new(board_count: usize) -> Self {
        let pairs = baseline_pairs(board_count * usize::from(INPUTS_PER_BOARD));
        let cells = usize::from(CHANNELS_PER_BLOCK) * pairs.len();
        Self {
            board_count,
            pairs,
            visibility_sum: vec![0.0; cells * 2],
            valid_count: vec![0; cells],
        }
    }

    pub fn pairs(&self) -> &[(u16, u16)] {
        &self.pairs
    }

    pub fn accumulate(&mut self, spectrum: &AssembledSpectrum) {
        assert_eq!(spectrum.payloads.len(), self.board_count);
        for channel in 0..usize::from(CHANNELS_PER_BLOCK) {
            for (baseline, &(i, j)) in self.pairs.iter().enumerate() {
                let i = usize::from(i);
                let j = usize::from(j);
                let board_i = i / usize::from(INPUTS_PER_BOARD);
                let board_j = j / usize::from(INPUTS_PER_BOARD);
                let (Some(payload_i), Some(payload_j)) =
                    (&spectrum.payloads[board_i], &spectrum.payloads[board_j])
                else {
                    continue;
                };
                let (ai, bi) = decode(payload_i, channel, i % usize::from(INPUTS_PER_BOARD));
                let (aj, bj) = decode(payload_j, channel, j % usize::from(INPUTS_PER_BOARD));
                let cell = channel * self.pairs.len() + baseline;
                self.visibility_sum[cell * 2] += ai * aj + bi * bj;
                self.visibility_sum[cell * 2 + 1] += bi * aj - ai * bj;
                self.valid_count[cell] += 1;
            }
        }
    }
}

fn decode(payload: &[u8; PAYLOAD_BYTES], channel: usize, input: usize) -> (f64, f64) {
    let offset = (channel * usize::from(INPUTS_PER_BOARD) + input) * 4;
    let i = i16::from_le_bytes([payload[offset], payload[offset + 1]]) as f64;
    let q = i16::from_le_bytes([payload[offset + 2], payload[offset + 3]]) as f64;
    (i, q)
}

#[cfg(test)]
mod tests {
    use super::*;
    fn constant_payload(i: i16, q: i16) -> Box<[u8; PAYLOAD_BYTES]> {
        let mut p = Box::new([0; PAYLOAD_BYTES]);
        for chunk in p.chunks_exact_mut(4) {
            chunk[..2].copy_from_slice(&i.to_le_bytes());
            chunk[2..].copy_from_slice(&q.to_le_bytes());
        }
        p
    }
    #[test]
    fn conjugation_and_baseline_selective_counts() {
        let s = AssembledSpectrum {
            block_index: 0,
            sample0: 0,
            board_ids: vec![0, 1],
            payloads: vec![Some(constant_payload(1, 2)), None],
            complete: false,
        };
        let mut acc = ReferenceAccumulator::new(2);
        acc.accumulate(&s);
        let cross_0_1 = 1;
        assert_eq!(acc.visibility_sum[cross_0_1 * 2], 5.0);
        assert_eq!(acc.visibility_sum[cross_0_1 * 2 + 1], 0.0);
        let pair_0_8 = acc.pairs.iter().position(|&p| p == (0, 8)).unwrap();
        assert_eq!(acc.valid_count[pair_0_8], 0);
    }
}
