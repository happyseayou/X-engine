use crate::assembler::AssembledSpectrum;
#[cfg(test)]
use xengine_protocol::PAYLOAD_BYTES;
use xengine_protocol::{CHANNELS_PER_BLOCK, INPUTS_PER_BOARD};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PhysicalInput {
    pub board_slot: usize,
    pub lane: usize,
}

pub fn baseline_pairs(input_count: usize) -> Vec<(u16, u16)> {
    (0..input_count)
        .flat_map(|i| (i..input_count).map(move |j| (i as u16, j as u16)))
        .collect()
}

pub struct ReferenceAccumulator {
    input_map: Vec<PhysicalInput>,
    channels: usize,
    wire_inputs_per_board: usize,
    pairs: Vec<(u16, u16)>,
    pub visibility_sum: Vec<f64>,
    pub valid_count: Vec<u64>,
}

impl ReferenceAccumulator {
    pub fn new(board_count: usize) -> Self {
        let wire_inputs = usize::from(INPUTS_PER_BOARD);
        let input_map = (0..board_count)
            .flat_map(|board_slot| {
                (0..wire_inputs).map(move |lane| PhysicalInput { board_slot, lane })
            })
            .collect();
        Self::with_input_map(usize::from(CHANNELS_PER_BLOCK), wire_inputs, input_map)
    }

    pub fn with_input_map(
        channels: usize,
        wire_inputs_per_board: usize,
        input_map: Vec<PhysicalInput>,
    ) -> Self {
        let pairs = baseline_pairs(input_map.len());
        let cells = channels * pairs.len();
        Self {
            input_map,
            channels,
            wire_inputs_per_board,
            pairs,
            visibility_sum: vec![0.0; cells * 2],
            valid_count: vec![0; cells],
        }
    }

    pub fn pairs(&self) -> &[(u16, u16)] {
        &self.pairs
    }

    pub fn accumulate(&mut self, spectrum: &AssembledSpectrum) {
        assert_eq!(spectrum.channel_count, self.channels);
        assert_eq!(spectrum.wire_inputs_per_board, self.wire_inputs_per_board);
        for channel in 0..self.channels {
            for (baseline, &(i, j)) in self.pairs.iter().enumerate() {
                let input_i = self.input_map[usize::from(i)];
                let input_j = self.input_map[usize::from(j)];
                let (Some(payload_i), Some(payload_j)) = (
                    &spectrum.payloads[input_i.board_slot],
                    &spectrum.payloads[input_j.board_slot],
                ) else {
                    continue;
                };
                let (ai, bi) = decode(payload_i, channel, input_i.lane, self.wire_inputs_per_board);
                let (aj, bj) = decode(payload_j, channel, input_j.lane, self.wire_inputs_per_board);
                let cell = channel * self.pairs.len() + baseline;
                self.visibility_sum[cell * 2] += ai * aj + bi * bj;
                self.visibility_sum[cell * 2 + 1] += bi * aj - ai * bj;
                self.valid_count[cell] += 1;
            }
        }
    }
}

fn decode(payload: &[u8], channel: usize, input: usize, wire_inputs: usize) -> (f64, f64) {
    let offset = (channel * wire_inputs + input) * 4;
    let i = i16::from_le_bytes([payload[offset], payload[offset + 1]]) as f64;
    let q = i16::from_le_bytes([payload[offset + 2], payload[offset + 3]]) as f64;
    (i, q)
}

#[cfg(test)]
mod tests {
    use super::*;
    fn constant_payload(i: i16, q: i16) -> Box<[u8]> {
        let mut p = vec![0; PAYLOAD_BYTES].into_boxed_slice();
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
            seq_no: 0,
            frame_id: 0,
            payloads: vec![Some(constant_payload(1, 2).into()), None].into(),
            channel_count: usize::from(CHANNELS_PER_BLOCK),
            wire_inputs_per_board: usize::from(INPUTS_PER_BOARD),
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
