//! Reproducible offline CUDA capacity checks for the actual node ring backends.
use super::*;
use crate::net::Ring;
use xengine_gpu::{RingInput, RingMemory};
fn value(t: usize, block: usize, board: usize, lane: usize, ch: usize, part: usize) -> i16 {
    match (t + block + board + lane + ch + part) % 11 {
        0 => i16::MIN,
        1 => i16::MAX,
        _ => {
            (t * 317 + block * 101 + board * 173 + lane * 751 + ch * 43 + part * 2221) as u16 as i16
        }
    }
}
pub(super) fn profiles(memory: RingMemory) -> Result<Vec<Value>> {
    let mut reports = Vec::new();
    for (inputs, blocks) in [(1usize, 16usize), (8, 16), (32, 4), (64, 2), (128, 1)] {
        let boards = inputs.div_ceil(8);
        let spectra = 512;
        let rings = (0..boards * blocks)
            .map(|_| Ring::new(520))
            .collect::<Result<Vec<_>>>()?;
        for (index, ring) in rings.iter().enumerate() {
            ring.producer.store(515, Ordering::Relaxed);
            ring.consumer.store(515, Ordering::Relaxed);
            let mut bytes = vec![0; 8192];
            for t in 0..spectra {
                for ch in 0..256 {
                    for lane in 0..8 {
                        for part in 0..2 {
                            let offset = (ch * 16 + lane * 2 + part) * 2;
                            bytes[offset..offset + 2].copy_from_slice(
                                &value(t, index / boards, index % boards, lane, ch, part)
                                    .to_le_bytes(),
                            );
                        }
                    }
                }
                ring.push(
                    Header::new_with_sample_rate(
                        (index % boards) as u16,
                        (index / boards) as u16,
                        t as u64,
                        320_000_000,
                    )?,
                    &bytes,
                )?;
            }
        }
        let mapped = rings
            .iter()
            .map(|r| r.map_gpu())
            .collect::<Result<Vec<_>>>()?;
        let mapping = (0..inputs)
            .rev()
            .map(|i| RingInput {
                board: (i / 8) as u32,
                lane: (i % 8) as u32,
            })
            .collect::<Vec<_>>();
        let views = rings
            .iter()
            .zip(&mapped)
            .map(|(r, m)| {
                let mut v = r.gpu_view(m);
                if memory == RingMemory::Staged {
                    v.base = m.host_address();
                }
                v
            })
            .collect::<Vec<_>>();
        let mut gpu = GpuCorrelator::new(spectra, blocks * 256, inputs)?;
        let mut masks = vec![1; boards * blocks];
        masks[boards * blocks - 1] = 0;
        let check = 17;
        let actual =
            unsafe { gpu.correlate_node_rings(&views, &masks, boards, &mapping, check, memory)? };
        for block in 0..blocks {
            let mut iq = Vec::new();
            let mut valid = Vec::new();
            for t in 0..check {
                valid.extend(
                    mapping
                        .iter()
                        .map(|i| masks[block * boards + i.board as usize]),
                );
                for ch in 0..256 {
                    for i in &mapping {
                        for part in 0..2 {
                            iq.push(value(t, block, i.board as usize, i.lane as usize, ch, part));
                        }
                    }
                }
            }
            let expected = xengine_core::node::correlate_exact(&iq, &valid, check, 256, inputs)?;
            let cells = 256 * inputs * (inputs + 1) / 2;
            ensure!(
                actual.0[block * cells * 2..(block + 1) * cells * 2] == expected.0
                    && actual.1[block * cells..(block + 1) * cells] == expected.1,
                "mapped/staged integer oracle mismatch: {inputs} inputs block {block}"
            );
        }
        masks.fill(0);
        let empty =
            unsafe { gpu.correlate_node_rings(&views, &masks, boards, &mapping, check, memory)? };
        ensure!(
            empty.0.iter().all(|n| *n == 0) && empty.1.iter().all(|n| *n == 0),
            "node GPU retained invalid products"
        );
        masks.fill(1);
        let began = Instant::now();
        let mut total = 0;
        while began.elapsed() < Duration::from_secs(2) {
            unsafe {
                gpu.correlate_node_rings(&views, &masks, boards, &mapping, spectra, memory)?;
            }
            total += spectra;
        }
        let multiple = total as f64 / began.elapsed().as_secs_f64() / 78125.;
        reports.push(json!({"inputs":inputs,"boards":boards,"blocks_per_node":blocks,"channels":blocks*256,"memory_mode":memory.name(),"exact_integer_oracle":"PASS","realtime_multiple":multiple,"status":if multiple>=1.2{"PASS"}else{"INSUFFICIENT_CAPACITY"},"required":inputs<=64}));
    }
    Ok(reports)
}
