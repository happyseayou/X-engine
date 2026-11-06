//! Distinct units for packet loss, frame loss and alignment work.
use anyhow::{bail, Result};

#[derive(Debug, PartialEq, Eq)]
pub struct Alignment {
    pub discard_mask: u16,
    pub next_sample0: u64,
    pub missing_spectra: u64,
}

pub fn alignment(samples: &[u64; 16], expected: Option<u64>, stride: u64) -> Result<Alignment> {
    if stride == 0 {
        bail!("zero spectrum stride")
    }
    let high = *samples.iter().max().unwrap();
    let low = *samples.iter().min().unwrap();
    if samples.iter().any(|s| !(high - s).is_multiple_of(stride)) {
        bail!("frequency blocks have different sample0 residues")
    }
    if let Some(expected) = expected {
        if low < expected || !(high - expected).is_multiple_of(stride) {
            bail!("spectrum time moved backwards or left its sample grid")
        }
    }
    let discard_mask = samples.iter().enumerate().fold(0, |mask, (b, s)| {
        mask | if *s < high { 1u16 << b } else { 0 }
    });
    Ok(Alignment {
        discard_mask,
        next_sample0: high,
        missing_spectra: if discard_mask == 0 {
            expected.map_or(0, |e| (high - e) / stride)
        } else {
            0
        },
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn one_lost_block_packet_is_distinct_from_fifteen_alignment_discards() {
        for stride in [4096, 8192] {
            let expected = 3416 + stride;
            let mut heads = [expected; 16];
            heads[7] += stride;
            let a = alignment(&heads, Some(expected), stride).unwrap();
            assert_eq!(a.discard_mask.count_ones(), 15);
            assert_eq!(a.missing_spectra, 0);
            let a = alignment(&[expected + stride; 16], Some(expected), stride).unwrap();
            assert_eq!(a.discard_mask, 0);
            assert_eq!(a.missing_spectra, 1);
            // Legacy mixed sum: one missing UDP + one realignment iteration + one spectrum.
            assert_eq!(1 + 1 + a.missing_spectra, 3);
        }
    }
    #[test]
    fn legacy_306_does_not_identify_306_lost_packets() {
        let missing_per_block = 18;
        let a = alignment(&[3416 + 18 * 4096; 16], Some(3416), 4096).unwrap();
        assert_eq!(a.missing_spectra, 18);
        assert_eq!(missing_per_block * 16 + a.missing_spectra, 306);
        assert_eq!(missing_per_block * 16, 288);
    }
    #[test]
    fn startup_alignment_and_bad_grids_are_explicit() {
        assert_eq!(
            alignment(&[3416; 16], None, 8192).unwrap().missing_spectra,
            0
        );
        let mut samples = [3416; 16];
        samples[0] += 1;
        assert!(alignment(&samples, None, 8192).is_err());
        assert!(alignment(&[3416; 16], Some(3416 + 8192), 8192).is_err());
    }
}
