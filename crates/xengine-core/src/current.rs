//! Exact, data-time based products for the current single-board pipeline.
use serde::{Deserialize, Serialize};
use xengine_protocol::CorrectionIdentity;

pub const RAW_HZ: u64 = 320_000_000;
pub const BUCKET_TICKS: u64 = RAW_HZ / 10;
pub const CHANNELS: usize = 4096;
pub const INPUTS: usize = 8;
pub const PRODUCTS: usize = 36;
pub const CELLS: usize = CHANNELS * PRODUCTS;

pub fn pair_index(a: usize, b: usize) -> usize {
    let (a, b) = (a.min(b), a.max(b));
    a * 8 - a * (a.saturating_sub(1)) / 2 + b - a
}
pub fn pair_list() -> Vec<(usize, usize)> {
    (0..8).flat_map(|a| (a..8).map(move |b| (a, b))).collect()
}
pub fn wrap(x: f64) -> f64 {
    (x + 180.).rem_euclid(360.) - 180.
}
pub fn frequency(bin: usize, rate: u32) -> f64 {
    let k = if bin < 2048 {
        bin as i32
    } else {
        bin as i32 - 4096
    };
    f64::from(k) * f64::from(rate) / 4096.
}
pub fn theoretical(phase: f64, delay_ns: f64, bin: usize, rate: u32) -> f64 {
    wrap(phase - 360. * frequency(bin, rate) * delay_ns / 1e9)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Grid {
    pub epoch: u64,
    pub stride: u64,
}
impl Grid {
    pub fn new(epoch: u64, rate: u32) -> Result<Self, String> {
        let stride = match rate {
            320_000_000 => 4096,
            160_000_000 => 8192,
            _ => return Err("unsupported sample rate".into()),
        };
        Ok(Self { epoch, stride })
    }
    pub fn bucket(&self, sample: u64) -> Result<u64, String> {
        if sample < self.epoch || !(sample - self.epoch).is_multiple_of(self.stride) {
            return Err("sample0 is outside the locked spectrum grid".into());
        }
        Ok((sample - self.epoch) / BUCKET_TICKS)
    }
    pub fn start(&self, id: u64) -> u64 {
        self.epoch + id * BUCKET_TICKS
    }
    pub fn expected(&self, id: u64) -> u64 {
        ((id + 1) * BUCKET_TICKS).div_ceil(self.stride) - (id * BUCKET_TICKS).div_ceil(self.stride)
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct NativeProduct {
    pub bucket: u64,
    pub sample0_start: u64,
    pub sample0_end: u64,
    pub first_sample0: u64,
    pub last_sample0: u64,
    pub rate_hz: u32,
    pub board_id: u16,
    pub model: CorrectionIdentity,
    pub sum: Vec<i64>,
    pub n_valid: Vec<u64>,
    pub invalid_frames: u64,
    #[serde(default)]
    pub invalid_correction_flags: u32,
    pub expected_frames: u64,
    pub flags: u32,
    /// Exact accepted frame times: [first sample0, count], stepped by the rate's FFT stride.
    #[serde(default)]
    pub valid_ranges: Vec<[u64; 2]>,
}
impl NativeProduct {
    pub fn new(grid: Grid, id: u64, rate: u32, board: u16, model: CorrectionIdentity) -> Self {
        Self {
            bucket: id,
            sample0_start: grid.start(id),
            sample0_end: grid.start(id + 1),
            first_sample0: 0,
            last_sample0: 0,
            rate_hz: rate,
            board_id: board,
            model,
            sum: vec![0; CELLS * 2],
            n_valid: vec![0; CELLS],
            invalid_frames: 0,
            invalid_correction_flags: 0,
            expected_frames: grid.expected(id),
            flags: 0,
            valid_ranges: Vec::new(),
        }
    }
    pub fn add_gpu(
        &mut self,
        values: &[f64],
        counts: &[u64],
        first: u64,
        last: u64,
    ) -> Result<(), String> {
        if values.len() != self.sum.len() || counts.len() != self.n_valid.len() {
            return Err("GPU output shape mismatch".into());
        }
        let stride = if self.rate_hz == 160_000_000 {
            8192
        } else {
            4096
        };
        if last < first || !(last - first).is_multiple_of(stride) {
            return Err("GPU batch time grid mismatch".into());
        }
        let frames = (last - first) / stride + 1;
        if counts.iter().any(|&n| n != frames) {
            return Err("current SPEC requires all-input valid batch counts".into());
        }
        let was_empty = self.valid_ranges.is_empty();
        append_range(&mut self.valid_ranges, [first, frames], stride)?;
        for (a, &v) in self.sum.iter_mut().zip(values) {
            if !v.is_finite() || v.fract() != 0. || v.abs() > ((1u64 << 53) as f64) {
                return Err("GPU returned a non-exact integer".into());
            }
            *a = a.checked_add(v as i64).ok_or("integer sum overflow")?
        }
        for (a, &n) in self.n_valid.iter_mut().zip(counts) {
            *a = a.checked_add(n).ok_or("valid count overflow")?
        }
        if was_empty {
            self.first_sample0 = first
        }
        self.last_sample0 = last;
        Ok(())
    }
    pub fn mean(&self, bin: usize, a: usize, b: usize) -> Option<(f64, f64)> {
        let k = bin * 36 + pair_index(a, b);
        let n = self.n_valid[k];
        if n == 0 {
            return None;
        }
        let re = self.sum[2 * k] as f64 / n as f64;
        let im = self.sum[2 * k + 1] as f64 / n as f64;
        Some((re, if a <= b { im } else { -im }))
    }
    pub fn power(&self, bin: usize, a: usize) -> Option<f64> {
        self.mean(bin, a, a).map(|v| v.0)
    }
    pub fn coherence(&self, bin: usize, a: usize, b: usize) -> Option<f64> {
        let (r, i) = self.mean(bin, a, b)?;
        let d = (self.power(bin, a)? * self.power(bin, b)?).sqrt();
        if d <= 0. {
            None
        } else {
            Some(r.hypot(i) / d)
        }
    }
    pub fn phase(&self, bin: usize, a: usize, b: usize) -> Option<f64> {
        self.mean(bin, a, b).map(|(r, i)| i.atan2(r).to_degrees())
    }
    pub fn snr(&self, bin: usize, a: usize) -> Option<f64> {
        let signal = self.power(bin, a)?;
        let mut noise = Vec::new();
        for d in -16i32..=16 {
            if d.abs() > 2 {
                if let Some(p) = self.power((bin as i32 + d).rem_euclid(4096) as usize, a) {
                    if p > 0. {
                        noise.push(p)
                    }
                }
            }
        }
        noise.sort_by(f64::total_cmp);
        let n = *noise.get(noise.len() / 2)?;
        Some(10. * (signal / n).log10())
    }
}

fn append_range(ranges: &mut Vec<[u64; 2]>, range: [u64; 2], stride: u64) -> Result<(), String> {
    if range[1] == 0 {
        return Err("empty valid time range".into());
    }
    if let Some(prior) = ranges.last_mut() {
        let end = prior[0]
            .checked_add(prior[1].checked_mul(stride).ok_or("time range overflow")?)
            .ok_or("time range overflow")?;
        if range[0] < end {
            return Err("overlapping valid time ranges".into());
        }
        if range[0] == end {
            prior[1] = prior[1]
                .checked_add(range[1])
                .ok_or("valid range count overflow")?;
            return Ok(());
        }
    }
    ranges.push(range);
    Ok(())
}

pub fn merge(rows: &[NativeProduct]) -> Result<NativeProduct, String> {
    let mut r = rows.first().ok_or("no products to merge")?.clone();
    for x in &rows[1..] {
        if x.model != r.model
            || x.rate_hz != r.rate_hz
            || x.board_id != r.board_id
            || x.sample0_start != r.sample0_end
        {
            return Err("cannot merge mixed identities or noncontiguous products".into());
        }
        for (a, b) in r.sum.iter_mut().zip(&x.sum) {
            *a = a.checked_add(*b).ok_or("integer sum overflow")?
        }
        for (a, b) in r.n_valid.iter_mut().zip(&x.n_valid) {
            *a = a.checked_add(*b).ok_or("valid count overflow")?
        }
        r.sample0_end = x.sample0_end;
        if !x.valid_ranges.is_empty() {
            if r.valid_ranges.is_empty() {
                r.first_sample0 = x.first_sample0;
            }
            r.last_sample0 = x.last_sample0;
        }
        for &range in &x.valid_ranges {
            append_range(
                &mut r.valid_ranges,
                range,
                if r.rate_hz == 160_000_000 { 8192 } else { 4096 },
            )?;
        }
        r.invalid_frames += x.invalid_frames;
        r.invalid_correction_flags |= x.invalid_correction_flags;
        r.expected_frames += x.expected_frames;
        r.flags |= x.flags;
    }
    Ok(r)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn all_pairs_unique_and_orientation() {
        let p = pair_list();
        assert_eq!(p.len(), 36);
        for (i, (a, b)) in p.into_iter().enumerate() {
            assert_eq!(pair_index(a, b), i);
            assert_eq!(pair_index(b, a), i)
        }
    }
    #[test]
    fn buckets_follow_real_nonzero_grid_at_both_rates() {
        for rate in [160_000_000, 320_000_000] {
            let g = Grid::new(3416, rate).unwrap();
            let total: (u64, u64) = (0..10)
                .map(|i| (g.expected(i), 0))
                .fold((0, 0), |a, b| (a.0 + b.0, 0));
            assert_eq!(total.0, RAW_HZ.div_ceil(g.stride));
            for n in 0..100_000 {
                let t = g.epoch + n * g.stride;
                let id = g.bucket(t).unwrap();
                assert!(t >= g.start(id) && t < g.start(id + 1));
            }
        }
    }
    #[test]
    fn positive_target_phase_is_conjugate_of_stored_pair() {
        let g = Grid::new(17, 320_000_000).unwrap();
        let mut r = NativeProduct::new(g, 0, 320_000_000, 1, CorrectionIdentity::default());
        let k = 256 * 36 + pair_index(0, 1);
        r.sum[2 * k + 1] = -100;
        r.n_valid[k] = 1;
        assert_eq!(r.phase(256, 0, 1), Some(-90.));
        assert_eq!(r.phase(256, 1, 0), Some(90.));
    }
    #[test]
    fn merge_is_exact_and_rejects_models() {
        let g = Grid::new(3416, 160_000_000).unwrap();
        let mut rows: Vec<_> = (0..10)
            .map(|i| NativeProduct::new(g, i, 160_000_000, 1, CorrectionIdentity::default()))
            .collect();
        for r in &mut rows {
            r.sum[0] = i64::from(i32::MAX) + 1;
            r.n_valid[0] = r.expected_frames;
        }
        let m = merge(&rows).unwrap();
        assert_eq!(m.sum[0], (i64::from(i32::MAX) + 1) * 10);
        assert_eq!(m.n_valid[0], 39063);
        rows[1].model.correction_id = 1;
        assert!(merge(&rows).is_err());
    }
    #[test]
    fn valid_ranges_preserve_zero_origin_and_excluded_interior_frames() {
        let g = Grid::new(0, 320_000_000).unwrap();
        let mut r = NativeProduct::new(g, 0, 320_000_000, 1, CorrectionIdentity::default());
        let values = vec![0.; CELLS * 2];
        let counts = vec![1; CELLS];
        for sample in [0, 4096, 12288] {
            r.add_gpu(&values, &counts, sample, sample).unwrap();
        }
        assert_eq!(r.valid_ranges, vec![[0, 2], [12288, 1]]);
        assert_eq!(r.first_sample0, 0);
        assert_eq!(r.last_sample0, 12288);
        assert!(r.add_gpu(&values, &counts, 4096, 4096).is_err());
    }
    #[test]
    fn signed_bins_and_both_rate_delay_conventions() {
        assert_eq!(frequency(0, 320000000), 0.);
        assert_eq!(frequency(2048, 320000000), -160000000.);
        assert_eq!(frequency(4095, 320000000), -78125.);
        assert!((theoretical(0., 1., 256, 320000000) + 7.2).abs() < 1e-10);
        assert!((theoretical(0., 1., 3840, 320000000) - 7.2).abs() < 1e-10);
        assert!((theoretical(0., 6.25, 512, 160000000) + 45.).abs() < 1e-10);
        assert_eq!(theoretical(90., 0., 512, 160000000), 90.);
    }
}
