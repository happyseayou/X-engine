//! Count-weighted complex regression. Only reference rows enter these sums.
use num_complex::Complex64 as C;
use serde::{Deserialize, Serialize};

#[derive(Clone, Default, Serialize, Deserialize)]
pub struct Fit {
    pub rows: u64,
    pub weight: f64,
    pub u: C,
    pub uu: f64,
    pub y: C,
    pub uy: C,
    pub yy: f64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Estimate {
    pub k: C,
    pub q: C,
    pub static_u: Option<C>,
    pub rows: String,
    pub count: String,
    pub rms: f64,
    pub phase_diversity: f64,
}

/// Hot coefficients exclude the evidence strings and fit statistics.
#[derive(Clone, Copy, Debug)]
pub struct Coefficients {
    pub k: C,
    pub q: C,
    pub static_u: Option<C>,
}

impl Fit {
    pub fn add(&mut self, u: C, y: C, count: u64) {
        if count == 0 {
            return;
        }
        let n = count as f64;
        self.rows += 1;
        self.weight += n;
        self.u += n * u;
        self.uu += n * u.norm_sqr();
        self.y += n * y;
        self.uy += n * u.conj() * y;
        self.yy += n * y.norm_sqr();
    }
    pub fn coefficients(&self, min_rows: u64) -> Option<Coefficients> {
        if self.rows < min_rows || self.weight <= 0. {
            return None;
        }
        let u = self.u / self.weight;
        let y = self.y / self.weight;
        let d = (self.uu / self.weight - u.norm_sqr()).max(0.);
        let (k, q, static_u) = if d >= 0.05 {
            let k = (self.uy / self.weight - u.conj() * y) / d;
            (k, y - u * k, None)
        } else {
            // A single setting cannot distinguish a pre-rotation term from a
            // post-rotation term. Such a reference is valid only at that setting.
            if d > 1e-10 {
                return None;
            }
            (C::default(), y, Some(u))
        };
        Some(Coefficients { k, q, static_u })
    }
    /// Weighted least squares for V = g B. Never invert a smeared window.
    pub fn upstream(&self, min_rows: u64) -> Option<Coefficients> {
        if self.rows < min_rows || self.weight <= 0. || self.uu < 0.05 * self.weight {
            return None;
        }
        Some(Coefficients {
            k: self.uy / self.uu,
            q: C::default(),
            static_u: None,
        })
    }

    pub fn estimate(&self, min_rows: u64) -> Option<Estimate> {
        let Coefficients { k, q, static_u } = self.upstream(min_rows)?;
        let d = (self.uu / self.weight - (self.u / self.weight).norm_sqr()).max(0.);
        let rss = self.yy - 2. * (k.conj() * self.uy + q.conj() * self.y).re
            + k.norm_sqr() * self.uu
            + q.norm_sqr() * self.weight
            + 2. * (k * q.conj() * self.u).re;
        Some(Estimate {
            k,
            q,
            static_u,
            rows: self.rows.to_string(),
            count: (self.weight as u64).to_string(),
            rms: (rss.max(0.) / self.weight).sqrt(),
            phase_diversity: d,
        })
    }
}

impl Estimate {
    pub fn coefficients(&self) -> Coefficients {
        Coefficients {
            k: self.k,
            q: self.q,
            static_u: self.static_u,
        }
    }

}
impl Coefficients {
    pub fn predict(&self, u: C) -> Option<C> {
        if self.static_u.is_some_and(|s| (s - u).norm() > 1e-5) {
            return None;
        }
        Some(self.k * u + self.q)
    }
}

/// Sum an arithmetic sequence of phasors without iterating over spectra.
pub fn phasor_mean(phase: f64, step: f64, n: u64) -> C {
    let step =
        (step + std::f64::consts::PI).rem_euclid(std::f64::consts::TAU) - std::f64::consts::PI;
    let h = step / 2.;
    let gain = if h.abs() < 1e-12 {
        1.
    } else {
        (n as f64 * h).sin() / (n as f64 * h.sin())
    };
    C::from_polar(gain, phase + (n - 1) as f64 * h)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn separates_rotated_and_downstream_background_with_unequal_counts() {
        let (k, q) = (C::new(4., -3.), C::new(-0.7, 1.2));
        let mut f = Fit::default();
        for j in 0..31 {
            let u = C::from_polar(0.97, j as f64 * 0.327);
            f.add(u, k * u + q, 3 + j);
        }
        let e = f.coefficients(8).unwrap();
        assert!((e.k - k).norm() < 1e-12 && (e.q - q).norm() < 1e-12);
        assert!((e.predict(C::new(0., 1.)).unwrap() - (k * C::new(0., 1.) + q)).norm() < 1e-12);
    }
    #[test]
    fn static_fit_does_not_extrapolate_to_compensation() {
        let mut f = Fit::default();
        for _ in 0..8 {
            f.add(C::new(1., 0.), C::new(3., 2.), 16000);
        }
        let e = f.coefficients(8).unwrap();
        assert!(e.predict(C::new(0., 1.)).is_none());
    }
    #[test]
    fn upstream_fit_handles_tracking_and_rejects_cancelled_support() {
        let b = C::new(3., -2.);
        let mut f = Fit::default();
        let mut cancelled = Fit::default();
        for n in 1..=16 {
            let g = C::from_polar(0.8, 0.04 * n as f64);
            f.add(g, g * b, n);
            cancelled.add(C::default(), b, n);
        }
        assert!((f.estimate(8).unwrap().k - b).norm() < 1e-12);
        assert!(cancelled.estimate(8).is_none());
    }

    #[test]
    fn integrated_rotation_matches_arbitrary_angles_and_near_zero_rate() {
        for step in [0., 1e-14, 0.00037, -0.061, 7.1] {
            let n = 16000;
            let expected = (0..n)
                .map(|i| C::from_polar(1., 0.31 + i as f64 * step))
                .sum::<C>()
                / n as f64;
            assert!((phasor_mean(0.31, step, n) - expected).norm() < 2e-10);
        }
    }
}
