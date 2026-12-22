use super::*;
use compute::ORIGIN;
const N: usize = 4096;
fn median(v: &mut [f64]) -> f64 {
    let n = v.len() / 2;
    *v.select_nth_unstable_by(n, f64::total_cmp).1
}
fn spikes(x: &[f64], bins: &[u32]) -> Vec<f64> {
    (0..x.len())
        .map(|i| {
            let mut v = [0.; 65];
            let mut n = 0;
            for j in i.saturating_sub(32)..(i + 33).min(x.len()) {
                if x[j] > 0. && signed(bins[j]).abs_diff(signed(bins[i])) <= 32 {
                    v[n] = x[j];
                    n += 1;
                }
            }
            if n < 16 {
                return 0.;
            }
            let m = median(&mut v[..n]);
            for t in &mut v[..n] {
                *t = (*t - m).abs();
            }
            (x[i] - m) / (1.4826 * median(&mut v[..n]).max(m * 1e-5))
        })
        .collect()
}
fn signed(b: u32) -> i32 {
    (b as i32 + 2048) % 4096 - 2048
}
fn peak(x: &[C], bins: &[u32]) -> Option<i32> {
    let mut a = vec![C::default(); N];
    let lo = bins.iter().copied().map(signed).min()?;
    let span = bins.iter().copied().map(signed).max()? - lo;
    if span < 16 {
        return None;
    }
    for (&b, &z) in bins.iter().zip(x) {
        let i = (b as usize).reverse_bits() >> (usize::BITS - 12);
        a[i] = z
            * (std::f64::consts::PI * (signed(b) - lo) as f64 / span as f64)
                .sin()
                .powi(2);
    }
    for p in 0..12 {
        let h = 1 << p;
        let r = C::from_polar(1., -std::f64::consts::PI / h as f64);
        for chunk in a.chunks_exact_mut(2 * h) {
            let mut w = C::new(1., 0.);
            for i in 0..h {
                let t = w * chunk[i + h];
                chunk[i + h] = chunk[i] - t;
                chunk[i] += t;
                w *= r;
            }
        }
    }
    let mut v: Vec<_> = a.iter().map(|z| z.norm()).collect();
    let i = (0..N).max_by(|&i, &j| v[i].total_cmp(&v[j]))?;
    (v[i] > 6. * median(&mut v)).then(|| signed(i as u32))
}
#[derive(Default)]
pub(super) struct Model {
    pub omitted: Vec<Vec<bool>>,
    pub quarter: usize,
    pub history: BTreeMap<usize, [Fit; 4]>,
    pub review: BTreeMap<usize, Value>,
    pub components: Vec<Value>,
    pub candidates: Vec<Value>,
    pub modes: Vec<Vec<Vec<C>>>,
    pub accepted: Vec<Vec<bool>>,
    pub gains: Vec<Vec<[f64; 3]>>,
    pub current: Vec<Vec<f64>>,
    pub covered: Vec<bool>,
}
impl Model {
    pub fn score(&mut self, p: usize, ch: usize, u: C, y: C, power: f64) {
        if power <= 0. || self.omitted[p][ch] {
            return;
        }
        let terms = &self.modes[p];
        // Lower-bound the gain for any subset of other retained modes.
        // For each pair charge only constructive interference, never
        // credit cancellation against a mode that may fail verification.
        self.covered[p] = true;
        for (i, v) in terms.iter().enumerate() {
            let z = v[ch] * u;
            let overlap = if terms.len() < 2 {
                0.
            } else {
                terms
                    .iter()
                    .enumerate()
                    .filter(|(j, _)| *j != i)
                    .map(|(_, q)| (z.conj() * q[ch] * u).re.max(0.))
                    .sum::<f64>()
            };
            self.current[p][i] +=
                (2. * (y.conj() * z).re - z.norm_sqr() - overlap) / (power * power);
        }
    }
    pub fn finish_row(&mut self) {
        for ((row, gains), covered) in self
            .current
            .iter_mut()
            .zip(&mut self.gains)
            .zip(&mut self.covered)
        {
            for (d, g) in row.iter_mut().zip(gains) {
                if *covered {
                    g[0] += 1.;
                    g[1] += *d;
                    g[2] += *d * *d;
                }
                *d = 0.;
            }
            *covered = false;
        }
    }
    pub fn decide(&mut self, min: u64) {
        for (p, g) in self.gains.iter().enumerate() {
            for (i, &[n, s, ss]) in g.iter().enumerate() {
                let pass =
                    n >= min.max(2) as f64 && s > 3. * ((n * ss - s * s).max(0.) / (n - 1.)).sqrt();
                self.accepted[p][i] = pass;
                let v = &mut self.components[p]["modes"][i];
                v["passed"] = json!(pass);
                v["rows"] = json!(n as u64);
                v["gain"] = json!(s);
            }
        }
    }
}
pub(super) fn solve(
    a: Grid<Fit>,
    b: Grid<Fit>,
    power: [Vec<f64>; 2],
    bins: Vec<u32>,
    pairs: Vec<[usize; 2]>,
    min: u64,
    fs: f64,
    center: f64,
    threshold: f64,
) -> (Grid<Fit>, Model) {
    let mut m = Model::default();
    let size = bins.len();
    let width = pairs.len();
    let hz = |i: usize| center + signed(bins[i]) as f64 * fs / N as f64;
    let mut auto = vec![];
    for (input, (x, y)) in power[0].chunks(size).zip(power[1].chunks(size)).enumerate() {
        let mut mask = spikes(x, &bins)
            .into_iter()
            .map(|s| s > threshold)
            .collect::<Vec<_>>();
        for (i, (flag, other)) in mask.iter_mut().zip(spikes(y, &bins)).enumerate() {
            *flag &= other > threshold;
            if *flag {
                m.candidates
                    .push(json!({"input":input,"bin":bins[i],"hz":hz(i),"power":x[i],"repeat":2}));
            }
        }
        auto.push(mask);
    }
    let sigma = 2e6 * N as f64 / fs;
    let radius = (sigma * 3.).ceil() as usize;
    let kernel: Vec<_> = (0..=radius)
        .map(|d| (-0.5 * (d as f64 / sigma).powi(2)).exp())
        .collect();
    let tol = (N as f64 / size as f64).ceil() as i32;
    for (p, &pair) in pairs.iter().enumerate() {
        let read = |grid: &Grid<Fit>| {
            (0..size)
                .map(|i| {
                    grid.get(i * width + p, ORIGIN)
                        .and_then(|f| f.upstream(min))
                        .map(|c| c.k)
                        .unwrap_or_default()
                })
                .collect::<Vec<_>>()
        };
        let mut x = read(&a);
        let mut y = read(&b);
        let detect = |v: &[C]| spikes(&v.iter().map(|z| z.norm()).collect::<Vec<_>>(), &bins);
        let ma = detect(&x);
        let mb = detect(&y);
        let mut valid = vec![true; size];
        for i in 0..size {
            let inherited = pair.iter().any(|&j| auto[j][i]);
            if ma[i] > threshold && mb[i] > threshold && !inherited {
                m.candidates.push(json!({"pair":pair,"bin":bins[i],"hz":hz(i),"amplitude":x[i].norm(),"repeat":2}));
            }
            if inherited
                || ma[i] > threshold
                || mb[i] > threshold
                || x[i].norm() == 0.
                || y[i].norm() == 0.
            {
                if x[i].norm() > 0. && y[i].norm() > 0. {
                    m.history.insert(i * width + p, Default::default());
                    m.review.insert(i*width+p,json!({"pair":pair,"bin":bins[i],"a":x[i],"b":y[i],"sigma_a":ma[i],"sigma_b":mb[i],"threshold":threshold,"inherited":inherited,"supported":false,"eligible":false}));
                }
                valid[i] = false;
                x[i] = C::default();
                y[i] = C::default();
            }
        }
        let mut modes: Vec<Vec<C>> = vec![];
        let mut info = vec![];
        let mut delays = Vec::<i32>::new();
        for _ in 0..4 {
            let (Some(k), Some(l)) = (peak(&x, &bins), peak(&y, &bins)) else {
                break;
            };
            if (k - l).abs() > tol || delays.iter().any(|d| (k - d).abs() <= 2 * tol) {
                break;
            }
            let phase: Vec<_> = bins
                .iter()
                .map(|&bin| {
                    C::from_polar(
                        1.,
                        std::f64::consts::TAU * k as f64 * signed(bin) as f64 / N as f64,
                    )
                })
                .collect();
            let base: Vec<_> = (0..size).map(|i| x[i] * phase[i].conj()).collect();
            let mut z = vec![C::default(); size];
            for i in 0..size {
                if !valid[i] && !m.review.contains_key(&(i * width + p)) {
                    continue;
                }
                let mut s = 0.;
                for j in i.saturating_sub(radius)..(i + radius + 1).min(size) {
                    let d = signed(bins[i]).abs_diff(signed(bins[j])) as usize;
                    if valid[j] && d <= radius {
                        z[i] += base[j] * kernel[d];
                        s += kernel[d];
                    }
                }
                if !valid[i] {
                    let side = |dir: i32| {
                        (1..=sigma.ceil() as i32).any(|d| {
                            let j = (i as i32 + dir * d) as usize;
                            j < size
                                && valid[j]
                                && signed(bins[i]).abs_diff(signed(bins[j])) <= sigma.ceil() as u32
                        })
                    };
                    if s <= sigma * 0.5 || !side(1) || !side(-1) {
                        z[i] = C::default();
                        continue;
                    }
                    m.review.get_mut(&(i * width + p)).unwrap()["supported"] = json!(true);
                }
                if s > sigma * 0.5 {
                    z[i] *= phase[i] / s;
                } else {
                    z[i] = C::default();
                }
            }
            // Keep predictions outside peak searches and B weight fitting.
            let held = z
                .iter()
                .enumerate()
                .filter(|(i, _)| !valid[*i])
                .map(|(i, v)| (i, *v))
                .collect::<Vec<_>>();
            for &(i, _) in &held {
                z[i] = C::default();
            }
            let norm = z.iter().map(C::norm_sqr).sum::<f64>();
            if norm < 1e-20 {
                break;
            }
            let w = (z
                .iter()
                .zip(&y)
                .map(|(a, b)| (a.conj() * b).re)
                .sum::<f64>()
                / norm)
                .clamp(0., 1.);
            if w <= 0. {
                break;
            }
            for i in 0..size {
                x[i] -= z[i];
                z[i] *= w;
                y[i] -= z[i];
            }
            delays.push(k);
            for (i, v) in held {
                z[i] = v * w;
            }
            modes.push(z);
            info.push(json!({"delay_ns":k as f64*1e9/fs,"weight":w}));
        }
        // Coordinate descent on B only. Reject near-collinear columns.
        let dot = |v: &[C], q: &[C]| {
            v.iter()
                .zip(q)
                .enumerate()
                .filter(|(i, _)| valid[*i])
                .map(|(_, (l, r))| (l.conj() * r).re)
                .sum::<f64>()
        };
        let mut weights = info
            .iter()
            .map(|v| v["weight"].as_f64().unwrap())
            .collect::<Vec<_>>();
        for (v, w) in modes.iter_mut().zip(&weights) {
            for z in v {
                *z /= *w;
            }
        }
        let ill = (0..modes.len()).any(|i| {
            (0..i).any(|j| {
                let (x, z) = (&modes[i], &modes[j]);
                dot(x, z).abs() > 0.95 * (dot(x, x) * dot(z, z)).sqrt()
            })
        });
        if ill {
            info.clear();
            modes.clear();
        }
        for _ in 0..16 {
            let mut change = 0_f64;
            for (v, w) in modes.iter().zip(&mut weights) {
                let delta = (*w + dot(&y, v) / dot(v, v)).clamp(0., 1.) - *w;
                for (r, z) in y.iter_mut().zip(v) {
                    *r -= delta * z;
                }
                *w += delta;
                change = change.max(delta.abs());
            }
            if change < 1e-8 {
                break;
            }
        }
        for ((v, w), item) in modes.iter_mut().zip(weights).zip(&mut info) {
            item["weight"] = json!(w);
            for z in v {
                *z *= w;
            }
        }
        m.components.push(json!({"pair":pair,"modes":info}));
        m.omitted.push(valid.iter().map(|x| !*x).collect());
        m.covered.push(false);
        m.gains.push(vec![[0.; 3]; modes.len()]);
        m.current.push(vec![0.; modes.len()]);
        m.accepted.push(vec![false; modes.len()]);
        m.modes.push(modes);
    }
    (a, m)
}
#[test]
fn delay_sign_and_noise_floor() {
    let bins = (0..4096).collect::<Vec<_>>();
    let v = bins
        .iter()
        .map(|&b| C::from_polar(2., std::f64::consts::TAU * 507. * b as f64 / 4096.))
        .collect::<Vec<_>>();
    assert_eq!(peak(&v, &bins), Some(507));
    assert_eq!(peak(&vec![C::default(); 4096], &bins), None);
}
