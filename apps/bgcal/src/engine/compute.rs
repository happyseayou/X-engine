//! The exact count and flag equality of all 256 bins in each block is
//! established by validate_coverage before we enter here. Only the time
//! support is shared. Each bin keeps its own fit, holdout and quality.
use super::*;
use std::ops::Range;

pub(super) const ORIGIN: State = State { coarse_i: 0, coarse_j: 0 };

/// Xi conj(Xj). Raw and signed FFT bins are equivalent for integer delays.
fn coarse_phase(bin: u32, state: State) -> C {
    static LUT: std::sync::OnceLock<Vec<C>> = std::sync::OnceLock::new();
    let delta = i64::from(state.coarse_j) - i64::from(state.coarse_i);
    let index = (delta * i64::from(bin)).rem_euclid(4096) as usize;
    LUT.get_or_init(|| {
        (0..4096).map(|k| C::from_polar(1., std::f64::consts::TAU * k as f64 / 4096.)).collect()
    })[index]
}

struct Plan {
    baseline: usize,
    autos: [usize; 2],
    parts: Range<usize>,
    single: Option<State>,
    invalid: Option<&'static str>,
}

impl Engine {
    pub(super) fn compute(
        &mut self,
        row: &Row,
        runs: &[ValidRun],
        epoch_ok: bool,
        train: bool,
        validate: bool,
    ) -> Result<bool> {
        let c = &self.manifest.contract;
        let n = c.inputs.len();
        let stride = n * (n + 1) / 2;
        let width = self.pairs.len();
        let len = row.count.len();
        // Invalid and unselected cells must never expose the previous row.
        self.prediction.resize(len, None);
        self.rotation.resize(len, None);
        self.coarse.resize(len, None);
        self.quality.resize(len, "NOT_SELECTED");
        self.prediction.fill(None);self.trial.resize(len,None);self.trial.fill(None);
        self.rotation.fill(None);
        self.coarse.fill(None);
        self.quality.fill("NOT_SELECTED");
        if train {
            self.fits.allocate(width * self.bins.len())
        }
        if validate {
            self.checks.allocate(width * self.bins.len())
        }
        let mut applied = 0;
        let mut rejected = false;
        let mut plan = Vec::with_capacity(width);
        let mut support = Vec::with_capacity(width);
        let mut block_runs = Vec::new();
        for (block_ix, bins) in self.bins.chunks_exact(256).enumerate() {
            let block = (bins[0] / 256) as u16;
            let start = block_ix * 256;
            block_runs.clear();
            block_runs.extend(runs.iter().filter(|r| r.block == block));
            let transition = block_runs.iter().any(|r| {
                r.packet_correction_flags
                    .iter()
                    .flatten()
                    .any(|f| f & 6 != 0 && f & !7 == 0)
            });
            plan.clear();
            support.clear();
            for &[i, j] in &self.pairs {
                let baseline = pair_index(n, i, j);
                let ix = start * stride + baseline;
                let count = row.count[ix];
                let begin = support.len();
                let invalid = if count == 0 || row.flags[ix] != 0 {
                    Some(if transition {
                        "MODEL_TRANSITION"
                    } else {
                        "INVALID_SUPPORT"
                    })
                } else {
                    let ok = epoch_ok
                        && block_runs
                            .iter()
                            .filter(|r| r.valid_inputs[i] != 0 && r.valid_inputs[j] != 0)
                            .all(|run| self.bank.support(c, run, i, j, &mut support).is_ok())
                        && support[begin..].iter().map(|s| s.spectra).sum::<u64>() == count;
                    if !ok {
                        rejected = true;
                        Some("MODEL_UNCOVERED")
                    } else {
                        None
                    }
                };
                let parts = begin..support.len();
                let slice = &support[parts.clone()];
                let single = slice
                    .first()
                    .map(|s| s.state)
                    .filter(|s| slice.iter().all(|v| v.state == *s));
                plan.push(Plan {
                    baseline,
                    autos: [pair_index(n, i, i), pair_index(n, j, j)],
                    parts,
                    single,
                    invalid,
                });
            }
            for (ch, &bin) in bins.iter().enumerate() {
                let base = (start + ch) * stride;
                let compact = (start + ch) * width;
                for (pair, p) in plan.iter().enumerate() {
                    let ix = base + p.baseline;
                    if let Some(reason) = p.invalid {
                        self.quality[ix] = reason;
                        continue;
                    }
                    let slot = compact + pair;
                    let count = row.count[ix];
                    let weight = count as f64;
                    let mut rotation = C::default();
                    let mut transfer = C::default();
                    let mut prediction = self.frozen.then(C::default);
                    for part in &support[p.parts.clone()] {
                        let u = part.rotation(bin);
                        rotation += u * part.spectra as f64;
                        if self.upstream {
                            transfer += u * coarse_phase(bin, part.state) * part.spectra as f64;
                            continue;
                        }
                        prediction = prediction.and_then(|prev| {
                            let cell = self.cells.get(slot, part.state)?;
                            if self.active && !cell.passed {
                                return None;
                            }
                            Some(prev + cell.coefficients.predict(u)? * part.spectra as f64)
                        });
                    }
                    let u = rotation / weight;
                    self.rotation[ix] = Some(u);
                    // Keep snapshot rotation and coarse fields in instrument coordinates.
                    let (state, u) = if self.upstream {
                        prediction = prediction.and_then(|_| {
                            let cell = self.cells.get(slot, ORIGIN)?;
                            if self.active && cell.coefficients.k.norm_sqr()>0. {
                                self.trial[ix]=Some(cell.coefficients.k*transfer/weight);
                            }
                            if self.active && !self.decisions.get(slot).copied().flatten().unwrap_or(cell.passed) {
                                return None;
                            }
                            Some(cell.coefficients.k * transfer)
                        });
                        (Some(ORIGIN), transfer / weight)
                    } else {
                        (p.single, u)
                    };
                    self.coarse[ix] = p.single;
                    let mean =
                        || C::new(row.sum[ix * 2] as f64, row.sum[ix * 2 + 1] as f64) / weight;
                    if train {
                        if let Some(state) = state {
                            self.fits.get_or_insert(slot, state, Fit::default)?.add(
                                u,
                                mean(),
                                count,
                            );
                        }
                    }
                    if self.active {
                        if self.excluded.get(slot)==Some(&true){self.quality[ix]="FIXED_SPUR";continue;}
                        if self.decisions.get(slot)==Some(&Some(false)){self.quality[ix]="MANUAL_KEEP";continue;}
                    }
                    let Some(sum) = prediction else {
                        self.quality[ix] = if self.frozen {
                            if self.active && self.reference.as_ref().is_some_and(|r|r.weight_end_sample0.is_some()){"NO_RELIABLE_BACKGROUND"}else{"STATE_UNCOVERED"}
                        } else {
                            "NO_REFERENCE"
                        };
                        continue;
                    };
                    let bg = sum / weight;
                    self.quality[ix] = if self.active { "APPLIED" } else { "CANDIDATE" };
                    if self.state != "INVALIDATED" {
                        self.prediction[ix] = Some(bg);
                        applied += usize::from(self.active);
                    }
                    if validate {
                        let Some(state) = state else { continue };
                        let [a, b] = p.autos.map(|v| base + v);
                        if row.count[a] == count
                            && row.count[b] == count
                            && row.flags[a] == 0
                            && row.flags[b] == 0
                        {
                            let power = (row.sum[a * 2] as f64 * row.sum[b * 2] as f64)
                                .max(0.)
                                .sqrt()
                                / weight;
                            let check = self.checks.get_or_insert(slot, state, Check::default)?;
                            let y = mean();
                            if !self.model.modes.is_empty(){
                                if self.model.omitted[pair][start+ch] {
                                    if let Some(history)=self.model.history.get_mut(&slot){
                                        history[self.model.quarter].add(u,y,count);
                                    }
                                }else{
                                    self.model.score(pair,start+ch,u,y,power);
                                }
                            }
                            check.raw.add(u, y, count);
                            check.residual.add(u, y - bg, count);
                            check.power += power * weight;
                        }
                    }
                }
            }
        }
        self.applied_cells = self.active.then_some(applied);
        Ok(rejected)
    }
}
