//! Acquisition policy for validated X visibility rows. Counts are joint
//! baseline spectra per 256-channel block, never inferred UDP packet counts.
use crate::{node_pipeline::ValidRun, observation::Row};
use anyhow::{ensure, Result};
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};
use xengine_config::node::Contract;
use xengine_core::node::{INVALID, MISSING, FIR_SATURATION, FFT_OVERFLOW, QUANT_CLIP};
const NUMERIC: u32 = FIR_SATURATION | FFT_OVERFLOW | QUANT_CLIP;
use xengine_protocol::CorrectionIdentity;

type Key = (u16, u64, u64, u64); // board, receiver session, revision, segment
#[derive(PartialEq)]
struct Model {
    mapping: u64,
    crc: u32,
    start: u64,
    end: u64,
    delays: [(i64, i64); 8],
}
fn number(v: &Value) -> Option<u64> {
    v.as_str()?.parse().ok()
}
fn model(b: &Value, s: &Value) -> Option<(Key, Model)> {
    let key = (
        b["board_id"].as_u64()?.try_into().ok()?,
        number(&b["session_id"])?,
        number(&s["revision_id"])?,
        number(&s["segment_id"])?,
    );
    let mut delays = [(0, 0); 8];
    let mut seen = 0u16;
    for ch in s["channels"].as_array()? {
        let i = usize::try_from(ch["adc"].as_u64()?).ok()?;
        let slot = delays.get_mut(i)?;
        if seen & (1 << i) != 0 {
            return None;
        }
        seen |= 1 << i;
        *slot = (
            ch["delay_q48"].as_str()?.parse().ok()?,
            ch["delay_rate_q48"].as_str()?.parse().ok()?,
        );
    }
    if seen != 255 {
        return None;
    }
    Some((
        key,
        Model {
            mapping: number(&b["time_mapping_id"])?,
            crc: b["configuration_crc32"].as_u64()?.try_into().ok()?,
            start: number(&s["reference_sample0"])?,
            end: number(&s["valid_until_sample0"])?,
            delays,
        },
    ))
}

// Match science_model_reader.sv, including negative half-way cases.
fn coarse(d: i64, rate: i64, ticks: u64) -> Option<i64> {
    fn round(x: i128, b: u32) -> i128 {
        x.signum() * ((x.abs() + (1 << (b - 1))) >> b)
    }
    let q = i64::try_from(i128::from(d) + i128::from(rate) * i128::from(ticks)).ok()?;
    let fine = i32::try_from(round(q.into(), 32)).ok()?;
    Some(round(fine.into(), 16) as i64)
}
impl Model {
    fn guard(
        &self,
        h: &CorrectionIdentity,
        first: u64,
        n: u64,
        stride: u64,
        at_start: bool,
        at_end: bool,
    ) -> bool {
        if self.mapping != h.independent.time_mapping_id
            || self.crc != h.configuration_crc32
            || self.start != h.model_reference_sample0
            || self.end != h.model_valid_until_sample0
            || h.effective_sample0 != self.start
            || first < self.start
            || n == 0
            || n > 8
            || !(first - self.start).is_multiple_of(stride)
        {
            return false;
        }
        // An eight-tap output is labelled by the oldest frame. A run may
        // be split by a dump boundary. Require one step covering every frame.
        (n - 1..8).any(|i| {
            // Shorter runs only qualify when clipped by the integration.
            if (i != 7 && !at_start) || (i != n - 1 && !at_end) {
                return false;
            }
            let Some(at) = first.checked_add(i * stride) else {
                return false;
            };
            if at >= self.end
                || at - self.start < stride
                || !h
                    .independent
                    .valid(first, h.source_epoch, h.source_model_id)
                || !h.independent.valid(at, h.source_epoch, h.source_model_id)
            {
                return false;
            }
            let t = at - self.start;
            self.delays.iter().any(|&(d, r)| {
                matches!((coarse(d,r,t-stride), coarse(d,r,t)),
                         (Some(a), Some(b)) if a.abs_diff(b)==1)
            })
        })
    }
}

pub struct Quality {
    models: BTreeMap<Key, Option<Model>>,
    owner: Value,
    minimum: u64,
    expected: u64,
    valid: u64,
    guard: u64,
    missing: u64,
    numeric: u64,
    invalid: u64,
    rejected: u64,
    affected_rows: u64,
    transport_missing:u64,
    unknown: bool,
}
impl Quality {
    pub fn new(c: &Contract) -> Result<Self> {
        let minimum = Self::minimum(c)?;
        let mut q = Self {
            models: BTreeMap::new(),
            owner: c.science["receiver_observation_id"].clone(),
            minimum,
            expected: 0,
            valid: 0,
            guard: 0,
            missing: 0,
            numeric: 0,
            invalid: 0,
            rejected: 0,
            affected_rows: 0,
            transport_missing:0,
            unknown: false,
        };
        q.load(&c.science["metadata"]["receiver_models"]);
        Ok(q)
    }
    pub fn minimum(c: &Contract) -> Result<u64> {
        let minimum = c.science["metadata"]
            .get("min_valid_percent")
            .map_or(Some(95), Value::as_u64)
            .unwrap_or(0);
        ensure!(
            (1..=100).contains(&minimum),
            "min_valid_percent must be an integer from 1 to 100"
        );
        Ok(minimum)
    }
    fn load(&mut self, boards: &Value) {
        for b in boards.as_array().into_iter().flatten() {
            for s in b["segments"].as_array().into_iter().flatten() {
                if let Some((k, m)) = model(b, s) {
                    self.models
                        .entry(k)
                        .and_modify(|old| {
                            if old.as_ref() != Some(&m) {
                                *old = None
                            }
                        })
                        .or_insert(Some(m));
                }
            }
        }
    }
    pub fn event(&mut self, e: &Value) {
        let r = &e["evidence"];
        if e["type"] == "model_loaded"
            && r["kind"] == "receiver"
            && self.owner.is_string()
            && r["session_id"] == self.owner
            && r["model_transaction_complete"] == true
            && r["model_batch"]["state"] == "LOADED"
        {
            self.load(&r["model_batch"]["payload"]["boards"]);
        }
    }
    fn protected(&self, c: &Contract, row: &Row, run: &ValidRun, bi: usize) -> bool {
        let b = &c.boards[bi];
        if run.packet_correction_flags.get(bi) != Some(&Some(2)) {
            return false;
        }
        let Some(h) = run.contexts[bi].as_ref() else {
            return false;
        };
        let key = (
            b.board_id,
            h.independent.receive_session_id,
            h.model_tag,
            h.correction_id,
        );
        let Some(Some(m)) = self.models.get(&key) else {
            return false;
        };
        let Ok(origin) = c.normalize_sample0(b.board_id, m.start) else {
            return false;
        };
        let Some(first) = run
            .first_sample0
            .parse::<u64>()
            .ok()
            .and_then(|x| x.checked_sub(origin))
            .and_then(|x| x.checked_add(m.start))
        else {
            return false;
        };
        let Ok(start) = run.first_sample0.parse::<u64>() else {
            return false;
        };
        let stride = c.spectrum_stride();
        m.guard(
            h,
            first,
            run.spectra,
            stride,
            start == row.start,
            row.end.checked_sub(start) == run.spectra.checked_mul(stride),
        )
    }
    /// Return rejected input-pair indices by block for MS. Never modify raw flags.
    pub fn observe(&mut self, c: &Contract, r: &Row) -> Result<BTreeMap<u16, Vec<usize>>> {
        // Drop expired two-second segments in batches during long recordings.
        if self.models.len() > 512 {
            self.models.retain(|&(board, _, _, _), model| {
                model.as_ref().is_none_or(|m| {
                    c.normalize_sample0(board, m.end)
                        .is_ok_and(|end| end > r.start)
                })
            });
        }
        let mut reject = BTreeMap::new();
        if r.provenance["schema"]=="xengine.transport-missing.v1" {
            self.transport_missing+=1;
            self.affected_rows+=1;
            self.expected+=((r.end-r.start)/c.spectrum_stride())*(r.count.len()/256) as u64;
            return Ok(reject)
        }
        let Some(n) = r.provenance["expected_spectra"].as_u64().filter(|n| {
            *n > 0 && *n <= u32::MAX as u64 && r.provenance["schema"] == "xengine.valid-runs.v1"
        }) else {
            self.unknown |= r.flags.iter().any(|&f| f != 0);
            return Ok(reject);
        };
        let width = c.inputs.len() * (c.inputs.len() + 1) / 2;
        let total = n * (r.count.len() / 256) as u64;
        self.expected = self
            .expected
            .checked_add(total)
            .ok_or_else(|| anyhow::anyhow!("quality count overflow"))?;
        if r.flags
            .chunks_exact(width * 256)
            .all(|v| v[..width].iter().all(|&f| f == 0))
        {
            self.valid += total;
            return Ok(reject);
        }
        self.affected_rows += 1;
        let runs: Vec<ValidRun> = serde_json::from_value(r.provenance["valid_runs"].clone())?;
        let pairs = c.pairs();
        let boards: Vec<_> = c
            .inputs
            .iter()
            .map(|i| {
                c.boards
                    .iter()
                    .position(|b| b.board_id == i.board_id)
                    .unwrap()
            })
            .collect();
        for (index, bins) in c.bins().chunks(256).enumerate() {
            let block = (bins[0] / 256) as u16;
            let mut hard = vec![false; width];
            let mut represented = 0;
            for run in runs.iter().filter(|v| v.block == block) {
                represented += run.spectra;
                let protected: BTreeSet<_> = (0..c.boards.len())
                    .filter(|&i| self.protected(c, r, run, i))
                    .collect();
                for (pi, &[a, b]) in pairs.iter().enumerate() {
                    let ids = [a as usize, b as usize];
                    let flags = run.flags[ids[0]] | run.flags[ids[1]];
                    if flags == 0 {
                        continue;
                    }
                    if ids.iter().any(|&i| {
                        run.flags[i] & !(MISSING | NUMERIC) != 0
                            && !(run.flags[i] & !NUMERIC == INVALID && protected.contains(&boards[i]))
                    }) {
                        hard[pi] = true;
                        self.invalid += run.spectra;
                    } else if flags & MISSING != 0 {
                        self.missing += run.spectra
                    } else if flags & NUMERIC != 0 {
                        self.numeric += run.spectra
                    } else {
                        self.guard += run.spectra
                    }
                }
            }
            ensure!(represented <= n, "represented spectra exceed window");
            self.missing += (n - represented) * width as u64;
            for (pi, bad) in hard.into_iter().enumerate() {
                let count = r.count[index * 256 * width + pi];
                self.valid += count;
                if bad || count * 100 < n * self.minimum {
                    reject.entry(block).or_insert_with(Vec::new).push(pi);
                    self.rejected += 1;
                }
            }
        }
        Ok(reject)
    }
    pub fn grade(&self) -> &'static str {
        if self.transport_missing>0 || self.unknown || self.invalid > 0 {
            "FAIL"
        } else if self.rejected > 0 {
            "DEGRADED"
        } else if self.missing > 0 || self.numeric > 0 {
            "WARN"
        } else {
            "PASS"
        }
    }
    pub fn result(&self, complete: bool) -> &'static str {
        if self.grade() != "PASS" {
            "FAIL"
        } else if complete {
            "PASS"
        } else {
            "ABORTED"
        }
    }
    pub fn report(&self) -> Value {
        let mut report=json!({
        "schema":"xengine.acquisition-quality.v1","grade":self.grade(),"min_valid_percent":self.minimum,
        "unit":"block_baseline_spectrum","expected":self.expected.to_string(),"valid":self.valid.to_string(),
        "valid_fraction":(self.expected>0).then(||self.valid as f64/self.expected as f64),
        "numeric_exclusions":self.numeric.to_string(),"expected_guard_loss":self.guard.to_string(),"missing":self.missing.to_string(),"unexpected_invalid":self.invalid.to_string(),
        "affected_rows":self.affected_rows,"rejected_block_pairs":self.rejected,"unclassified_flags":self.unknown});
        if self.transport_missing>0{report["transport_missing_rows"]=json!(self.transport_missing.to_string());}
        report
    }
}
