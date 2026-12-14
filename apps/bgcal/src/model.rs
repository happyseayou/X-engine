//! Evaluate the model identified by the received SPEC packets, on their actual
//! valid-time support. Coarse PFB delays are separate calibration states.
use crate::fit::phasor_mean;
use anyhow::{ensure, Context, Result};
use num_complex::Complex64 as C;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;
use xengine_config::node::{decimal, Contract};
use xengine_output::node_pipeline::ValidRun;

#[derive(Clone, Debug, Deserialize)]
struct Channel {
    adc: u8,
    delay_q48: String,
    delay_rate_q48: String,
    phase_u64: String,
    phase_rate_i64: String,
}
#[derive(Clone, Debug, Deserialize)]
struct Segment {
    revision_id: String,
    segment_id: String,
    reference_sample0: String,
    valid_until_sample0: String,
    channels: Vec<Channel>,
}
#[derive(Clone)]
struct Model {
    crc: u32,
    mapping: u64,
    segment: Segment,
}

#[derive(Default)]
pub struct Bank {
    models: BTreeMap<(u16, u64, u64, u64), Model>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct State {
    pub coarse_i: i32,
    pub coarse_j: i32,
}

/// Within a coarse state only the fine delay terms depend on the bin.
/// Parse fixed-point channel data and find state boundaries once per run.
#[derive(Clone, Copy, Debug)]
struct Phase {
    offset: f64,
    fine: f64,
    rate: f64,
    delay_rate: f64,
    stride: u64,
}
impl Phase {
    fn at(self, bin: i32) -> (f64, f64) {
        let phase = self.offset - bin as f64 * self.fine / 4096.;
        let rate = self.rate - bin as f64 * self.delay_rate / 281474976710656. / 4096.;
        (
            phase * std::f64::consts::TAU,
            rate * self.stride as f64 * std::f64::consts::TAU,
        )
    }
}

#[derive(Clone, Debug)]
pub struct Support {
    pub state: State,
    pub spectra: u64,
    phases: [Phase; 2],
    constant: Option<C>,
}
impl Support {
    #[inline]
    pub fn rotation(&self, bin: u32) -> C {
        self.constant.unwrap_or_else(|| {
            let signed = if bin >= 2048 {
                bin as i32 - 4096
            } else {
                bin as i32
            };
            let (pi, ri) = self.phases[0].at(signed);
            let (pj, rj) = self.phases[1].at(signed);
            phasor_mean(pi - pj, ri - rj, self.spectra)
        })
    }
}

// The RTL rounds both fixed-point delay reductions half away from zero.
fn rounded_shift(x: i128, bits: u32) -> i128 {
    if x < 0 {
        -((-x + (1i128 << (bits - 1))) >> bits)
    } else {
        (x + (1i128 << (bits - 1))) >> bits
    }
}
fn delay(c: &Channel, dt: u64) -> Result<i128> {
    c.delay_rate_q48
        .parse::<i128>()?
        .checked_mul(dt.into())
        .and_then(|d| d.checked_add(c.delay_q48.parse().ok()?))
        .context("delay overflow")
}
fn coarse(c: &Channel, dt: u64) -> Result<i32> {
    let d = rounded_shift(rounded_shift(delay(c, dt)?, 32), 16);
    ensure!(d.abs() <= 4095, "coarse delay outside firmware range");
    Ok(d as i32)
}
fn phase(c: &Channel, dt: u64, stride: u64) -> Result<(i32, Phase)> {
    let d16 = rounded_shift(delay(c, dt)?, 32);
    let d = coarse(c, dt)?;
    let fine = (d16 - (i128::from(d) << 16)) as f64 / 65536.;
    let phase = c
        .phase_u64
        .parse::<u64>()?
        .wrapping_add((c.phase_rate_i64.parse::<i64>()? as u64).wrapping_mul(dt));
    Ok((
        d,
        Phase {
            offset: phase as f64 / 18446744073709551616.,
            fine,
            rate: c.phase_rate_i64.parse::<i64>()? as f64 / 18446744073709551616.,
            delay_rate: c.delay_rate_q48.parse::<i64>()? as f64,
            stride,
        },
    ))
}

impl Bank {
    /// Only confirmed receiver model transactions are supplied by Hub/X.
    pub fn ingest(&mut self, value: &Value) -> Result<()> {
        if value["purpose"] == "source" || value["kind"] == "source" {
            return Ok(());
        }
        if let Some(rows) = value.as_array() {
            for row in rows {
                self.ingest(row)?;
            }
        }
        if let Some(obj) = value.as_object() {
            if let (Some(board), Some(crc), Some(segments)) = (
                value["board_id"].as_u64(),
                value["configuration_crc32"].as_u64(),
                value["segments"].as_array(),
            ) {
                for segment in segments {
                    let s: Segment = serde_json::from_value(segment.clone())?;
                    let session = decimal(
                        value["session_id"]
                            .as_str()
                            .context("confirmed F receive session missing")?,
                    )?;
                    let mapping = decimal(
                        value["time_mapping_id"]
                            .as_str()
                            .context("confirmed time mapping missing")?,
                    )?;
                    let key = (
                        u16::try_from(board)?,
                        session,
                        decimal(&s.revision_id)?,
                        decimal(&s.segment_id)?,
                    );
                    ensure!(
                        s.channels.len() == 8
                            && decimal(&s.reference_sample0)? < decimal(&s.valid_until_sample0)?,
                        "model dimensions/range"
                    );
                    if let Some(prior) = self.models.get(&key) {
                        ensure!(
                            serde_json::to_value(&prior.segment.channels)?
                                == serde_json::to_value(&s.channels)?
                                && prior.crc == crc as u32
                                && prior.mapping == mapping
                                && prior.segment.reference_sample0 == s.reference_sample0
                                && prior.segment.valid_until_sample0 == s.valid_until_sample0,
                            "conflicting model identity"
                        );
                    }
                    self.models.insert(
                        key,
                        Model {
                            crc: crc.try_into()?,
                            mapping,
                            segment: s,
                        },
                    );
                }
            } else {
                for (key, v) in obj {
                    if key != "encoded_segments" {
                        self.ingest(v)?;
                    }
                }
            }
        }
        ensure!(self.models.len() <= 4096, "model evidence budget exceeded");
        Ok(())
    }

    pub fn prune(&mut self, contract: &Contract, common: u64) {
        self.models.retain(|(id, _, _, _), m| {
            contract
                .boards
                .iter()
                .find(|b| b.board_id == *id)
                .is_some_and(|b| {
                    let local = common as i128
                        - decimal(&b.common_anchor_sample0).unwrap_or(0) as i128
                        + decimal(&b.local_anchor_sample0).unwrap_or(0) as i128;
                    decimal(&m.segment.valid_until_sample0)
                        .is_ok_and(|end| end as i128 + 320_000_000 * 120 > local)
                })
        });
    }

    pub fn support(
        &self,
        c: &Contract,
        run: &ValidRun,
        i: usize,
        j: usize,
        result: &mut Vec<Support>,
    ) -> Result<()> {
        ensure!(
            run.valid_inputs[i] != 0 && run.valid_inputs[j] != 0,
            "no joint support"
        );
        let start = decimal(&run.first_sample0)?;
        let stride = c.spectrum_stride();
        let mut channels = Vec::new();
        for input in [i, j] {
            let ci = &c.inputs[input];
            let bi = c
                .boards
                .iter()
                .position(|b| b.board_id == ci.board_id)
                .context("board mapping")?;
            ensure!(
                run.packet_correction_flags.get(bi) == Some(&Some(1)),
                "transition/history/model-invalid SPEC"
            );
            ensure!(
                run.output_scales.get(bi).is_some_and(Option::is_some),
                "actual output scale missing"
            );
            let ctx = run
                .contexts
                .get(bi)
                .and_then(Option::as_ref)
                .context("actual context missing")?;
            let m = self
                .models
                .get(&(
                    ci.board_id,
                    ctx.independent.receive_session_id,
                    ctx.model_tag,
                    ctx.correction_id,
                ))
                .context("actual model not covered by confirmed evidence")?;
            let s = &m.segment;
            ensure!(
                m.crc == ctx.configuration_crc32
                    && m.mapping == ctx.independent.time_mapping_id
                    && decimal(&s.reference_sample0)? == ctx.model_reference_sample0
                    && decimal(&s.valid_until_sample0)? == ctx.model_valid_until_sample0,
                "model CRC/range differs from received context"
            );
            let b = &c.boards[bi];
            let local = start as i128 - decimal(&b.common_anchor_sample0)? as i128
                + decimal(&b.local_anchor_sample0)? as i128;
            let dt = u64::try_from(local - ctx.model_reference_sample0 as i128)
                .context("run precedes model")?;
            ensure!(
                local + (run.spectra - 1) as i128 * (stride as i128)
                    < ctx.model_valid_until_sample0 as i128,
                "run exceeds model interval"
            );
            let ch = s
                .channels
                .iter()
                .find(|ch| ch.adc == ci.board_input)
                .context("model channel missing")?;
            channels.push((ch, dt));
        }
        // Exact integer, constant delays have no fine-delay frequency term.
        // Such support can be reused across bins of this same received run.
        let mut frequency_independent = true;
        for (channel, dt) in &channels {
            frequency_independent &= channel.delay_rate_q48.parse::<i64>()? == 0
                && rounded_shift(delay(channel, *dt)?, 32)
                    == i128::from(coarse(channel, *dt)?) << 16;
        }
        let mut at = 0;
        while at < run.spectra {
            let (a, da) = channels[0];
            let (b, db) = channels[1];
            let (di, a_phase) = phase(a, da + at * stride, stride)?;
            let (dj, b_phase) = phase(b, db + at * stride, stride)?;
            let same = |k| -> Result<bool> {
                Ok(coarse(a, da + k * stride)? == di && coarse(b, db + k * stride)? == dj)
            };
            let mut end = run.spectra;
            if !same(end - 1)? {
                let mut lo = at + 1;
                let mut hi = end;
                while lo < hi {
                    let mid = lo + (hi - lo) / 2;
                    if same(mid)? {
                        lo = mid + 1;
                    } else {
                        hi = mid;
                    }
                }
                end = lo;
            }
            let n = end - at;
            let mut part = Support {
                state: State {
                    coarse_i: di,
                    coarse_j: dj,
                },
                spectra: n,
                phases: [a_phase, b_phase],
                constant: None,
            };
            if frequency_independent {
                part.constant = Some(part.rotation(0));
            }
            result.push(part);
            at = end;
        }
        Ok(())
    }
}

// Serializing channels is used only to detect conflicting immutable identities.
impl Serialize for Channel {
    fn serialize<S: serde::Serializer>(&self, s: S) -> std::result::Result<S::Ok, S::Error> {
        serde_json::json!({"adc":self.adc,"delay_q48":self.delay_q48,"delay_rate_q48":self.delay_rate_q48,"phase_u64":self.phase_u64,"phase_rate_i64":self.phase_rate_i64}).serialize(s)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn rtl_rounding_and_phase_sign() {
        assert_eq!(rounded_shift(1 << 31, 32), 1);
        assert_eq!(rounded_shift(-(1 << 31), 32), -1);
        let c = Channel {
            adc: 0,
            delay_q48: (281474976710656i128 * 5 / 4).to_string(),
            delay_rate_q48: "0".into(),
            phase_u64: "0".into(),
            phase_rate_i64: "0".into(),
        };
        let (coarse, phase) = phase(&c, 0, 4096).unwrap();
        let (p, _) = phase.at(-1024);
        assert_eq!(coarse, 1);
        assert!((p - std::f64::consts::TAU / 16.).abs() < 1e-12);
    }

    #[test]
    fn frequency_reuse_requires_zero_fine_delay_and_rate() {
        let mut engine = crate::engine::tests::setup();
        let row = crate::engine::tests::row(0, 100000, 0);
        let run: Vec<ValidRun> =
            serde_json::from_value(row.provenance["valid_runs"].clone()).unwrap();
        let mut parts = Vec::new();
        engine
            .bank
            .support(&engine.manifest.contract, &run[0], 0, 1, &mut parts)
            .unwrap();
        assert!(parts.iter().all(|s| s.constant.is_some()));
        parts.clear();
        engine
            .bank
            .models
            .values_mut()
            .next()
            .unwrap()
            .segment
            .channels[0]
            .delay_q48 = (281474976710656i128 / 4).to_string();
        engine
            .bank
            .support(&engine.manifest.contract, &run[0], 0, 1, &mut parts)
            .unwrap();
        assert!(parts[0].constant.is_none());
        assert!((parts[0].rotation(3072) - parts[0].rotation(3164)).norm() > 0.01);
    }
}

#[cfg(test)]
mod rotating_support_tests {
    use super::*;

    #[test]
    fn moving_delay_and_phase_match_direct_sum_on_both_sides_of_fft_wrap() {
        // 1/16384 sample of delay and 1/32768 turn per spectrum. These
        // rates are exactly representable on both hardware grids. The pair
        // crosses the first coarse-delay boundary at spectrum 8192.
        let mut engine = crate::engine::tests::setup();
        let row = crate::engine::tests::row(0, 100000, 0);
        let runs: Vec<ValidRun> =
            serde_json::from_value(row.provenance["valid_runs"].clone()).unwrap();
        let model = engine.bank.models.values_mut().next().unwrap();
        let a = &mut model.segment.channels[0];
        a.delay_rate_q48 = (1i64 << 22).to_string();
        a.phase_rate_i64 = (1i64 << 37).to_string();
        let mut parts = Vec::new();
        engine.bank.support(&engine.manifest.contract, &runs[0], 0, 1, &mut parts).unwrap();
        assert_eq!(parts.len(), 2);
        assert_eq!(parts[0].spectra, 8192);
        assert_eq!(parts[1].spectra, 7808);
        for bin in [0u32, 127, 2047, 2048, 3164, 4095] {
            let signed = if bin >= 2048 { bin as f64 - 4096. } else { bin as f64 };
            let mut start = 0;
            for (coarse, part) in parts.iter().enumerate() {
                assert_eq!(part.state.coarse_i, coarse as i32);
                let direct = (start..start+part.spectra).map(|k| {
                    let fine = k as f64 / 16384. - coarse as f64;
                    let turns = k as f64 / 32768. - signed * fine / 4096.;
                    C::from_polar(1., turns * std::f64::consts::TAU)
                }).sum::<C>() / part.spectra as f64;
                assert!((part.rotation(bin) - direct).norm() < 2e-11);
                start += part.spectra;
            }
        }
    }
}
