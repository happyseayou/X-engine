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

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct State {
    pub coarse_i: i32,
    pub coarse_j: i32,
}

#[derive(Clone, Debug)]
pub struct Support {
    pub state: State,
    pub spectra: u64,
    pub u: C,
    pub frequency_independent: bool,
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
fn phase(c: &Channel, dt: u64, signed_bin: i32, stride: u64) -> Result<(i32, f64, f64)> {
    let d16 = rounded_shift(delay(c, dt)?, 32);
    let d = coarse(c, dt)?;
    let fine = (d16 - (i128::from(d) << 16)) as f64 / 65536.;
    let phase = c
        .phase_u64
        .parse::<u64>()?
        .wrapping_add((c.phase_rate_i64.parse::<i64>()? as u64).wrapping_mul(dt));
    let p = phase as f64 / 18446744073709551616. - signed_bin as f64 * fine / 4096.;
    let rate = c.phase_rate_i64.parse::<i64>()? as f64 / 18446744073709551616.
        - signed_bin as f64 * c.delay_rate_q48.parse::<i64>()? as f64 / 281474976710656. / 4096.;
    Ok((
        d,
        p * std::f64::consts::TAU,
        rate * stride as f64 * std::f64::consts::TAU,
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
        bin: u32,
    ) -> Result<Vec<Support>> {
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
        let signed = if bin >= 2048 {
            bin as i32 - 4096
        } else {
            bin as i32
        };
        let mut result = Vec::new();
        let mut at = 0;
        while at < run.spectra {
            let (a, da) = channels[0];
            let (b, db) = channels[1];
            let (di, pi, ri) = phase(a, da + at * stride, signed, stride)?;
            let (dj, pj, rj) = phase(b, db + at * stride, signed, stride)?;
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
            result.push(Support {
                state: State {
                    coarse_i: di,
                    coarse_j: dj,
                },
                spectra: n,
                u: phasor_mean(pi - pj, ri - rj, n),
                frequency_independent,
            });
            at = end;
        }
        Ok(result)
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
        let (coarse, p, _) = phase(&c, 0, -1024, 4096).unwrap();
        assert_eq!(coarse, 1);
        assert!((p - std::f64::consts::TAU / 16.).abs() < 1e-12);
    }

    #[test]
    fn frequency_reuse_requires_zero_fine_delay_and_rate() {
        let mut engine=crate::engine::tests::setup();
        let row=crate::engine::tests::row(0,100000,0);
        let run:Vec<ValidRun>=serde_json::from_value(row.provenance["valid_runs"].clone()).unwrap();
        for bin in [2048,3164,4095] {
            assert!(engine.bank.support(&engine.manifest.contract,&run[0],0,1,bin).unwrap().iter().all(|s|s.frequency_independent));
        }
        engine.bank.models.values_mut().next().unwrap().segment.channels[0].delay_q48=(281474976710656i128/4).to_string();
        let a=engine.bank.support(&engine.manifest.contract,&run[0],0,1,3072).unwrap();
        let b=engine.bank.support(&engine.manifest.contract,&run[0],0,1,3164).unwrap();
        assert!(!a[0].frequency_independent);
        assert!((a[0].u-b[0].u).norm()>0.01);
    }
}
