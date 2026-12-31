//! UTC labels for real samples are separate from the relative SPEC counter.
//! The common-PPS proof supplies the counter rebase, never a UTC label.
use crate::node::{decimal, Contract};
use anyhow::{ensure, Context, Result};
use serde_json::Value;

fn number(value: &Value) -> Result<u64> {
    decimal(value.as_str().context("missing decimal UTC evidence")?)
}

impl Contract {
    pub fn sky_time_mapping_id(&self) -> Option<&str> {
        self.science["sky_time"]["mapping_id"].as_str()
    }

    pub(crate) fn validate_sky_time(&self) -> Result<()> {
        let science = &self.science;
        let sky = &science["sky_time"];
        let model = &science["model"];
        if science["environment"]["sky_time"]["source"] != "system_pps"
            && sky["source"] != "system_pps"
            && model["sky_time"]["source"] != "system_pps"
        {
            return Ok(());
        }
        ensure!(
            self.data_origin == "hardware" && self.time_kind == "relative",
            "system PPS UTC requires physical relative counters"
        );
        ensure!(
            sky["source"] == "system_pps" && number(&sky["mapping_id"])? > 0,
            "missing measured PPS UTC mapping"
        );
        let offsets = &science["raw_sample0_offsets"];
        if !model["sky_time"].is_null() {
            ensure!(
                model["sky_time"] == *sky && model["raw_sample0_offsets"] == *offsets,
                "receiver model and X UTC mappings differ"
            );
        }
        let proof = science["common_pps_commissioning"]["boards"].as_array();
        let mut first = None;
        for board in &self.boards {
            let key = board.board_id.to_string();
            let anchor = &sky["boards"][&key];
            ensure!(
                if science["environment"]["sky_time"]["label_policy"] == "local_unverified" {
                    anchor["utc_label_source"] == "local_unverified"
                        && sky["clock_status"]["externally_verified"] == false
                        && sky["hardware_utc_qualified"] == false
                } else {
                    anchor["utc_label_source"] == "synchronized_system_clock"
                },
                "board {key} has no synchronized PPS label"
            );
            let utc_ns = number(&anchor["anchor_utc_ns"])?;
            ensure!(
                utc_ns > 0 && utc_ns.is_multiple_of(1_000_000_000),
                "board {key} has no integer PPS UTC second"
            );
            let raw = number(&anchor["anchor_raw_sample0"])?;
            let offset = match offsets.get(&key) {
                Some(n) => number(n)?,
                None if self.boards.len() == 1 && proof.is_none() => 0,
                None => anyhow::bail!("board {key} missing PPS epoch offset"),
            };
            if let Some(rows) = proof {
                let row = rows
                    .iter()
                    .find(|r| r["board_id"] == board.board_id)
                    .context("board missing from PPS proof")?;
                ensure!(
                    number(&row["actual_epoch_raw_sample0"])? == offset,
                    "board {key} UTC offset differs from the committed PPS epoch"
                );
            }
            // Raw counter ticks are always 1/320 MHz. Keep the epoch signed and
            // exact (one tick is 25/8 ns), including anchors before the rebase.
            let common = i128::from(raw)
                - i128::from(offset)
                - i128::from(decimal(&board.local_anchor_sample0)?)
                + i128::from(decimal(&board.common_anchor_sample0)?);
            let origin = i128::from(utc_ns) * 8 - common * 25;
            let reference = first.get_or_insert(origin);
            // Same maximum disagreement as the Measurement Set writer.
            ensure!(
                origin.abs_diff(*reference) <= 8_000_000,
                "board {key} disagrees on the common UTC anchor"
            );
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn contract() -> Contract {
        let boards = [1, 130].map(|id| json!({"board_id":id, "protocol_version":6,
            "core_version":"0x0001003a","synchronization_id":"sync",
            "local_anchor_sample0":"0","common_anchor_sample0":"0","time_qualified":false,"provenance":{}}));
        let mut c: Contract = serde_json::from_value(json!({
            "contract_version":4, "observation_id":"receiver","node_id":"node",
            "instance_id":"instance","owner_generation":"1","sample_rate_hz":320000000,
            "center_hz":200000000,"fft_length":4096,"time_kind":"relative",
            "data_origin":"hardware","boards":boards,"inputs":[],"assignments":[],
            "science":{"environment":{"sky_time":{"source":"system_pps"}},
              "sky_time":{"source":"system_pps","mapping_id":"1797101584233490577","boards":{}},
              "raw_sample0_offsets":{},"common_pps_commissioning":{"boards":[]}}
        }))
        .unwrap();
        for (board, raw) in [(1, 9007199254740993u64), (130, 9007199254741993u64)] {
            let k = board.to_string();
            c.science["sky_time"]["boards"][&k] = json!({
                "utc_label_source":"synchronized_system_clock",
                "anchor_utc_ns":"1700000000000000000","anchor_raw_sample0":raw.to_string()});
            let offset = (raw + 320000000).to_string();
            c.science["raw_sample0_offsets"][&k] = json!(offset);
            c.science["common_pps_commissioning"]["boards"]
                .as_array_mut()
                .unwrap()
                .push(json!({"board_id":board,"actual_epoch_raw_sample0":offset}));
        }
        c
    }

    #[test]
    fn local_pps_requires_explicit_policy_and_unverified_evidence() {
        let mut c = contract();
        for key in ["1", "130"] {
            c.science["sky_time"]["boards"][key]["utc_label_source"] = json!("local_unverified");
        }
        assert!(c.validate_sky_time().is_err());
        c.science["environment"]["sky_time"]["label_policy"] = json!("local_unverified");
        assert!(c.validate_sky_time().is_err());
        c.science["sky_time"]["hardware_utc_qualified"] = json!(false);
        c.science["sky_time"]["clock_status"] = json!({"externally_verified":false});
        c.validate_sky_time().unwrap();
        c.science["sky_time"]["clock_status"]["externally_verified"] = json!(true);
        assert!(c.validate_sky_time().is_err());
    }

    #[test]
    fn pps_requires_consistent_real_epochs_even_without_compensation() {
        let c = contract();
        c.validate_sky_time().unwrap();
        assert_eq!(c.sky_time_mapping_id(), Some("1797101584233490577"));
        let mut bad = c.clone();
        bad.science["sky_time"]["boards"]["130"]["anchor_utc_ns"] = json!("1700000001000000000");
        assert!(bad.validate_sky_time().is_err());
        let mut bad = c.clone();
        bad.science["raw_sample0_offsets"]["1"] = json!("9007199574740994");
        assert!(bad.validate_sky_time().is_err());
        let mut bad = c.clone();
        bad.science["model"] =
            json!({"compensation":"off","sky_time":{"source":"system_pps","mapping_id":"1"}});
        assert!(bad.validate_sky_time().is_err());
        let mut missing = c;
        missing.science["sky_time"] = Value::Null;
        assert!(missing.validate_sky_time().is_err());
        missing.science["environment"] = json!({});
        missing.validate_sky_time().unwrap();
        assert_eq!(missing.sky_time_mapping_id(), None);
    }
}
