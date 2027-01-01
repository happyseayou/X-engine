//! Bounded commissioning admission, never UTC or scientific qualification.
//! Physical PPS bracketing and original scheduled-start readbacks are checked
//! alongside two actual SPEC8 packets per board. Packet identity stays fenced.
use anyhow::{ensure, Context, Result};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use xengine_protocol::T510SpecHeader as Header;
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Proof {
    pub schema: String,
    pub absolute_time_qualified: bool,
    pub science_qualified: bool,
    pub generation: String,
    pub observation_tag: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sample_rate_hz: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub spectrum_stride_raw_ticks: Option<u32>,
    pub boards: Vec<Board>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Board {
    pub board_id: u16,
    pub edge_bracket_ns: [String; 2],
    pub edge_sample0: String,
    pub edge_pps_sequence: String,
    pub target_pps_count: String,
    pub actual_commit_pps_count: String,
    pub actual_epoch_raw_sample0: String,
    pub actual_first_spec_sample0: String,
    pub quantization_uncertainty_ticks: u32,
    pub headers: Vec<Vec<u8>>,
}
fn n(s: &str) -> Result<u64> {
    ensure!(!s.is_empty() && s.bytes().all(|b| b.is_ascii_digit()), "decimal string required");
    Ok(s.parse()?)
}
impl Proof {
    pub fn from_contract(c: &Value) -> Result<Option<Self>> {
        let Some(value) = c["science"].get("common_pps_commissioning") else { return Ok(None) };
        let p: Self = serde_json::from_value(value.clone())?;
        p.validate(c)?;
        Ok(Some(p))
    }
    pub fn validate(&self, c: &Value) -> Result<()> {
        ensure!(!self.absolute_time_qualified && !self.science_qualified,
            "commissioning proof cannot grant UTC or science qualification");
        let rate = u32::try_from(c["sample_rate_hz"].as_u64().context("sample rate required")?)?;
        let stride = xengine_protocol::stage32_sample0_stride_raw(rate).context("unsupported sample rate")?;
        match self.schema.as_str() {
            "common-pps-commissioning.v1" => ensure!(rate == 320_000_000 && self.sample_rate_hz.is_none()
                && self.spectrum_stride_raw_ticks.is_none(), "v1 commissioning requires the original 320 MS/s grid"),
            "common-pps-commissioning.v2" => ensure!(self.sample_rate_hz == Some(rate)
                && self.spectrum_stride_raw_ticks == Some(stride), "v2 proof rate/stride differs from contract"),
            _ => anyhow::bail!("unsupported commissioning proof schema"),
        }
        let stride = u64::from(stride);
        ensure!(c["data_origin"] == "hardware" && c["time_kind"] == "relative",
            "commissioning requires real hardware data with relative time");
        let start=n(c["start_sample0"].as_str().context("bounded start")?)?;
        let end=n(c["end_sample0"].as_str().context("bounded end")?)?;
        // Duration belongs to observation control. PPS evidence constrains
        // identity and the measured sample grid, independently of run length.
        ensure!(end > start, "observation end must follow its start");
        let boards=c["boards"].as_array().context("boards")?;
        ensure!((2..=32).contains(&boards.len()) && boards.len()==self.boards.len(), "proof board coverage");
        let generation=n(&self.generation)?;
        let tag=n(&self.observation_tag)?;
        ensure!(generation>0 && tag>0, "scheduled identity required");
        let mut ids=std::collections::BTreeSet::new();
        let mut brackets=Vec::new(); let mut offsets=Vec::new(); let mut first=None;
        for b in &self.boards {
            ensure!(ids.insert(b.board_id), "duplicate proof board");
            let contract=boards.iter().find(|v| v["board_id"]==b.board_id).context("proof board absent")?;
            ensure!(contract["time_qualified"]==false && contract["local_anchor_sample0"]=="0" && contract["common_anchor_sample0"]=="0",
                "commissioning uses measured rebased epochs, not qualified time or invented offsets");
            let lo=n(&b.edge_bracket_ns[0])?; let hi=n(&b.edge_bracket_ns[1])?;
            ensure!(hi>lo && hi-lo<=500_000_000, "PPS edge bracket too wide");
            brackets.push((lo,hi));
            ensure!(b.quantization_uncertainty_ticks<=4, "PPS uncertainty exceeds measured bound");
            let target=n(&b.target_pps_count)?;let edge=n(&b.edge_pps_sequence)?;
            ensure!(target>edge && (2..=60).contains(&(target-edge)) && target==n(&b.actual_commit_pps_count)?, "PPS commit mismatch");
            let residual=i128::from(n(&b.actual_epoch_raw_sample0)?)-i128::from(n(&b.edge_sample0)?)-i128::from(target-edge)*320_000_000;
            ensure!(residual.abs()<=256, "epoch differs from bracketed PPS prediction");offsets.push(residual);
            let origin=n(&b.actual_first_spec_sample0)?;
            let aligned = match rate { 160_000_000 => origin%8==4, 320_000_000 => origin%4096==0, _ => false };
            ensure!(origin>0 && aligned && first.is_none_or(|v| v==origin), "first spectrum origins differ or violate active-path alignment");first=Some(origin);
            ensure!(start>=origin && (start-origin)%stride==0 && (end-start)%stride==0,
                "bounded window differs from measured spectrum grid");
            ensure!(b.headers.len()==2, "two actual output headers required");
            let first=xengine_protocol::SpecGroup::decode(&b.headers[0])?;
            let next=xengine_protocol::SpecGroup::decode(&b.headers[1])?;
            let a=first.headers()[0]; let z=next.headers()[0];
            ensure!(a.contract()==z.contract() && a.spec_sample_rate_hz==rate
                && z.sample0==a.sample0.checked_add(stride*u64::from(a.time_count)).context("packet time overflow")?
                && z.frame_id==a.frame_id.wrapping_add(16) && z.seq_no==a.seq_no.wrapping_add(16)
                && a.block_index==z.block_index && a.sample0>=origin && (a.sample0-origin)%stride==0,
                "output does not prove consecutive common-grid spectra");
            for h in first.headers().iter().chain(next.headers()) {
                ensure!(h.board_id==b.board_id && h.version==8 && h.correction_valid() && h.epoch_mode==2
                    && h.sync_status as u32 & xengine_protocol::REQUIRED_STAGE32_SYNC == xengine_protocol::REQUIRED_STAGE32_SYNC
                    && h.sync_generation==generation && h.sync_observation_tag==tag && h.independent.time_anchor_sample0==0
                    && h.independent.time_anchor_tai_seconds==0 && h.independent.time_anchor_tai_fraction_ns==0
                    && h.independent.independent_quality>>32==4, "output identity differs from commissioning proof");
            }
        }
        ensure!(brackets.iter().map(|v|v.0).max()<brackets.iter().map(|v|v.1).min(), "no overlapping common PPS edge brackets");
        ensure!(offsets.iter().max().unwrap()-offsets.iter().min().unwrap()<=4, "inter-board epoch offset exceeds four ticks");
        Ok(())
    }
    pub fn validate_packet(&self, h: &Header) -> Result<()> {
        let b=self.boards.iter().find(|b|b.board_id==h.board_id).context("unproven board")?;
        let prior=Header::decode(&b.headers[0])?;
        let stride=u64::from(xengine_protocol::stage32_sample0_stride_raw(prior.spec_sample_rate_hz).context("unsupported packet rate")?);
        let origin=n(&b.actual_first_spec_sample0)?;
        ensure!(h.contract()==prior.contract() && h.independent.receive_session_id==prior.independent.receive_session_id
            && h.independent.time_mapping_id==prior.independent.time_mapping_id
            && h.independent.time_anchor_sample0==0 && h.independent.time_anchor_tai_seconds==0
            && h.independent.time_anchor_tai_fraction_ns==0 && h.independent.independent_quality>>32==4
            && h.sample0>=origin && (h.sample0-origin)%stride==0,
            "common PPS commissioning identity changed");
        Ok(())
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    fn fixture() -> (Proof, Value) {
        let mut rows=Vec::new();
        for id in [1,130] {
            let mut h=Header::new_with_sample_rate(id,15,8,320_000_000).unwrap();
            h.version=8;h.spec_status_flags |= 1<<27;
            h.independent.receive_session_id=id as u64+1;
            h.independent.time_mapping_id=9;
            h.independent.independent_quality=4u64<<32;
            let mut z=h;z.frame_id+=16;z.seq_no+=16;z.sample0+=4096;
            rows.push(Board { board_id:id,edge_bracket_ns:["1000".into(),"2000".into()],edge_sample0:"1000000".into(),edge_pps_sequence:"10".into(),target_pps_count:"50".into(),actual_commit_pps_count:"50".into(),actual_epoch_raw_sample0:"12801000000".into(),actual_first_spec_sample0:"32768".into(),quantization_uncertainty_ticks:4,headers:vec![h.encode(),z.encode()] });
        }
        (Proof {schema:"common-pps-commissioning.v1".into(),absolute_time_qualified:false,science_qualified:false,generation:"1".into(),observation_tag:"1".into(),sample_rate_hz:None,spectrum_stride_raw_ticks:None,boards:rows},json!({"data_origin":"hardware","time_kind":"relative","sample_rate_hz":320000000,"start_sample0":"3200000000","end_sample0":"99200000000","boards":[{"board_id":1,"time_qualified":false,"local_anchor_sample0":"0","common_anchor_sample0":"0"},{"board_id":130,"time_qualified":false,"local_anchor_sample0":"0","common_anchor_sample0":"0"}]}))
    }
    #[test]
    fn spec8_numeric_mask_does_not_block_pps_or_weaken_identity() {
        let (mut proof, contract) = fixture();
        for i in [1, 0] {
            proof.boards[0].headers[i][82] |= 8;
            proof.validate(&contract).unwrap();
        }
        proof.boards[0].headers[1][80] |= xengine_protocol::SPEC_PFB_DATA_HALT_FLAG as u8;
        assert!(proof.validate(&contract).is_err());
    }

    #[test] fn measured_commissioning_admission_and_fail_closed_mutations() {
        let (p,c)=fixture();p.validate(&c).unwrap();
        let mut wrong=c.clone();wrong["time_kind"]=json!("tai");assert!(p.validate(&wrong).is_err());
        wrong=c.clone();wrong["end_sample0"]=c["start_sample0"].clone();assert!(p.validate(&wrong).is_err());
        let mut q=p.clone();q.boards[1].edge_bracket_ns=["3000".into(),"4000".into()];assert!(q.validate(&c).is_err());
        q=p.clone();q.boards[1].actual_epoch_raw_sample0="12801000008".into();assert!(q.validate(&c).is_err());
        q=p.clone();q.boards[1].actual_commit_pps_count="51".into();assert!(q.validate(&c).is_err());
        q=p.clone();q.science_qualified=true;assert!(q.validate(&c).is_err());
        q=p.clone();q.boards[1].board_id=1;assert!(q.validate(&c).is_err());
        q=p.clone();q.boards[1].headers[1]=q.boards[1].headers[0].clone();assert!(q.validate(&c).is_err());
    }
    #[test] fn observed_stream_cannot_change_sync_or_receiver_identity() {
        let (p,_)=fixture();let h=Header::decode(&p.boards[0].headers[0]).unwrap();p.validate_packet(&h).unwrap();
        let mut z=h;z.sync_generation+=1;assert!(p.validate_packet(&z).is_err());
        z=h;z.independent.receive_session_id+=1;assert!(p.validate_packet(&z).is_err());
        z=h;z.independent.time_mapping_id+=1;assert!(p.validate_packet(&z).is_err());
    }
    #[test] fn observation_duration_is_independent_of_pps_evidence() {
        let (p,mut c)=fixture();
        let start=n(c["start_sample0"].as_str().unwrap()).unwrap();
        for seconds in [300u64,3600,86400] {
            c["end_sample0"]=json!((start+seconds*320_000_000).to_string());
            p.validate(&c).unwrap();
        }
        let mut q=p.clone();q.science_qualified=true;assert!(q.validate(&c).is_err());
        q=p.clone();q.absolute_time_qualified=true;assert!(q.validate(&c).is_err());
        let mut changed=c.clone();changed["end_sample0"]=json!((start-4096).to_string());assert!(p.validate(&changed).is_err());
        changed=c.clone();changed["end_sample0"]=json!((start+1).to_string());assert!(p.validate(&changed).is_err());
        changed=c.clone();changed["time_kind"]=json!("tai");assert!(p.validate(&changed).is_err());
        q=p.clone();q.boards[1].actual_epoch_raw_sample0="12801000008".into();assert!(q.validate(&c).is_err());
    }
    #[test]
    fn iq8_proof_checks_both_physical_packets_and_all_slots() {
        let (mut proof,c)=fixture();
        for b in &mut proof.boards {
            for (i,bytes) in b.headers.iter_mut().enumerate() {
                let mut h=Header::decode(bytes).unwrap();
                h.time_count=2;
                h.payload_format=1;
                h.scale_mode=257;
                h.product_id+=1;
                h.sample0+=i as u64*4096;
                let next=Header {sample0:h.sample0+4096,time_index:1,..h};
                *bytes=xengine_protocol::SpecGroup::encode(&[h,next]).unwrap();
            }
        }
        proof.validate(&c).unwrap();
        proof.boards[0].headers[1][256+8*8]=2;
        assert!(proof.validate(&c).is_err());
    }
    #[test] fn v2_narrowband_uses_raw_ticks_and_measured_nonzero_origin() {
        let (mut p,mut c)=fixture();
        p.schema="common-pps-commissioning.v2".into();
        p.sample_rate_hz=Some(160_000_000);p.spectrum_stride_raw_ticks=Some(8192);
        c["sample_rate_hz"]=json!(160_000_000);
        c["start_sample0"]=json!("32788");c["end_sample0"]=json!((32788u64+60*320_000_000).to_string());
        for b in &mut p.boards {
            let mut h=Header::new_with_sample_rate(b.board_id,14,4,160_000_000).unwrap();
            h.version=8;h.spec_status_flags |= 1<<27;h.sample0=32788;
            h.independent.receive_session_id=b.board_id as u64+1;
            h.independent.time_mapping_id=9;h.independent.independent_quality=4u64<<32;
            let mut z=h;z.frame_id+=16;z.seq_no+=16;z.sample0+=8192;
            b.actual_first_spec_sample0="32788".into();b.headers=vec![h.encode(),z.encode()];
        }
        p.validate(&c).unwrap();
        let h=Header::decode(&p.boards[0].headers[0]).unwrap();p.validate_packet(&h).unwrap();
        let mut q=p.clone();q.schema="common-pps-commissioning.v1".into();assert!(q.validate(&c).is_err());
        q=p.clone();q.spectrum_stride_raw_ticks=Some(4096);assert!(q.validate(&c).is_err());
        q=p.clone();q.sample_rate_hz=Some(320_000_000);assert!(q.validate(&c).is_err());
        q=p.clone();q.boards[1].actual_first_spec_sample0="32768".into();assert!(q.validate(&c).is_err());
        let mut z=h;z.frame_id+=16;z.seq_no+=16;z.sample0+=4096;assert!(p.validate_packet(&z).is_err());
        q=p.clone();q.boards[0].headers[1]=z.encode();assert!(q.validate(&c).is_err());
        z=h;z.independent.receive_session_id+=1;assert!(p.validate_packet(&z).is_err());
        let mut wrong=c.clone();wrong["start_sample0"]=json!("32768");assert!(p.validate(&wrong).is_err());
    }
}
