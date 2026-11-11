//! Local-only control contract. Ownership fences all mutations and operation IDs
//! persist before execution, so a lost response cannot cause a replayed write.
use super::*;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Input {
    pub global_input: u32,
    pub board_id: u16,
    pub board_input: u32,
    pub antenna: String,
    pub polarization: String,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Contract {
    pub contract_version: u32,
    pub config_hash: String,
    pub board_id: u16,
    pub sample_rate_hz: u32,
    pub center_hz: f64,
    pub protocol_version: u16,
    pub core_version: String,
    pub input_kind: String,
    pub input_map: Vec<Input>,
    pub source: Value,
    pub hardware: Value,
    pub time: Value,
    #[serde(default)]
    pub metadata: Value,
    #[serde(default)]
    pub tracking_plan: Option<TrackingPlan>,
}
impl Contract {
    pub fn validate(&self, board: u16) -> Result<()> {
        if self.contract_version != 1
            || self.config_hash.trim().is_empty()
            || self.board_id != board
            || ![160_000_000, 320_000_000].contains(&self.sample_rate_hz)
            || !self.center_hz.is_finite()
            || self.center_hz <= 0.
            || self.input_kind.trim().is_empty()
            || self.input_map.len() != 8
            || self.input_map.iter().enumerate().any(|(n, i)| {
                i.global_input != n as u32
                    || i.board_input != n as u32
                    || i.board_id != board
                    || i.antenna.trim().is_empty()
            })
        {
            bail!("invalid current observation identity/input/rate contract")
        }
        if !matches!(
            (self.protocol_version, self.core_version.as_str()),
            (4, "0x00010038") | (5, "0x00010039")
        ) {
            bail!(
                "protocol/core mismatch: v4/core38 is fixed only; v5/core39 required for tracking"
            )
        }
        if !self.source.is_object() || !self.hardware.is_object() || !self.time.is_object() {
            bail!("source, hardware and time readback objects are required")
        }
        if self.source["core_version"].as_str() != Some(self.core_version.as_str())
            || self.hardware["board_id"].as_u64() != Some(u64::from(board))
            || self.hardware["sample_rate_msps"].as_u64()
                != Some(u64::from(self.sample_rate_hz / 1_000_000))
        {
            bail!("contract core/board/rate disagrees with actual F readback")
        }
        if let Some(cfg)=self.metadata.pointer("/science_model/request") {
            if cfg.get("source_kind").and_then(Value::as_str).is_some_and(|k|k!="tone") ||
                cfg.get("bandwidth_hz").and_then(Value::as_u64).unwrap_or(0)!=0 {
                bail!("current managed science supports tone only")
            }
            if let Some(source)=self.source.get("science_source") {
                if source.get("waveform_id").is_some_and(|v|v.as_u64()!=Some(0x544f4e31)) {
                    bail!("unqualified source waveform identity")
                }
                if source.get("marker_active").and_then(Value::as_bool)==Some(true) {
                    bail!("prepare observation before enabling calibration marker")
                }
            }
        }
        if let Some(plan) = &self.tracking_plan {
            if self.protocol_version != 5 {
                bail!("approved tracking requires SPEC v5")
            }
            plan.validate()?;
        }
        Ok(())
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TrackingSegment {
    pub segment_id: String,
    pub model_reference_sample0: String,
    pub valid_until_sample0: String,
    pub source_epoch: String,
    pub source_model_id: String,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TrackingPlan {
    pub plan_id: String,
    pub plan_tag: String,
    pub configuration_crc32: u32,
    /// None while hardware has not returned its immutable next-frame origin.
    pub origin_sample0: Option<String>,
    pub segments: Vec<TrackingSegment>,
}
impl TrackingPlan {
    pub fn validate(&self) -> Result<()> {
        if self.plan_id.trim().is_empty() || self.segments.is_empty() || self.segments.len() > 4096
        {
            bail!("invalid tracking plan")
        }
        decimal(&self.plan_tag)?;
        if let Some(origin) = &self.origin_sample0 {
            decimal(origin)?;
        }
        let mut last = None;
        let mut source = None;
        let mut last_id = 0;
        for s in &self.segments {
            let (start, end, id, epoch) = (
                decimal(&s.model_reference_sample0)?,
                decimal(&s.valid_until_sample0)?,
                decimal(&s.segment_id)?,
                decimal(&s.source_epoch)?,
            );
            decimal(&s.source_model_id)?;
            if start >= end || id <= last_id || epoch == 0 {
                bail!("invalid segment order/validity/source epoch")
            }
            if last.is_some_and(|x| start != x) {
                bail!("approved offsets must be contiguous")
            }
            if source.is_some_and(|x| epoch != x) {
                bail!("tracking plan cannot cross a source reset")
            }
            last = Some(end);
            source = Some(epoch);
            last_id = id;
        }
        Ok(())
    }
    pub fn accepts(&self, row: &NativeProduct) -> bool {
        let first = if row.n_valid.first().copied().unwrap_or(0) == 0 {
            row.model.effective_sample0.max(row.sample0_start)
        } else {
            row.first_sample0
        };
        let last = if row.n_valid.first().copied().unwrap_or(0) == 0 {
            row.sample0_end.saturating_sub(1)
        } else {
            row.last_sample0
        };
        self.accepts_range(row.model, first, last, row.n_valid.iter().all(|&n| n == 0))
    }
    pub fn accepts_samples(
        &self,
        m: xengine_protocol::CorrectionIdentity,
        first: u64,
        last: u64,
    ) -> bool {
        self.accepts_range(m, first, last, false)
    }
    pub fn accepts_pending_samples(
        &self,
        m: xengine_protocol::CorrectionIdentity,
        first: u64,
        last: u64,
    ) -> bool {
        self.accepts_range(m, first, last, true)
    }
    fn accepts_range(
        &self,
        m: xengine_protocol::CorrectionIdentity,
        first: u64,
        last: u64,
        pending: bool,
    ) -> bool {
        let Some(origin) = self.origin_sample0.as_ref().and_then(|s| decimal(s).ok()) else {
            return false;
        };
        if decimal(&self.plan_tag).ok() != Some(m.model_tag)
            || m.configuration_crc32 != self.configuration_crc32
        {
            return false;
        }
        self.segments.iter().any(|s| {
            let start = decimal(&s.model_reference_sample0)
                .ok()
                .and_then(|v| v.checked_add(origin));
            let end = decimal(&s.valid_until_sample0)
                .ok()
                .and_then(|v| v.checked_add(origin));
            decimal(&s.segment_id).ok() == Some(m.correction_id)
                && start == Some(m.model_reference_sample0)
                && end == Some(m.model_valid_until_sample0)
                && decimal(&s.source_epoch).ok() == Some(m.source_epoch)
                && decimal(&s.source_model_id).ok() == Some(m.source_model_id)
                && (if pending && m.effective_sample0 == 0 {
                    first >= m.model_reference_sample0
                } else {
                    m.effective_sample0 >= m.model_reference_sample0
                        && m.effective_sample0 < m.model_valid_until_sample0
                        && first >= m.effective_sample0
                })
                && last < m.model_valid_until_sample0
        })
    }
}
pub fn decimal(s: &str) -> Result<u64> {
    if s.is_empty() || !s.bytes().all(|b| b.is_ascii_digit()) {
        bail!("uint64 values require decimal strings")
    }
    Ok(s.parse()?)
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Request {
    pub observation_id: String,
    pub owner_generation: String,
    pub operation_id: String,
    #[serde(default)]
    pub contract: Option<Contract>,
    #[serde(default)]
    pub drain: Option<bool>,
    #[serde(default)]
    pub mode: Option<String>,
    #[serde(default)]
    pub duration_seconds: Option<u64>,
    #[serde(default)]
    pub selection: Option<Value>,
    #[serde(default)]
    pub source: Option<Value>,
    #[serde(default)]
    pub hardware: Option<Value>,
    #[serde(default)]
    pub plan: Option<TrackingPlan>,
}
#[derive(Clone, Default, Serialize, Deserialize)]
pub struct State {
    pub observation_id: String,
    pub owner_generation: u64,
    pub contract: Option<Contract>,
    pub operations: BTreeMap<String, Operation>,
    #[serde(default)]
    pub prepared: bool,
}
#[derive(Clone, Serialize, Deserialize)]
pub struct Operation {
    pub fingerprint: String,
    pub state: String,
    pub result: Value,
}
impl State {
    pub fn begin(&mut self, action: &str, req: &Request, active: bool) -> Result<Option<Value>> {
        let owner = decimal(&req.owner_generation)?;
        if owner == 0
            || req.observation_id.trim().is_empty()
            || req.operation_id.is_empty()
            || req.operation_id.len() > 128
        {
            bail!("observation, positive owner generation and operation ID required")
        }
        let fingerprint = hex::encode(Sha256::digest(serde_json::to_vec(&(action, req))?));
        if let Some(op) = self.operations.get(&req.operation_id) {
            if op.fingerprint != fingerprint {
                bail!("operation_id reused with different request")
            }
            if op.state == "pending" {
                bail!("operation outcome unknown after interruption; reconcile status before further writes")
            }
            return Ok(Some(op.result.clone()));
        }
        if owner < self.owner_generation
            || (active
                && (owner != self.owner_generation || req.observation_id != self.observation_id))
        {
            bail!("owner fence rejected stale or conflicting observation")
        }
        // A failed Hub configuration can precede prepare. An idle, unprepared
        // engine has nothing to drain; permit its non-stale stop without taking
        // ownership. Active or prepared observations keep the strict owner fence.
        let idle_stop = action == "stop" && !active && !self.prepared;
        if action != "prepare" && !idle_stop
            && (owner != self.owner_generation || req.observation_id != self.observation_id)
        {
            bail!("operation does not own the observation")
        }
        if action != "stop" && self.operations.values().any(|op| op.state == "pending") {
            bail!("interrupted operation requires owner stop/drain reconciliation before further writes")
        }
        if action != "stop" && self.operations.len() >= 4096 {
            bail!("operation ledger full; owner stop/drain remains available, then controlled archival is required")
        }
        if action == "prepare" {
            if active || self.prepared {
                bail!("observation is already prepared/running")
            }
            self.prepared = true;
            self.observation_id = req.observation_id.clone();
            self.owner_generation = owner;
            self.contract = Some(
                req.contract
                    .clone()
                    .ok_or_else(|| anyhow!("prepare requires contract"))?,
            );
        }
        self.operations.insert(
            req.operation_id.clone(),
            Operation {
                fingerprint,
                state: "pending".into(),
                result: Value::Null,
            },
        );
        Ok(None)
    }
    pub fn complete(&mut self, id: &str, value: Value) {
        if let Some(op) = self.operations.get_mut(id) {
            op.state = "complete".into();
            op.result = value;
        }
    }
    pub fn public(&self) -> Value {
        json!({"observation_id":self.observation_id,"owner_generation":self.owner_generation.to_string(),"contract":self.contract,"prepared":self.prepared,"operations":self.operations})
    }
}
impl Engine {
    pub(crate) fn save_managed(&self) -> Result<()> {
        let path = self.config.data_root.join("managed-state.json");
        let next = path.with_extension("json.next");
        fs::write(&next, serde_json::to_vec_pretty(&*self.managed.lock())?)?;
        std::fs::File::open(&next)?.sync_all()?;
        fs::rename(next, path)?;
        std::fs::File::open(&self.config.data_root)?.sync_all()?;
        Ok(())
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    fn request() -> Request {
        serde_json::from_value(
            json!({"observation_id":"o","owner_generation":"1","operation_id":"a"}),
        )
        .unwrap()
    }
    #[test]
    fn broadband_science_contract_is_rejected() {
        let mut v:Value=serde_json::from_str(include_str!("../../../docs/managed-contract.json")).unwrap();
        let c=&mut v["paths"]["POST /api/managed/prepare"]["contract"];
        c["metadata"]=json!({"science_model":{"request":{"source_kind":"common_broadband","bandwidth_hz":80000000}}});
        let contract:Contract=serde_json::from_value(c.clone()).unwrap();
        assert!(contract.validate(contract.board_id).is_err());
    }
    #[test]
    fn stale_owner_and_idempotent_operations() {
        let mut s = State {
            observation_id: "o".into(),
            owner_generation: 1,
            ..Default::default()
        };
        let mut r = request();
        assert!(s.begin("stop", &r, true).unwrap().is_none());
        assert!(s.begin("stop", &r, true).is_err());
        s.complete("a", json!({"accepted":true}));
        assert_eq!(
            s.begin("stop", &r, true).unwrap(),
            Some(json!({"accepted":true}))
        );
        r.drain = Some(true);
        assert!(s.begin("stop", &r, true).is_err());
        r.operation_id = "b".into();
        r.owner_generation = "0".into();
        assert!(s.begin("stop", &r, true).is_err());
        r.owner_generation = "2".into();
        assert!(s.begin("stop", &r, true).is_err());
    }
    #[test]
    fn contract_uses_readback_and_unresolved_origin_is_not_approved() {
        let doc: Value =
            serde_json::from_str(include_str!("../../../docs/managed-contract.json")).unwrap();
        let mut c: Contract =
            serde_json::from_value(doc["paths"]["POST /api/managed/prepare"]["contract"].clone())
                .unwrap();
        c.validate(1).unwrap();
        let plan = c.tracking_plan.as_ref().unwrap();
        assert!(!plan.accepts_samples(xengine_protocol::CorrectionIdentity::default(), 0, 0));
        c.hardware["board_id"] = json!(2);
        assert!(c.validate(1).is_err());
        c.hardware["board_id"] = json!(1);
        c.protocol_version = 4;
        assert!(c.validate(1).is_err());
    }
    #[test]
    fn invalid_prefix_can_precede_effective_but_valid_samples_cannot() {
        let doc: Value =
            serde_json::from_str(include_str!("../../../docs/managed-contract.json")).unwrap();
        let mut p: TrackingPlan = serde_json::from_value(
            doc["paths"]["POST /api/managed/prepare"]["contract"]["tracking_plan"].clone(),
        )
        .unwrap();
        p.origin_sample0 = Some("3416".into());
        let m = xengine_protocol::CorrectionIdentity {
            correction_id: 1,
            model_tag: 11,
            configuration_crc32: 123,
            effective_sample0: 0,
            model_reference_sample0: 3416,
            model_valid_until_sample0: 640003416,
            source_epoch: 1,
            source_model_id: 1,
        };
        assert!(p.accepts_pending_samples(m, 3416, 3420));
        assert!(!p.accepts_samples(m, 3416, 3420));
        assert!(!p.accepts_pending_samples(m, 0, 3420));
    }
    #[test]
    fn pending_operation_fences_other_writes_but_owner_can_stop() {
        let mut s = State {
            observation_id: "o".into(),
            owner_generation: 1,
            ..Default::default()
        };
        let mut r = request();
        s.begin("record/start", &r, true).unwrap();
        r.operation_id = "b".into();
        assert!(s.begin("hardware", &r, true).is_err());
        assert!(s.begin("stop", &r, true).is_ok());
    }
    #[test]
    fn unknown_fields_and_numeric_owner_rejected() {
        assert!(serde_json::from_value::<Request>(
            json!({"observation_id":"o","owner_generation":1,"operation_id":"a"})
        )
        .is_err());
        assert!(serde_json::from_value::<Request>(json!({"observation_id":"o","owner_generation":"1","operation_id":"a","integration_frames":100})).is_err());
    }
}
