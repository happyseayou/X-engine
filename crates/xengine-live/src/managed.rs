//! Local-only control contract. Ownership fences all mutations and operation IDs
//! persist before execution, so a lost response cannot cause a replayed write.
use super::*;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

#[cfg(test)]
mod hub_contract_tests {
    use super::*;
    #[test]
    #[ignore = "requires the actual contract exported by the Hub runtime gate"]
    fn accepts_contracts_exported_by_hub_runtime_without_losing_integer_identity() {
        let path =
            std::env::var("T510_INTERFEROMETER_CONTRACTS").expect("Hub export file required");
        let values: Vec<Value> = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
        assert!(!values.is_empty());
        for value in values {
            let contract: Contract = serde_json::from_value(value.clone()).unwrap();
            contract.validate(contract.board_id).unwrap();
            let independent = contract
                .tracking_plan
                .as_ref()
                .unwrap()
                .independent
                .as_ref()
                .unwrap();
            assert!(decimal(&independent.time_anchor_sample0).unwrap() > 1u64 << 63);
            assert!(decimal(&independent.receive_session_id).unwrap() > 1u64 << 53);
            let mut corrupted = value.clone();
            corrupted["time"]["anchor_sample0"] = json!("9223372036854775808");
            let rejected: Contract = serde_json::from_value(corrupted).unwrap();
            assert!(rejected.validate(rejected.board_id).is_err());
        }
    }
}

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
        if ![1, 2].contains(&self.contract_version)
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
            (4, "0x00010038") | (5, "0x00010039") | (6, "0x0001003a")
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
        if self.contract_version == 2 {
            if self.protocol_version != 6
                || !["external", "dac_loopback"].contains(&self.input_kind.as_str())
                || self
                    .tracking_plan
                    .as_ref()
                    .and_then(|p| p.independent.as_ref())
                    .is_none_or(|p| (self.input_kind == "dac_loopback") != p.source.is_some())
            {
                bail!("independent input/time contract required")
            }
            let p = self
                .tracking_plan
                .as_ref()
                .unwrap()
                .independent
                .as_ref()
                .unwrap();
            for (key, expected) in [
                ("mapping_id", &p.time_mapping_id),
                ("anchor_sample0", &p.time_anchor_sample0),
                ("anchor_tai_seconds", &p.time_anchor_tai_seconds),
                ("anchor_tai_fraction_ns", &p.time_anchor_tai_fraction_ns),
            ] {
                if self.time[key].as_str() != Some(expected.as_str()) {
                    bail!("contract time mapping differs from approved plan")
                }
            }
            let expected = match p.time_quality {
                1 => "tai",
                2 => "simulated",
                4 => "relative",
                _ => bail!("time quality"),
            };
            if self.time["kind"] != expected {
                bail!("contract sky time kind differs from approved plan")
            }
        } else if self.protocol_version == 6 {
            bail!("v6 requires contract version 2")
        }
        if self.contract_version == 1 {
            if let Some(cfg) = self.metadata.pointer("/science_model/request") {
                if cfg
                    .get("source_kind")
                    .and_then(Value::as_str)
                    .is_some_and(|k| k != "tone")
                    || cfg.get("bandwidth_hz").and_then(Value::as_u64).unwrap_or(0) != 0
                {
                    bail!("current managed science supports tone only")
                }
                if let Some(source) = self.source.get("science_source") {
                    if source
                        .get("waveform_id")
                        .is_some_and(|v| v.as_u64() != Some(0x544f4e31))
                    {
                        bail!("unqualified source waveform identity")
                    }
                    if source.get("marker_active").and_then(Value::as_bool) == Some(true) {
                        bail!("prepare observation before enabling calibration marker")
                    }
                }
            }
        }
        if let Some(plan) = &self.tracking_plan {
            if ![5, 6].contains(&self.protocol_version) {
                bail!("approved tracking requires SPEC v5")
            }
            plan.validate()?;
        }
        Ok(())
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SourceInterval {
    pub model_id: String,
    pub reference_sample0: String,
    pub valid_until_sample0: String,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SourceApproval {
    pub source_epoch: String,
    pub intervals: Vec<SourceInterval>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IndependentPlan {
    pub receive_session_id: String,
    pub time_mapping_id: String,
    pub time_anchor_sample0: String,
    pub time_anchor_tai_seconds: String,
    pub time_anchor_tai_fraction_ns: String,
    pub time_quality: u32,
    pub source: Option<SourceApproval>,
}
impl IndependentPlan {
    pub fn validate(&self) -> Result<()> {
        if decimal(&self.receive_session_id)? == 0
            || decimal(&self.time_mapping_id)? == 0
            || decimal(&self.time_anchor_tai_fraction_ns)? >= 1_000_000_000
            || ![1, 2, 4].contains(&self.time_quality)
        {
            bail!("invalid receiver/time identity")
        }
        decimal(&self.time_anchor_sample0)?;
        let seconds = decimal(&self.time_anchor_tai_seconds)?;
        if self.time_quality == 1 && seconds == 0 {
            bail!("TAI epoch missing")
        }
        if let Some(source) = &self.source {
            if decimal(&source.source_epoch)? == 0
                || source.intervals.is_empty()
                || source.intervals.len() > 16384
            {
                bail!("source approval missing")
            }
            let mut end = None;
            let mut id = 0;
            for s in &source.intervals {
                let a = decimal(&s.reference_sample0)?;
                let b = decimal(&s.valid_until_sample0)?;
                let next = decimal(&s.model_id)?;
                if b.checked_sub(a) != Some(640_000_000)
                    || next <= id
                    || end.is_some_and(|e| a != e)
                {
                    bail!("source interval order")
                }
                end = Some(b);
                id = next;
            }
        }
        Ok(())
    }
    pub fn accepts(&self, m: xengine_protocol::CorrectionIdentity, first: u64, last: u64) -> bool {
        let i = m.independent;
        if i.receive_session_id.to_string() != self.receive_session_id
            || i.time_mapping_id.to_string() != self.time_mapping_id
            || i.time_anchor_sample0.to_string() != self.time_anchor_sample0
            || i.time_anchor_tai_seconds.to_string() != self.time_anchor_tai_seconds
            || i.time_anchor_tai_fraction_ns.to_string() != self.time_anchor_tai_fraction_ns
            || i.independent_quality >> 32
                != u64::from(self.time_quality) | (if self.source.is_some() { 0x100 } else { 0 })
            || !i.valid(first, m.source_epoch, m.source_model_id)
            || !i.valid(last, m.source_epoch, m.source_model_id)
        {
            return false;
        }
        match &self.source {
            None => true,
            Some(s) => {
                m.source_epoch.to_string() == s.source_epoch
                    && s.intervals.iter().any(|v| {
                        m.source_model_id.to_string() == v.model_id
                            && i.source_reference_sample0.to_string() == v.reference_sample0
                            && i.source_valid_until_sample0.to_string() == v.valid_until_sample0
                    })
            }
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TrackingSegment {
    #[serde(default)]
    pub revision_id: Option<String>,
    pub segment_id: String,
    pub model_reference_sample0: String,
    pub valid_until_sample0: String,
    pub source_epoch: String,
    pub source_model_id: String,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TrackingPlan {
    #[serde(default)]
    pub independent: Option<IndependentPlan>,
    pub plan_id: String,
    pub plan_tag: String,
    pub configuration_crc32: u32,
    /// None while hardware has not returned its immutable next-frame origin.
    pub origin_sample0: Option<String>,
    pub segments: Vec<TrackingSegment>,
}
impl TrackingPlan {
    pub fn validate(&self) -> Result<()> {
        if self.plan_id.trim().is_empty() || self.segments.is_empty() || self.segments.len() > 16384
        {
            bail!("invalid tracking plan")
        }
        decimal(&self.plan_tag)?;
        if let Some(independent) = &self.independent {
            independent.validate()?;
            if self.origin_sample0.as_deref() != Some("0") {
                bail!("independent model references are absolute; origin must be zero")
            }
        }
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
            if start >= end || id <= last_id || (epoch == 0 && self.independent.is_none()) {
                bail!("invalid segment order/validity/source epoch")
            }
            if last.is_some_and(|x| start != x) {
                bail!("approved offsets must be contiguous")
            }
            if source.is_some_and(|x| epoch != x) {
                bail!("tracking plan cannot cross a source reset")
            }
            if self.independent.is_some() {
                if epoch != 0
                    || decimal(&s.source_model_id)? != 0
                    || s.revision_id
                        .as_ref()
                        .is_none_or(|v| decimal(v).map_or(true, |n| n == 0))
                {
                    bail!("receiver model must carry revision and no source dependency")
                }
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
        if (self.independent.is_none() && decimal(&self.plan_tag).ok() != Some(m.model_tag))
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
                && (if let Some(plan) = &self.independent {
                    s.revision_id.as_ref().and_then(|v| decimal(v).ok()) == Some(m.model_tag)
                        && plan.accepts(m, first, last)
                } else {
                    decimal(&s.source_epoch).ok() == Some(m.source_epoch)
                        && decimal(&s.source_model_id).ok() == Some(m.source_model_id)
                })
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
    pub dump_ms: Option<u64>,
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
    pub archived_operation_count: u64,
    #[serde(default)]
    pub prepared: bool,
}
#[derive(Clone, Serialize, Deserialize)]
pub struct Operation {
    pub fingerprint: String,
    pub state: String,
    pub result: Value,
}
impl Operation {
    pub fn replay(&self, action: &str, req: &Request) -> Result<Value> {
        let fingerprint = hex::encode(Sha256::digest(serde_json::to_vec(&(action, req))?));
        if self.fingerprint != fingerprint {
            bail!("operation_id reused with different request")
        }
        if self.state != "complete" {
            bail!("operation outcome unknown after interruption; reconcile status before further writes")
        }
        Ok(self.result.clone())
    }
}

// Completed operations are immutable disk receipts, not a lifetime quota.
// Only the small hot window and unresolved operations stay in managed-state.
const HOT_OPERATIONS: usize = 128;
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Receipt {
    schema: String,
    operation_id: String,
    operation: Operation,
}
fn receipt_path(root: &std::path::Path, id: &str) -> Result<PathBuf> {
    if id.is_empty() || id.len() > 128 {
        bail!("invalid operation ID")
    }
    let key = hex::encode(Sha256::digest(id.as_bytes()));
    Ok(root.join("managed-operations").join(format!("{key}.json")))
}
fn read_receipt(root: &std::path::Path, id: &str) -> Result<Option<Operation>> {
    let path = receipt_path(root, id)?;
    let data = match fs::read(&path) {
        Ok(data) => data,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e.into()),
    };
    let receipt: Receipt = serde_json::from_slice(&data)?;
    if receipt.schema != "xengine.managed_operation.v1"
        || receipt.operation_id != id
        || receipt.operation.state != "complete"
    {
        bail!("invalid managed operation receipt: {}", path.display())
    }
    Ok(Some(receipt.operation))
}
fn archive_completed(root: &std::path::Path, state: &mut State) -> Result<()> {
    let excess = state.operations.len().saturating_sub(HOT_OPERATIONS);
    if excess == 0 {
        return Ok(());
    }
    let ids: Vec<_> = state
        .operations
        .iter()
        .filter(|(_, op)| op.state == "complete")
        .take(excess)
        .map(|(id, _)| id.clone())
        .collect();
    if ids.is_empty() {
        return Ok(());
    }
    let dir = root.join("managed-operations");
    fs::create_dir_all(&dir)?;
    std::fs::File::open(root)?.sync_all()?;
    for id in ids {
        let op = &state.operations[&id];
        if let Some(existing) = read_receipt(root, &id)? {
            if serde_json::to_value(&existing)? != serde_json::to_value(op)? {
                bail!("immutable managed operation receipt conflict: {id}")
            }
        } else {
            use std::io::Write;
            let path = receipt_path(root, &id)?;
            let nonce = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)?
                .as_nanos();
            let next = path.with_extension(format!("{}.{}.next", std::process::id(), nonce));
            let mut file = fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&next)?;
            serde_json::to_writer(
                &mut file,
                &Receipt {
                    schema: "xengine.managed_operation.v1".into(),
                    operation_id: id.clone(),
                    operation: op.clone(),
                },
            )?;
            file.flush()?;
            file.sync_all()?;
            // Atomic create, never replace an existing receipt. Failed writes
            // leave the inline ledger and temporary evidence intact.
            fs::hard_link(&next, &path)?;
            std::fs::File::open(&dir)?.sync_all()?;
            fs::remove_file(next)?;
        }
        state.operations.remove(&id);
        state.archived_operation_count += 1;
    }
    Ok(())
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
        if let Some(op) = self.operations.get(&req.operation_id) {
            return op.replay(action, req).map(Some);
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
        if action != "prepare"
            && !idle_stop
            && (owner != self.owner_generation || req.observation_id != self.observation_id)
        {
            bail!("operation does not own the observation")
        }
        if action != "stop" && self.operations.values().any(|op| op.state == "pending") {
            bail!("interrupted operation requires owner stop/drain reconciliation before further writes")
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
                fingerprint: hex::encode(Sha256::digest(serde_json::to_vec(&(action, req))?)),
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
        // Status is sampled repeatedly and embedded in observation records.
        // Completed results stay in the durable ledger and the per-operation
        // endpoint; returning them here duplicates the entire ledger on every poll.
        let pending: BTreeMap<_, _> = self
            .operations
            .iter()
            .filter(|(_, op)| op.state == "pending")
            .map(|(id, op)| (id, json!({"fingerprint":op.fingerprint,"state":op.state})))
            .collect();
        let mut contract = serde_json::to_value(&self.contract).unwrap_or(Value::Null);
        if let Some(plan) = &self
            .contract
            .as_ref()
            .and_then(|c| c.tracking_plan.as_ref())
        {
            contract["tracking_plan_sha256"] = json!(hex::encode(Sha256::digest(
                serde_json::to_vec(&serde_json::to_value(plan).unwrap()).unwrap()
            )));
            contract["tracking_plan_segments_total"] = json!(plan.segments.len());
            if plan.segments.len() > 128 {
                contract["tracking_plan"]["segments"] =
                    serde_json::to_value(&plan.segments[plan.segments.len() - 128..]).unwrap();
                contract["tracking_plan_view"] =
                    json!("last_128_segments; complete approval retained internally");
            }
        }
        json!({"observation_id":self.observation_id,"owner_generation":self.owner_generation.to_string(),"contract":contract,"prepared":self.prepared,"operations":pending,"operation_count":self.archived_operation_count+self.operations.len() as u64,"operation_hot_count":self.operations.len(),"operation_archived_count":self.archived_operation_count,"operation_storage":"immutable_disk_receipts","operation_results":"/api/managed/operations/{operation_id}"})
    }
}
impl Engine {
    pub(crate) fn managed_operation(&self, id: &str) -> Result<Option<Operation>> {
        if let Some(op) = self.managed.lock().operations.get(id) {
            return Ok(Some(op.clone()));
        }
        read_receipt(&self.config.data_root, id)
    }
    pub(crate) fn save_managed(&self) -> Result<()> {
        let mut state = self.managed.lock();
        let mut next_state = state.clone();
        archive_completed(&self.config.data_root, &mut next_state)?;
        let path = self.config.data_root.join("managed-state.json");
        let next = path.with_extension("json.next");
        fs::write(&next, serde_json::to_vec_pretty(&next_state)?)?;
        std::fs::File::open(&next)?.sync_all()?;
        fs::rename(next, path)?;
        std::fs::File::open(&self.config.data_root)?.sync_all()?;
        *state = next_state;
        Ok(())
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn legacy_full_ledger_migrates_without_losing_results_or_unknown_operations() {
        let root = std::env::temp_dir().join(format!(
            "x-ledger-migration-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        fs::create_dir_all(&root).unwrap();
        let mut state = State {
            observation_id: "o".into(),
            owner_generation: 1,
            ..Default::default()
        };
        let mut req = request();
        let exact = json!({"accepted":true,"sample0":"18446744073709551615","sum":"-9223372036854775808","phase":52.239282058776524});
        for n in 0..4096 {
            req.operation_id = format!("operation-{n:04}");
            state.begin("hardware", &req, false).unwrap();
            state.complete(&req.operation_id, exact.clone());
        }
        // This is the production failure: a new plan/control request at 4096.
        req.operation_id = "pending-new-plan".into();
        state.begin("plan", &req, true).unwrap();
        let mut legacy = serde_json::to_value(&state).unwrap();
        legacy
            .as_object_mut()
            .unwrap()
            .remove("archived_operation_count");
        let mut state: State = serde_json::from_value(legacy).unwrap();
        archive_completed(&root, &mut state).unwrap();
        assert_eq!(state.operations.len(), HOT_OPERATIONS);
        assert_eq!(state.archived_operation_count, 4097 - HOT_OPERATIONS as u64);
        assert_eq!(state.public()["operation_count"], 4097);
        assert_eq!(state.operations["pending-new-plan"].state, "pending");
        req.operation_id = "operation-0000".into();
        let archived = read_receipt(&root, &req.operation_id).unwrap().unwrap();
        assert_eq!(archived.replay("hardware", &req).unwrap(), exact);
        let bits = archived.result["phase"].as_f64().unwrap().to_bits();
        assert_eq!(bits, 52.239282058776524_f64.to_bits());
        req.owner_generation = "2".into();
        assert!(archived.replay("hardware", &req).is_err());
        // A crash after receipts were durable but before state replacement is
        // repaired by validating existing receipts, never by overwriting them.
        req.owner_generation = "1".into();
        state
            .operations
            .insert(req.operation_id.clone(), archived.clone());
        archive_completed(&root, &mut state).unwrap();
        let path = receipt_path(&root, &req.operation_id).unwrap();
        fs::write(&path, b"broken receipt").unwrap();
        assert!(read_receipt(&root, &req.operation_id).is_err());
        fs::remove_dir_all(root).unwrap();
    }
    fn request() -> Request {
        serde_json::from_value(
            json!({"observation_id":"o","owner_generation":"1","operation_id":"a"}),
        )
        .unwrap()
    }
    #[test]
    fn eight_hour_approval_keeps_full_hash_with_bounded_public_history() {
        let doc: Value =
            serde_json::from_str(include_str!("../../../docs/managed-contract.json")).unwrap();
        let mut c: Contract =
            serde_json::from_value(doc["paths"]["POST /api/managed/prepare"]["contract"].clone())
                .unwrap();
        let p = c.tracking_plan.as_mut().unwrap();
        let base = p.segments[0].clone();
        p.segments.clear();
        for n in 0..14432u64 {
            let mut v = base.clone();
            v.segment_id = (n + 1).to_string();
            v.model_reference_sample0 = (n * 640000000).to_string();
            v.valid_until_sample0 = ((n + 1) * 640000000).to_string();
            p.segments.push(v);
        }
        p.validate().unwrap();
        let expected = hex::encode(Sha256::digest(
            serde_json::to_vec(&serde_json::to_value(&p).unwrap()).unwrap(),
        ));
        let s = State {
            contract: Some(c),
            ..Default::default()
        };
        let v = s.public();
        assert_eq!(v["contract"]["tracking_plan_segments_total"], 14432);
        assert_eq!(v["contract"]["tracking_plan_sha256"], expected);
        assert_eq!(
            v["contract"]["tracking_plan"]["segments"]
                .as_array()
                .unwrap()
                .len(),
            128
        );
        assert!(serde_json::to_vec(&v).unwrap().len() < 512 * 1024);
        assert_eq!(
            s.contract.unwrap().tracking_plan.unwrap().segments.len(),
            14432
        );
    }
    #[test]
    fn public_status_does_not_copy_completed_results_or_change_idempotency() {
        let mut s = State {
            observation_id: "o".into(),
            owner_generation: 1,
            ..Default::default()
        };
        let mut r = request();
        for n in 0..1000 {
            r.operation_id = format!("operation-{n}");
            s.begin("stop", &r, false).unwrap();
            s.complete(
                &r.operation_id,
                json!({"accepted":true,"proof":"x".repeat(4096)}),
            );
        }
        r.operation_id = "pending".into();
        s.begin("stop", &r, false).unwrap();
        let value = s.public();
        assert!(serde_json::to_vec(&value).unwrap().len() < 1024);
        assert_eq!(value["operation_count"], 1001);
        assert_eq!(value["operations"]["pending"]["state"], "pending");
        assert!(value["operations"]["operation-999"].is_null());
        r.operation_id = "operation-999".into();
        assert_eq!(
            s.begin("stop", &r, false).unwrap().unwrap()["proof"],
            "x".repeat(4096)
        );
        let restored: State = serde_json::from_slice(&serde_json::to_vec(&s).unwrap()).unwrap();
        assert_eq!(
            restored.operations["operation-999"].result["proof"],
            "x".repeat(4096)
        );
    }
    #[test]
    fn durable_result_restores_f64_bits_exactly_after_restart() {
        // Real archived values exercise the decimal parsing edge that changed
        // cached replies by one or two ULPs without float_roundtrip enabled.
        let values: [f64; 5] = [
            52.239282058776524,
            0.9999936859591615,
            0.9999932325009271,
            0.9999935513987493,
            0.9999935304559973,
        ];
        let mut state = State {
            observation_id: "o".into(),
            owner_generation: 1,
            ..Default::default()
        };
        let req = request();
        state.begin("stop", &req, false).unwrap();
        let result = json!({"accepted":true,"values":values,"sample0":"9007199254740993","sum_i64":"-9223372036854775808"});
        state.complete(&req.operation_id, result.clone());
        for _ in 0..5 {
            state = serde_json::from_slice(&serde_json::to_vec_pretty(&state).unwrap()).unwrap();
            let cached = state.begin("stop", &req, false).unwrap().unwrap();
            assert_eq!(cached, result);
            for (i, value) in values.iter().enumerate() {
                assert_eq!(
                    cached["values"][i].as_f64().unwrap().to_bits(),
                    value.to_bits()
                );
            }
        }
    }
    #[test]
    fn broadband_science_contract_is_rejected() {
        let mut v: Value =
            serde_json::from_str(include_str!("../../../docs/managed-contract.json")).unwrap();
        let c = &mut v["paths"]["POST /api/managed/prepare"]["contract"];
        c["metadata"] = json!({"science_model":{"request":{"source_kind":"common_broadband","bandwidth_hz":80000000}}});
        let contract: Contract = serde_json::from_value(c.clone()).unwrap();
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
            independent: Default::default(),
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

#[cfg(test)]
mod independent_tests {
    use super::*;
    fn plan(loopback: bool) -> TrackingPlan {
        serde_json::from_value(json!({"plan_id":"obs-a","plan_tag":"9","configuration_crc32":42,"origin_sample0":"0",
            "independent":{"receive_session_id":"20","time_mapping_id":"7","time_anchor_sample0":"0","time_anchor_tai_seconds":"0","time_anchor_tai_fraction_ns":"0","time_quality":2,
            "source":if loopback {json!({"source_epoch":"19","intervals":[{"model_id":"11","reference_sample0":"0","valid_until_sample0":"640000000"},{"model_id":"12","reference_sample0":"640000000","valid_until_sample0":"1280000000"}]})}else{Value::Null}},
            "segments":[{"segment_id":"1","revision_id":"201","model_reference_sample0":"400000000","valid_until_sample0":"1040000000","source_epoch":"0","source_model_id":"0"}]})).unwrap()
    }
    fn model() -> xengine_protocol::CorrectionIdentity {
        xengine_protocol::CorrectionIdentity {
            correction_id: 1,
            model_tag: 201,
            configuration_crc32: 42,
            effective_sample0: 400000000,
            model_reference_sample0: 400000000,
            model_valid_until_sample0: 1040000000,
            independent: xengine_protocol::IndependentIdentity {
                receive_session_id: 20,
                time_mapping_id: 7,
                independent_quality: 2 << 32,
                ..Default::default()
            },
            ..Default::default()
        }
    }
    #[test]
    fn external_models_require_no_dac_or_celestial_source_identity() {
        let p = plan(false);
        p.validate().unwrap();
        let mut m = model();
        assert!(p.accepts_samples(m, 400000000, 500000000));
        m.independent.time_mapping_id = 8;
        assert!(!p.accepts_samples(m, 400000000, 500000000));
        m.independent.time_mapping_id = 7;
        m.source_epoch = 19;
        assert!(!p.accepts_samples(m, 400000000, 500000000));
    }
    #[test]
    fn source_and_receiver_model_boundaries_need_not_coincide() {
        let p = plan(true);
        p.validate().unwrap();
        let mut m = model();
        m.source_epoch = 19;
        m.source_model_id = 11;
        m.independent.independent_quality = (0x102 << 32) | 1;
        m.independent.source_valid_until_sample0 = 640000000;
        assert!(p.accepts_samples(m, 400000000, 600000000));
        assert!(!p.accepts_samples(m, 400000000, 700000000));
        m.source_model_id = 12;
        m.independent.source_reference_sample0 = 640000000;
        m.independent.source_valid_until_sample0 = 1280000000;
        assert!(p.accepts_samples(m, 640000000, 800000000));
        m.source_model_id = 13;
        assert!(!p.accepts_samples(m, 640000000, 800000000));
    }
    #[test]
    fn absolute_plan_origin_cannot_be_rebound_on_receiver_restart() {
        let mut p = plan(false);
        p.origin_sample0 = Some("100".into());
        assert!(p.validate().is_err());
    }
}
