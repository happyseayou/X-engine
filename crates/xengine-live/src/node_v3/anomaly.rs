//! Observation-local counters. Only rejected packets touch this lock.
use super::*;

#[derive(Default)]
struct Counts {
    total: u64,
    reasons: BTreeMap<&'static str, (u64, Instant)>,
    latest: Value,
}
#[derive(Default)]
pub(super) struct Anomalies(Mutex<Counts>);
impl Anomalies {
    #[cold]
    pub(super) fn reject(
        &self,
        obs: &str,
        kind: &'static str,
        h: Option<&Header>,
        detail: impl FnOnce() -> String,
    ) {
        let mut stats = self.0.lock();
        stats.total += 1;
        let now = Instant::now();
        let (n, at) = stats.reasons.entry(kind).or_insert((0, now));
        *n += 1;
        if *n != 1 && now.duration_since(*at) < Duration::from_secs(10) {
            return;
        }
        *at = now;
        let category_count = *n;
        let header=h.map(|h|json!({
            "board":h.board_id,"block":h.block_index,"frame":h.frame_id.to_string(),"seq":h.seq_no,
            "sample0":h.sample0.to_string(),"time_index":h.time_index,"time_count":h.time_count,
            "segment":h.correction_id.to_string(),"revision":h.model_tag.to_string(),
            "reference":h.model_reference_sample0.to_string(),"until":h.model_valid_until_sample0.to_string(),
            "effective":h.effective_sample0.to_string(),"flags":h.correction_flags
        }));
        let event = json!({"observation_id":obs,"category":kind,"total":stats.total.to_string(),
            "category_count":category_count.to_string(),"header":header,"detail":detail(),
            "unix_ms":std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap_or_default().as_millis().to_string()});
        stats.latest = event.clone();
        drop(stats);
        tracing::warn!(%event,"SPEC packet isolated");
    }
    pub(super) fn status(&self) -> Value {
        let s = self.0.lock();
        json!({"total":s.total.to_string(),"by_reason":s.reasons.iter().map(|(k,(n,_))|(*k,n.to_string())).collect::<BTreeMap<_,_>>(),"last_warning":s.latest})
    }
    pub(super) fn finish(&self) {
        let summary = self.status();
        if summary["total"] != "0" {
            tracing::warn!(%summary,"SPEC packet isolation summary");
        }
    }
}

#[test]
fn warning_throttle_does_not_throttle_counts() {
    let a = Anomalies::default();
    a.reject("obs", "wire", None, || "short".into());
    a.reject("obs", "wire", None, || panic!("rate limited"));
    a.reject("obs", "model", None, || "invalid".into());
    let v = a.status();
    assert_eq!(v["total"], "3");
    assert_eq!(v["by_reason"]["wire"], "2");
    assert_eq!(v["last_warning"]["category"], "model");
}

pub(super) fn model_detail(
    approved: &approvals::PacketApprovals,
    h: &Header,
    error: &anyhow::Error,
) -> String {
    let Some((revision, start, end)) = approved.expected_receiver(h) else {
        return format!(
            "{error:#}; segment {} absent from approvals",
            h.correction_id
        );
    };
    let field = if revision != h.model_tag {
        "model_tag"
    } else if start != h.model_reference_sample0 {
        "model_reference_sample0"
    } else if end != h.model_valid_until_sample0 {
        "model_valid_until_sample0"
    } else if !(start..end).contains(&h.sample0) {
        "sample0"
    } else if h.correction_valid() && !(start..=h.sample0).contains(&h.effective_sample0) {
        "effective_sample0"
    } else {
        "identity/source"
    };
    format!("{error:#}; field={field} expected revision={revision} reference={start} until={end} reference <= effective <= sample < until")
}

/// One observation-local warning per board, independent of rejected packets.
/// The sample identifies where we first saw the bit, not when the fault occurred.
#[derive(Default)]
pub(super) struct PfbHistory {
    pub(super) boards: BTreeMap<u16, Value>,
}

#[inline]
pub(super) fn overflow_slot(headers: &[Header]) -> Option<&Header> {
    headers.iter().find(|h| h.invalid_lanes() != 0)
}

impl PfbHistory {
    pub(super) fn observe(&mut self, obs: &str, h: &Header, source: &str) {
        self.boards.entry(h.board_id).or_insert_with(|| {
            let event = json!({
                "first_seen_sample0": h.sample0.to_string(),
                "first_seen_block": h.block_index,
                "source": source, "spec_status_flags": h.spec_status_flags,
                "fir_fft_quant_masks": h.quality_masks()
            });
            tracing::warn!(observation_id = obs, board = h.board_id, %event,
                "SPEC8 numeric saturation, excluding affected input samples");
            event
        });
    }
}

#[test]
fn numeric_overflow_is_observation_local_and_preserves_first_sighting() {
    let mut h = Header::new(1, 0, 0);
    h.version = 8;
    let mut flagged = h;
    flagged.spec_status_flags |= 1<<19;
    flagged.sample0 = 4096;
    assert!(overflow_slot(&[h]).is_none());
    let mut history = PfbHistory::default();
    history.observe("obs", overflow_slot(&[h, flagged]).unwrap(), "pps");
    flagged.sample0 += 4096;
    history.observe("obs", &flagged, "rx");
    flagged.board_id = 130;
    history.observe("obs", &flagged, "rx");
    assert_eq!(history.boards.len(), 2);
    assert_eq!(history.boards[&1]["first_seen_sample0"], "4096");
    assert_eq!(history.boards[&1]["source"], "pps");
    assert!(PfbHistory::default().boards.is_empty());
}
