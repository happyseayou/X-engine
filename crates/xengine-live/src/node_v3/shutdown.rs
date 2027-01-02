//! Polled independently of the operation gate. A timeout is evidence of a
//! stalled operation, never permission to detach DMA threads or release ownership.
use super::*;
#[derive(Default)]
pub(super) struct Progress {
    operation: String,
    phase: &'static str,
    started: Option<Instant>,
    changed: Option<Instant>,
    frontier: Option<(u64, u64)>,
    drained: Option<bool>,
}
impl Progress {
    pub(super) fn begin(&mut self, operation: &str) {
        *self = Self {
            operation: operation.into(),
            started: Some(Instant::now()),
            ..Self::default()
        };
        self.phase("STOPPING_RX");
    }
    pub(super) fn phase(&mut self, phase: &'static str) {
        self.phase = phase;
        self.changed = Some(Instant::now());
    }
    pub(super) fn finish(&mut self, drained: Option<bool>) {
        self.drained = drained;
        self.phase(if drained.is_some() { "IDLE" } else { "FAULT" });
    }
    fn snapshot(&mut self, frontier: Option<(u64, u64)>) -> Value {
        let pending = self.started.is_some() && !matches!(self.phase, "IDLE" | "FAULT");
        if pending && frontier.is_some() && self.frontier != frontier {
            if self.frontier.is_some() {
                self.changed = Some(Instant::now());
            }
            self.frontier = frontier;
        }
        let stalled = pending
            && self
                .changed
                .is_some_and(|i| i.elapsed() >= Duration::from_secs(30));
        let end = if pending {
            Instant::now()
        } else {
            self.changed.unwrap_or_else(Instant::now)
        };
        json!({"operation_id":self.operation,"phase":if self.phase.is_empty(){"NONE"}else{self.phase},
            "pending":pending,"stalled":stalled,"drained":self.drained,
            "elapsed_ms":self.started.map(|t|end.saturating_duration_since(t).as_millis() as u64),
            "no_progress_ms":self.changed.map(|t|end.saturating_duration_since(t).as_millis() as u64),
            "latest_sample0":self.frontier.map(|f|f.0.to_string()),
            "processed_sample0":self.frontier.map(|f|f.1.to_string())})
    }
}
pub(super) async fn status(State(e): State<Arc<Engine>>) -> Json<Value> {
    Json(snapshot(&e))
}
pub(super) fn snapshot(e: &Engine) -> Value {
    let frontier = e.view.try_lock().map(|v| (v.latest, v.processed));
    let mut p = e.shutdown_progress.lock();
    p.snapshot(frontier)
}
#[test]
fn stalled_is_not_drained() {
    let mut p = Progress::default();
    p.begin("stop1");
    p.changed = Some(Instant::now() - Duration::from_secs(31));
    let s = p.snapshot(Some((u64::MAX, 3)));
    assert_eq!(s["stalled"], true);
    assert!(s["drained"].is_null());
    assert_eq!(s["latest_sample0"], u64::MAX.to_string());
    assert_eq!(p.snapshot(Some((u64::MAX, 4)))["stalled"], false);
    p.finish(Some(false));
    assert_eq!(p.snapshot(None)["drained"], false);
}

/// Guard only a mapped poll loop after RX has joined. Never infer a successful
/// drain from lack of progress, or detach a worker holding GPU memory.
#[derive(Default)]
pub(super) struct DrainGuard {
    last: Option<((u64, u64), Instant)>,
}
impl DrainGuard {
    pub(super) fn advancing(&mut self, latest: u64, processed: u64) -> bool {
        let point = (latest, processed);
        if let Some((previous, when)) = self.last {
            if previous == point {
                return when.elapsed() < Duration::from_secs(30);
            }
        }
        self.last = Some((point, Instant::now()));
        true
    }
}
#[test]
fn repeated_unbound_grid_times_out() {
    let mut g = DrainGuard {
        last: Some(((100, 20), Instant::now() - Duration::from_secs(31))),
    };
    assert!(!g.advancing(100, 20));
    assert!(g.advancing(100, 21));
    assert!(g.advancing(100, 21));
}
