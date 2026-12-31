// Windows are identified by sample coordinates, never by arrival order or wall time.
export class Join {
  constructor(run, mode, emit) {
    this.run = run;
    this.mode = mode;
    this.emit = emit;
    this.windows = new Map();
    this.last = -1n;
  }
  close() {
    for (const w of this.windows.values()) clearTimeout(w.timer);
    this.windows.clear();
  }
  flush(start) {
    const w = this.windows.get(start);
    if (!w) return;
    this.windows.delete(start);
    clearTimeout(w.timer);
    if (start <= this.last) return;
    this.last = start;
    this.emit({ start: String(start), end: w.end, parts: w.parts });
  }
  add(node, c, f) {
    const r = this.run;
    if (
      !f ||
      c.observation_id !== r.id ||
      c.receiver_session_id !== r.id ||
      c.context_hash !== r.hash ||
      c.node_id !== node.id ||
      JSON.stringify(c.inputs) !== JSON.stringify(r.inputs) ||
      c.sample_rate_hz !== r.rate ||
      c.center_hz !== r.center
    )
      return false;
    if (!/^\d+$/.test(f.start_sample0) || !/^\d+$/.test(f.end_sample0))
      return false;
    const start = BigInt(f.start_sample0);
    if (start <= this.last || BigInt(f.end_sample0) <= start) return false;
    if (
      !Array.isArray(f.bins) ||
      !f.bins.length ||
      new Set(f.bins).size !== f.bins.length ||
      f.bins.some(
        (b) =>
          !Number.isInteger(b) ||
          r.blocks[b >> 8] !== node.id ||
          b < 0 ||
          b >= 4096,
      )
    )
      return false;
    const fast = this.mode === "fast",
      t = fast ? f.power?.[0] : f.traces?.[0];
    if (
      !t ||
      (fast
        ? t.db?.length !== f.bins.length
        : t.real?.length !== f.bins.length || t.imag?.length !== f.bins.length)
    )
      return false;
    const identity = JSON.stringify([
      f.end_sample0,
      f.integration_revision,
      f.integration_spectra,
      c.source_session_id,
      c.sky_time?.mapping_id,
    ]);
    let w = this.windows.get(start);
    if (!w) {
      if (this.windows.size >= 12) this.flush(this.windows.keys().next().value);
      w = {
        identity,
        end: f.end_sample0,
        parts: [],
        timer: setTimeout(() => this.flush(start), fast ? 75 : 220),
      };
      this.windows.set(start, w);
    }
    if (w.identity !== identity || w.parts.some((p) => p.id === node.id))
      return false;
    w.parts.push({
      id: node.id,
      bins: f.bins,
      trace: t,
      template: f.template_id,
      quality: f.calibration_state,
      preview: f.calibration_preview,
      data_source: f.data_source,
      revision: f.integration_revision,
      spectra: f.integration_spectra,
      expected: f.expected_spectra ?? f.window_spectra,
      duration_ms: f.duration_ms,
      decimation: f.frequency_decimation,
      focus: f.focus_bin,
      matrix: f.matrix,
      phases: f.phases,
    });
    if (w.parts.length === r.nodes.length) {
      for (const k of [...this.windows.keys()]
        .filter((k) => k <= start)
        .sort((a, b) => (a < b ? -1 : 1)))
        this.flush(k);
    }
    return true;
  }
}
