import test from "node:test";
import assert from "node:assert/strict";
import { Join } from "./join.mjs";
const run = {
  id: "r",
  hash: "h",
  inputs: [0, 1],
  rate: 320,
  center: 200,
  blocks: { 0: "a", 1: "b" },
  nodes: ["a", "b"],
};
const cat = (id) => ({
  node_id: id,
  observation_id: "r",
  receiver_session_id: "r",
  context_hash: "h",
  inputs: [0, 1],
  sample_rate_hz: 320,
  center_hz: 200,
});
const f = (bin, start = "9007199254740993") => ({
  start_sample0: start,
  end_sample0: String(BigInt(start) + 10n),
  bins: [bin],
  traces: [{ real: [0], imag: [1] }],
});
test("one common window with strict identity and assignment", () => {
  const frames = [],
    j = new Join(run, "science", (x) => frames.push(x));
  const a = { id: "a" },
    b = { id: "b" };
  assert(!j.add(a, cat("a"), f(256)));
  assert(!j.add(a, { ...cat("a"), context_hash: "old" }, f(0)));
  assert(j.add(a, cat("a"), f(0)));
  assert(!j.add(b, cat("b"), { ...f(256), integration_revision: "2" }));
  assert(!j.add(b, cat("b"), { ...f(256), end_sample0: "9007199254741023" }));
  assert(j.add(b, cat("b"), f(256)));
  assert.equal(frames[0].parts.length, 2);
  assert(!j.add(a, cat("a"), f(0)));
  j.close();
});
test("missing data never filled with a different integration", () => {
  const frames = [],
    j = new Join(run, "science", (x) => frames.push(x));
  j.add({ id: "a" }, cat("a"), f(0, "1"));
  j.add({ id: "b" }, cat("b"), f(256, "11"));
  j.add({ id: "a" }, cat("a"), f(0, "11"));
  assert.deepEqual(
    frames.map((f) => f.parts.length),
    [1, 2],
  );
  j.close();
});
