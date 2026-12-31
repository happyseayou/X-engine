import { createServer } from "node:http";
import { readFileSync } from "node:fs";
import { isIPv4 } from "node:net";
import { Join } from "./join.mjs";
const hub = new URL(process.env.HUB_URL).origin;
const assets = new Map([
  ["/", { body: readFileSync(new URL("./index.html", import.meta.url)), type: "text/html; charset=utf-8" }],
  ["/style.css", { body: readFileSync(new URL("./style.css", import.meta.url)), type: "text/css; charset=utf-8" }],
  ["/app.js", { body: readFileSync(new URL("./app.js", import.meta.url)), type: "text/javascript; charset=utf-8" }],
  ["/plots.js", { body: readFileSync(new URL("./plots.js", import.meta.url)), type: "text/javascript; charset=utf-8" }],
  ["/model.js", { body: readFileSync(new URL("./model.js", import.meta.url)), type: "text/javascript; charset=utf-8" }],
  ["/perf.js", { body: readFileSync(new URL("./perf.js", import.meta.url)), type: "text/javascript; charset=utf-8" }],
]);
const streams = new Map(),
  runs = new Map();
const read = async (url) => {
  const res = await fetch(url, {
    signal: AbortSignal.timeout(2500),
    redirect: "error",
  });
  if (!res.ok) throw Error("HTTP " + res.status);
  return res.json();
};
let fleet = [];
let stale = true,
  lastGood = 0;
async function discover() {
  try {
    const [sessions, agents] = await Promise.all(
      ["/api/v3/workbench/runs", "/api/v1/agents"].map((p) => read(hub + p)),
    );
    fleet = agents.items.flatMap((a) => {
      const x = a.services?.find((s) => s.unit === "xengine.service");
      if (!x || a.approval_state !== "APPROVED" || !isIPv4(a.management_ip))
        return [];
      const state = !a.online
        ? "离线"
        : x.active_state !== "active"
          ? "服务未启动"
          : !x.api_ready
            ? "未就绪"
            : x.observation_active
              ? "观测中"
              : "空闲";
      return [
        { id: a.node_id, url: "http://" + a.management_ip + ":8080", state },
      ];
    });
    const active = sessions.items.filter(
      (s) =>
        s.state === "OBSERVING" &&
        s.workbench_role === "pipeline" &&
        s.execution_mode === "managed_x",
    );
    for (const id of runs.keys())
      if (!active.some((s) => s.id === id)) runs.delete(id);
    for (const s of active) {
      if (runs.has(s.id)) continue;
      const v = await read(
        hub + "/api/v3/workbench/runs/" + encodeURIComponent(s.id),
      );
      const blocks = v.configuration.topology.assignments;
      const nodes = s.nodes
        .filter((n) => Object.values(blocks).includes(n.node_id))
        .map((n) => {
          const a = agents.items.find(
            (a) =>
              a.node_id === n.agent_node_id && a.approval_state === "APPROVED",
          );
          if (!a || !isIPv4(a.management_ip))
            throw Error("missing approved monitor address");
          return {
            id: n.node_id,
            url: "http://" + a.management_ip + ":8080",
            status: null,
          };
        });
      const first = Object.values(v.runtime.nodes).find(
        (x) => x.observation_id === s.id && x.inputs?.length,
      );
      if (
        !first ||
        !v.runtime.context_hash ||
        !nodes.length ||
        Object.values(blocks).some((n) => !nodes.some((x) => x.id === n))
      )
        continue;
      runs.set(s.id, {
        id: s.id,
        blocks,
        nodes,
        inputs: first.inputs,
        hash: v.runtime.context_hash,
        center: first.center_hz,
        rate: first.sample_rate_hz,
        origin: first.data_origin ?? null,
        sky_time: first.sky_time ?? null,
        instrument: first.instrument ?? null,
      });
    }
    stale = false;
    lastGood = Date.now();
  } catch (e) {
    stale = true;
    console.error("Hub", e.message);
    if (Date.now() - lastGood > 15000) {
      runs.clear();
      fleet = [];
    }
  }
  for (const stream of streams.values())
    if (!runs.has(stream.run.id)) stream.close();
  setTimeout(discover, 3000);
}
async function health() {
  await Promise.all(
    [...runs.values()].flatMap((r) =>
      r.nodes.map(async (n) => {
        try {
          const x = await read(n.url + "/api/managed/v4/status");
          if (x.observation_id !== r.id || x.node_id !== n.id)
            throw Error("身份不符");
          const prior = n.status,
            now = Date.now();
          n.status = {
            at: now,
            state: x.state,
            valid: x.valid_data,
            coverage: x.compute?.coverage?.minimum_block_baseline_fraction,
            drops: x.receive_integrity?.user_ring_drops,
            kernel: x.receive_integrity?.kernel_drops,
            rolling_minimum: x.receive_integrity?.rolling_minimum,
            rx_backend: x.receive_integrity?.rx_backend,
            quarantined: x.quarantined_packets,
            late: x.late_packets,
            products: x.products,
            packets: x.packets,
            pps: prior?.packets
              ? ((Number(x.packets) - Number(prior.packets)) * 1000) /
                (now - prior.at)
              : null,
            gpu: x.compute?.diagnostics?.last_batch?.gpu_ms,
            queue: x.compute?.pipeline?.maximum_route_high_water,
            recording:
              x.writer_active ||
              !!x.visibility_outputs?.some((o) => o.publisher_active),
            error: x.error,
          };
        } catch (e) {
          n.status = { state: "不可用", error: e.message };
        }
      }),
    ),
  );
  setTimeout(health, 800);
}
function subscribe(key, run, mode, a, b, focus, scope) {
  const nodes = run.nodes.filter((n) => !scope || n.id === scope);
  const clients = new Set(),
    sockets = new Set(),
    errors = {};
  let closed = false;
  function publish(type, data) {
    const line = "event: " + type + "\ndata: " + JSON.stringify(data) + "\n\n";
    for (const res of clients) if (!res.writableNeedDrain) res.write(line);
  }
  let lastFastEmit = 0;
  const join = new Join({ ...run, nodes }, mode, (frame) => {
    if (mode === "fast") {
      const now = Date.now();
      if (now - lastFastEmit < 66) return;
      lastFastEmit = now;
    }
    publish("frame", frame);
  });
  function connect(n) {
    if (closed) return;
    const ws = new WebSocket(
      n.url.replace("http:", "ws:") + "/api/monitor/v1/stream",
    );
    sockets.add(ws);
    ws.binaryType = "arraybuffer";
    let last = Date.now();
    const watchdog = setInterval(() => {
      if (Date.now() - last > 8000) ws.close();
    }, 2000);
    ws.onopen = () =>
      ws.send(
        JSON.stringify({
          reference: a,
          targets: String(b),
          spectrum_target: b,
          view: mode === "fast" ? "cluster_fast" : "cluster",
          flow_control: true,
          bin:
            run.blocks[focus >> 8] === n.id
              ? focus
              : 256 *
                Number(
                  Object.keys(run.blocks).find((k) => run.blocks[k] === n.id),
                ),
          data_source: mode.startsWith("bgcal") ? mode : "raw",
        }),
      );
    ws.onmessage = ({ data }) => {
      last = Date.now();
      try {
        if (typeof data === "string") {
          const msg = JSON.parse(data);
          if (msg.type === "unavailable") errors[n.id] = msg.message;
          return;
        }
        const v = JSON.parse(Buffer.from(data).toString());
        const f = mode === "fast" ? v.fast : v.science;
        if (!f) return;
        if (
          mode.startsWith("bgcal") &&
          (!f.template_id || f.data_source !== "bgcal")
        ) {
          errors[n.id] = "背景模板不可用";
          return;
        }
        if (mode !== "fast" && String(f.start_sample0) === ws.previous) return;
        ws.previous = String(f.start_sample0);
        if (f.focus_bin !== focus) {
          delete f.matrix;
          delete f.phases;
        }
        if (join.add(n, v.catalog, f)) delete errors[n.id];
      } catch {
        errors[n.id] = "数据格式异常";
      } finally {
        if (typeof data !== "string" && ws.readyState === 1)
          ws.send('{"type":"ready"}');
      }
    };
    ws.onerror = () => {
      errors[n.id] = "连接失败或节点订阅已满";
    };
    ws.onclose = () => {
      clearInterval(watchdog);
      sockets.delete(ws);
      errors[n.id] = "节点断开，正在重连";
      if (!closed) setTimeout(() => connect(n), 2000);
    };
  }
  const tick = setInterval(
    () => publish("health", { nodes: run.nodes, errors, stale }),
    1000,
  );
  const stream = {
    clients,
    run,
    close() {
      if (closed) return;
      closed = true;
      clearInterval(tick);
      join.close();
      streams.delete(key);
      for (const ws of sockets) ws.close();
      for (const c of clients) c.end();
    },
  };
  streams.set(key, stream);
  nodes.forEach(connect);
  return stream;
}
createServer((req, res) => {
  res.setHeader("Cache-Control", "no-store");
  res.setHeader("X-Content-Type-Options", "nosniff");
  const { pathname, searchParams: q } = new URL(req.url, "http://localhost");
  if (req.method !== "GET") {
    res.writeHead(405).end();
    return;
  }
  const asset = assets.get(pathname);
  if (asset) {
    res
      .writeHead(200, { "Content-Type": asset.type })
      .end(asset.body);
    return;
  }
  if (pathname === "/runs") {
    res
      .writeHead(200, { "Content-Type": "application/json" })
      .end(JSON.stringify({ runs: [...runs.values()], fleet, stale, hub }));
    return;
  }
  if (pathname === "/perf") {
    const nodeId = q.get("node");
    if (!nodeId) {
      res.writeHead(400, { "Content-Type": "application/json" }).end('{"error":"missing node"}');
      return;
    }
    let target = null;
    for (const r of runs.values()) {
      const found = r.nodes.find((n) => n.id === nodeId);
      if (found) {
        target = found;
        break;
      }
    }
    if (!target) target = fleet.find((f) => f.id === nodeId) || null;
    if (!target) {
      res.writeHead(404, { "Content-Type": "application/json" }).end('{"error":"unknown node"}');
      return;
    }
    const seconds = Math.max(1, Math.min(900, Math.round(Number(q.get("seconds")) || 60)));
    const afterRaw = q.get("after") || "";
    const after = /^\d+$/.test(afterRaw) ? afterRaw : "0";
    read(`${target.url}/api/monitor/v1/performance?seconds=${seconds}&after=${after}`)
      .then((data) => {
        if (!res.writableEnded) {
          res.writeHead(200, { "Content-Type": "application/json" }).end(JSON.stringify(data));
        }
      })
      .catch((e) => {
        if (!res.writableEnded) {
          res.writeHead(502, { "Content-Type": "application/json" }).end(JSON.stringify({ error: e.message }));
        }
      });
    return;
  }
  const run = runs.get(q.get("run")),
    mode = q.get("mode"),
    [a, b, focus] = ["a", "b", "focus"].map((k) => Number(q.get(k)));
  if (
    pathname !== "/events" ||
    !run ||
    !["science", "fast", "bgcal", "bgcal_candidate"].includes(mode) ||
    ![a, b].every(
      (i) => Number.isInteger(i) && i >= 0 && i < run.inputs.length,
    ) ||
    !Number.isInteger(focus) ||
    focus < 0 ||
    focus > 4095
  ) {
    res.writeHead(404).end();
    return;
  }
  const scope = q.get("scope") || "";
  if (scope && !run.nodes.some((n) => n.id === scope)) {
    res.writeHead(400).end();
    return;
  }
  const key = JSON.stringify([run.id, mode, a, b, focus, scope]);
  if (
    !streams.has(key) &&
    [...streams.values()].filter((s) => s.run === run).length >= 3
  ) {
    res.writeHead(429).end();
    return;
  }
  const s = streams.get(key) ?? subscribe(key, run, mode, a, b, focus, scope);
  res.writeHead(200, {
    "Content-Type": "text/event-stream",
    "X-Accel-Buffering": "no",
  });
  res.write("retry: 2500\n\n");
  s.clients.add(res);
  res.on("close", () => {
    s.clients.delete(res);
    if (!s.clients.size) s.close();
  });
}).listen(Number(process.env.PORT || 8081));
discover();
health();
