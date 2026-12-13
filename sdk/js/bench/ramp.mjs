// Connection ramp: N simultaneous SDK clients, sharded across
// child processes so no single client process hits its fd limit,
// all held open at once (READY barrier) before ops start.
//
//   node bench/ramp.mjs --addr 127.0.0.1:18102 \
//     --levels 100,500,1000,2000,3000,5000,10000,20000,30000,50000 \
//     [--shard-size 2000] [--server-pid PID] [--out ramp.json]
//     [--connect-timeout-ms 10000] [--force-all]
//
// Each level: shards connect (waves, localAddress rotated across
// 127.0.0.1..127.0.0.8 so ephemeral ports do not cap one host at
// ~28k tuples per destination), parent samples server RSS/CPU/fds
// when --server-pid is given, then GO: every connection runs
// sequential SET/GET/INCR ops concurrently with all others.
// Reports per level: connected, ops, ops/s, p50/p99 (histogram
// bucket upper edge, labelled approx), errors, client RSS/CPU
// (sum of shards), server RSS/CPU delta/fd count.
//
// Honest caps: the server process needs RLIMIT_NOFILE > level and
// the host needs ephemeral ports + somaxconn headroom. When a
// level connects <90% of target the ramp stops (larger levels
// would only re-prove the cap) unless --force-all. The true 50k
// ladder needs raised limits: the CI step that does that (build,
// sysctls, ulimit, this script) is documented in ../README.md
// under "Performance shape" — it is not committed under
// .github/workflows/ because the pushing token lacks the
// `workflow` scope.
import { spawn } from "node:child_process";
import { readFileSync, writeFileSync } from "node:fs";
import { connect } from "../src/index.js";

const args = process.argv.slice(2);
const opt = (name, dflt) => {
  const i = args.indexOf(`--${name}`);
  return i >= 0 ? args[i + 1] : dflt;
};
const has = (name) => args.includes(`--${name}`);

// Latency histogram edges (ms); percentile = upper edge of the
// bucket containing it, so p50/p99 are upper bounds, not exact.
const EDGES = [0.05, 0.1, 0.2, 0.5, 1, 2, 5, 10, 20, 50, 100, 200, 500, 1000, 2000, 5000, Infinity];
function bucketOf(ms) {
  for (let i = 0; i < EDGES.length; i++) if (ms <= EDGES[i]) return i;
  return EDGES.length - 1;
}
function percentile(hist, total, q) {
  if (!total) return null;
  let need = Math.ceil(q * total), seen = 0;
  for (let i = 0; i < hist.length; i++) {
    seen += hist[i];
    if (seen >= need) return EDGES[i] === Infinity ? ">5000" : EDGES[i];
  }
  return null;
}

// ------------------------------------------------------------ shard
if (has("shard")) {
  const [host, portS] = opt("addr", "127.0.0.1:5555").split(":");
  const port = Number(portS);
  const conns = Number(opt("conns", "100"));
  const opsPerConn = Number(opt("ops-per-conn", "10"));
  const shardId = Number(opt("shard-id", "0"));
  const localAddress = opt("local-addr", undefined);
  const timeoutMs = Number(opt("connect-timeout-ms", "10000"));
  const clients = [];
  let connectErrors = 0;
  const errSamples = [];
  const noteErr = (e) => {
    const m = `${e.kind ?? e.code ?? "error"}: ${e.message}`;
    if (errSamples.length < 3 && !errSamples.includes(m)) errSamples.push(m);
  };
  // Connect in waves so the listen backlog is not burst-overflowed;
  // every socket stays open until the level ends.
  const WAVE = 250;
  for (let base = 0; base < conns; base += WAVE) {
    const n = Math.min(WAVE, conns - base);
    const settled = await Promise.allSettled(Array.from({ length: n }, () =>
      connect({ host, port, timeoutMs, localAddress })));
    for (const s of settled) {
      if (s.status === "fulfilled") clients.push(s.value);
      else { connectErrors++; noteErr(s.reason); }
    }
  }
  const cpu0 = process.cpuUsage();
  console.log(JSON.stringify({
    type: "ready", shardId, connected: clients.length, connectErrors,
    errSamples, rssMB: +(process.memoryUsage().rss / 1048576).toFixed(1),
  }));
  // Barrier: parent sends GO once every shard holds its sockets.
  await new Promise((resolve) => {
    let buf = "";
    process.stdin.on("data", (d) => { buf += d; if (buf.includes("GO")) resolve(); });
    process.stdin.on("end", resolve);
  });
  const hist = new Array(EDGES.length).fill(0);
  let ops = 0, errors = 0, latSum = 0, latMax = 0;
  const t0 = performance.now();
  await Promise.all(clients.map(async (c, ci) => {
    const k = `ramp:${shardId}:${ci}`, n = `rampn:${shardId}:${ci}`;
    for (let i = 0; i < opsPerConn; i++) {
      const s = performance.now();
      try {
        if (i % 3 === 0) await c.set(k, "value123");
        else if (i % 3 === 1) {
          const v = await c.get(k);
          if (v !== "value123") throw new Error(`GET mismatch: ${JSON.stringify(v)}`);
        } else await c.incr(n);
        const ms = performance.now() - s;
        hist[bucketOf(ms)]++; latSum += ms; if (ms > latMax) latMax = ms; ops++;
      } catch (e) {
        errors++; noteErr(e);
        if (c.closed) break; // timeout/io kills the connection
      }
    }
  }));
  const wallMs = performance.now() - t0;
  const cpu = process.cpuUsage(cpu0);
  console.log(JSON.stringify({
    type: "result", shardId, connected: clients.length, connectErrors,
    ops, errors, errSamples, hist, wallMs: Math.round(wallMs),
    meanMs: ops ? +(latSum / ops).toFixed(3) : null,
    maxMs: +latMax.toFixed(1),
    rssMB: +(process.memoryUsage().rss / 1048576).toFixed(1),
    cpuMs: Math.round((cpu.user + cpu.system) / 1000),
  }));
  // QUIT so the server closes first (TIME_WAIT lands server-side,
  // client ephemeral ports stay reusable for the next level).
  await Promise.all(clients.map((c) => c.close().catch(() => {})));
  process.exit(0);
}

// ------------------------------------------------------------ parent
const addr = opt("addr", process.env.BEAT_ADDR ?? "127.0.0.1:5555");
const levels = opt("levels", "100,500,1000,2000,3000,5000,10000,20000,30000,50000")
  .split(",").map(Number);
const shardSize = Number(opt("shard-size", "2000"));
const serverPid = opt("server-pid", null) ? Number(opt("server-pid")) : null;
const connectTimeoutMs = opt("connect-timeout-ms", "10000");
const outPath = opt("out", null);

function serverSample() {
  if (!serverPid) return null;
  try {
    const status = readFileSync(`/proc/${serverPid}/status`, "utf8");
    const rssKB = Number(status.match(/VmRSS:\s+(\d+)/)?.[1] ?? 0);
    const stat = readFileSync(`/proc/${serverPid}/stat`, "utf8").split(" ");
    // utime+stime in clock ticks (100/s on Linux x86_64/arm64 CI+VM)
    const cpuMs = (Number(stat[13]) + Number(stat[14])) * 10;
    return { rssMB: +(rssKB / 1024).toFixed(1), cpuMs };
  } catch { return null; }
}
async function serverFdCount() {
  if (!serverPid) return null;
  const { readdirSync } = await import("node:fs");
  try { return readdirSync(`/proc/${serverPid}/fd`).length; } catch { return null; }
}

function runShard(shardId, conns, opsPerConn, localAddr) {
  const child = spawn(process.execPath, [
    new URL(import.meta.url).pathname, "--shard",
    "--addr", addr, "--conns", String(conns),
    "--ops-per-conn", String(opsPerConn),
    "--shard-id", String(shardId),
    "--connect-timeout-ms", connectTimeoutMs,
    ...(localAddr ? ["--local-addr", localAddr] : []),
  ], { stdio: ["pipe", "pipe", "inherit"] });
  const state = { child, ready: null, result: null, buf: "" };
  state.readyP = new Promise((resolve) => { state._ready = resolve; });
  state.doneP = new Promise((resolve) => { state._done = resolve; });
  child.stdout.on("data", (d) => {
    state.buf += d;
    let i;
    while ((i = state.buf.indexOf("\n")) >= 0) {
      const line = state.buf.slice(0, i); state.buf = state.buf.slice(i + 1);
      if (!line.trim()) continue;
      try {
        const msg = JSON.parse(line);
        if (msg.type === "ready") { state.ready = msg; state._ready(msg); }
        if (msg.type === "result") state.result = msg;
      } catch { console.error(`shard ${shardId}: ${line}`); }
    }
  });
  child.on("exit", (code) => {
    if (!state.ready) state._ready(null);
    state._done({ ...state, exitCode: code });
  });
  return state;
}

const results = [];
console.log(`ramp target ${addr} levels=${levels.join(",")} shardSize=${shardSize}` +
  (serverPid ? ` serverPid=${serverPid}` : ""));
for (const level of levels) {
  const opsPerConn = Math.min(200, Math.max(5, Math.ceil(50000 / level)));
  const nShards = Math.ceil(level / shardSize);
  const shards = [];
  for (let s = 0; s < nShards; s++) {
    const conns = Math.min(shardSize, level - s * shardSize);
    // Rotate source IP every ~20k connections (ephemeral pool).
    const localAddr = `127.0.0.${1 + (Math.floor((s * shardSize) / 20000) % 8)}`;
    shards.push(runShard(s, conns, opsPerConn, localAddr));
  }
  const levelT0 = performance.now();
  const readyTimeout = new Promise((r) => setTimeout(() => r("timeout"), 300000).unref());
  await Promise.race([Promise.all(shards.map((s) => s.readyP)), readyTimeout]);
  const connected = shards.reduce((a, s) => a + (s.ready?.connected ?? 0), 0);
  const connectErrors = shards.reduce((a, s) => a + (s.ready?.connectErrors ?? 0), 0);
  const srvBefore = serverSample();
  const srvFds = await serverFdCount();
  const goT0 = performance.now();
  for (const s of shards) { try { s.child.stdin.write("GO\n"); } catch {} }
  const doneTimeout = new Promise((r) => setTimeout(() => {
    for (const s of shards) s.child.kill("SIGKILL");
    r("timeout");
  }, 300000).unref());
  await Promise.race([Promise.all(shards.map((s) => s.doneP)), doneTimeout]);
  const wallMs = performance.now() - goT0;
  const srvAfter = serverSample();
  const hist = new Array(EDGES.length).fill(0);
  let ops = 0, errors = 0, clientRss = 0, clientCpu = 0, latWeighted = 0;
  const errSamples = [];
  for (const s of shards) {
    const r = s.result;
    if (!r) { errors++; continue; }
    ops += r.ops; errors += r.errors;
    clientRss += r.rssMB; clientCpu += r.cpuMs;
    if (r.meanMs) latWeighted += r.meanMs * r.ops;
    r.hist.forEach((c, i) => { hist[i] += c; });
    for (const e of r.errSamples) if (!errSamples.includes(e)) errSamples.push(e);
    for (const e of s.ready?.errSamples ?? []) if (!errSamples.includes(e)) errSamples.push(e);
  }
  const row = {
    level, shards: nShards, opsPerConn, connected, connectErrors,
    ops, errors, wallMs: Math.round(wallMs),
    opsPerSec: wallMs > 0 ? Math.round(ops / (wallMs / 1000)) : 0,
    p50MsApprox: percentile(hist, ops, 0.5),
    p99MsApprox: percentile(hist, ops, 0.99),
    meanMs: ops ? +(latWeighted / ops).toFixed(3) : null,
    clientRssMB: +clientRss.toFixed(1), clientCpuMs: clientCpu,
    serverRssMB: srvAfter?.rssMB ?? null,
    serverCpuMsDelta: srvBefore && srvAfter ? srvAfter.cpuMs - srvBefore.cpuMs : null,
    serverFdsAtReady: srvFds,
    errSamples: errSamples.slice(0, 3),
    connectWallMs: Math.round(goT0 - levelT0),
  };
  results.push(row);
  console.log(
    `level ${String(level).padStart(6)} conn ${connected}/${level}` +
    ` ops ${ops} (${row.opsPerSec}/s) p50<=${row.p50MsApprox}ms p99<=${row.p99MsApprox}ms` +
    ` mean ${row.meanMs}ms errors ${errors} connectErrors ${connectErrors}` +
    ` clientRSS ${row.clientRssMB}MB clientCPU ${clientCpu}ms` +
    (serverPid ? ` serverRSS ${row.serverRssMB}MB serverCPUΔ ${row.serverCpuMsDelta}ms serverFDs ${srvFds}` : ""));
  if (row.errSamples.length) console.log(`  err samples: ${row.errSamples.join(" | ")}`);
  if (connected < level * 0.9 && !has("force-all")) {
    console.log(`  CAP: connected ${connected}/${level} (<90%) — stopping ladder; ` +
      `larger levels need higher RLIMIT_NOFILE/ephemeral headroom (see CI harness).`);
    break;
  }
  // Let server-side TIME_WAIT / fd teardown settle between levels.
  await new Promise((r) => setTimeout(r, 500));
}
if (outPath) writeFileSync(outPath, JSON.stringify(results, null, 2));
console.log(JSON.stringify(results));
