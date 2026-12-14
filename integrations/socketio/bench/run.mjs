// Orchestrator: node bench/run.mjs --adapter beat|redis [--scale 10000] [--nodes 3]
// Spawns real broker + Socket.IO nodes + client workers, same app/load
// for both adapters. Prints JSON lines + summary; writes results/<...>.json
import { spawn, fork } from "node:child_process";
import { readFileSync, writeFileSync, mkdirSync } from "node:fs";
import net from "node:net";

const args = Object.fromEntries(process.argv.slice(2).join(" ").split("--").filter(Boolean)
  .map((s) => { const [k, v] = s.trim().split(/\s+/); return [k, v ?? true]; }));
const ADAPTER = args.adapter ?? "beat";
const SCALE = Number(args.scale ?? 0);
// CI/smoke sizing via env; defaults = original full bench.
const CLIENTS = Number(process.env.SIO_CLIENTS ?? 1000);
const WORKERS = Number(process.env.SIO_WORKERS ?? 4);
const PHASE_MS = Number(process.env.SIO_PHASE_MS ?? 5000);
const rates = (v, d) => (v === "" ? [] : (v ?? d).split(",").map(Number));
const FANOUT_RATES = rates(process.env.SIO_FANOUT_RATES, "10,25,50");
const SMALL_RATES = rates(process.env.SIO_SMALL_RATES, "500,2000,5000");
const ACK_SMALL = Number(process.env.SIO_ACK_SMALL_ROUNDS ?? 100);
const ACK_FULL = Number(process.env.SIO_ACK_FULL_ROUNDS ?? 10);
const SKIP = new Set((process.env.SIO_SKIP ?? "").split(",").filter(Boolean));
const BEAT_BIN = process.env.BEAT_BIN ??
  `${process.env.HOME}/workspace/beat-ultra-server/zig/zig-out/bin/beat-zig`;
const BEAT_PORT = 16557, REDIS_PORT = 16381;
const BUCKETS = [0, .5, 1, 2, 3, 5, 7, 10, 15, 20, 30, 50, 75, 100, 150, 200, 300, 500, 750, 1000, 2000, 5000, Infinity];
const wait = (ms) => new Promise((r) => setTimeout(r, ms));
const results = { adapter: ADAPTER, scale: SCALE || null, phases: [], startedAt: new Date().toISOString() };

function procSample(pid) {
  try {
    const stat = readFileSync(`/proc/${pid}/stat`, "utf8").split(" ");
    const ticks = Number(stat[13]) + Number(stat[14]);
    const rss = Number(readFileSync(`/proc/${pid}/status`, "utf8").match(/VmRSS:\s+(\d+)/)[1]) * 1024;
    return { ticks, rss };
  } catch { return null; }
}
function sampleAll(pids) { return Object.fromEntries(pids.map((p) => [p, procSample(p)])); }
function cpuPct(before, after, secs) {
  const out = {};
  for (const pid of Object.keys(after)) {
    if (before[pid] && after[pid]) out[pid] = +(((after[pid].ticks - before[pid].ticks) / 100) / secs * 100).toFixed(1);
  }
  return out;
}
async function waitPort(port) {
  for (let i = 0; i < 100; i++) {
    const ok = await new Promise((res) => {
      const s = net.connect(port, "127.0.0.1");
      s.once("connect", () => { s.destroy(); res(true); });
      s.once("error", () => res(false));
    });
    if (ok) return; await wait(100);
  }
  throw new Error(`port ${port} never opened`);
}
function forkWait(file, env, readyType = "ready", timeoutMs = 120000) {
  const child = fork(new URL(file, import.meta.url).pathname, [], {
    env: { ...process.env, ...env }, stdio: ["ignore", "inherit", "inherit", "ipc"],
  });
  child._waiters = [];
  child.on("message", (m) => {
    child._waiters = child._waiters.filter((w) => {
      if (w.type === m.type) { w.resolve(m); return false; } return true;
    });
  });
  child.ask = (msg, type, timeout = 60000) => new Promise((resolve, reject) => {
    const t = setTimeout(() => reject(new Error(`timeout waiting ${type} from pid ${child.pid}`)), timeout);
    child._waiters.push({ type, resolve: (m) => { clearTimeout(t); resolve(m); } });
    child.send(msg);
  });
  child.ready = child.ask({}, readyType, timeoutMs).catch((e) => { throw e; });
  // forkWait sends nothing; ready arrives on its own — ask() above sent {}
  return child;
}
function pctFromHist(hist, q) {
  const total = hist.reduce((a, b) => a + b, 0);
  if (!total) return null;
  let acc = 0;
  for (let i = 0; i < hist.length; i++) {
    acc += hist[i];
    if (acc / total >= q) return BUCKETS[i] === Infinity ? ">5000" : BUCKETS[i];
  }
  return null;
}

let broker, servers = [], workers = [];
async function startBroker() {
  if (ADAPTER === "beat") {
    broker = spawn(BEAT_BIN, ["--port", String(BEAT_PORT), "--data-dir", "/tmp/sio-bench-beat", "--no-wal"],
      { stdio: "ignore" });
    await waitPort(BEAT_PORT);
  } else {
    broker = spawn("redis-server", ["--port", String(REDIS_PORT), "--save", "", "--appendonly", "no",
      "--protected-mode", "no"], { stdio: "ignore" });
    await waitPort(REDIS_PORT);
  }
}
async function startCluster(nodes, clients, workersN, smallPerWorker = 0) {
  const key = `bench-${Date.now()}`;
  const basePort = 14100;
  servers = [];
  for (let i = 0; i < nodes; i++) {
    servers.push(forkWait("./server.mjs", {
      ADAPTER, PORT: String(basePort + i), KEY: key,
      BEAT_PORT: String(BEAT_PORT), REDIS_PORT: String(REDIS_PORT),
    }));
  }
  await Promise.all(servers.map((s) => s.ready));
  await wait(1200); // heartbeat discovery
  const ports = servers.map((_, i) => basePort + i).join(",");
  workers = [];
  const per = Math.ceil(clients / workersN);
  for (let i = 0; i < workersN; i++) {
    const n = Math.min(per, clients - i * per);
    if (n <= 0) break;
    workers.push(forkWait("./client.mjs", {
      PORTS: ports, COUNT: String(n), ROOM: "r", SMALL_COUNT: String(smallPerWorker),
    }, "ready", 180000));
  }
  const ready = await Promise.all(workers.map((w) => w.ready));
  return { connected: ready.reduce((a, r) => a + r.connected, 0),
           connectMs: Math.max(...ready.map((r) => r.ms)) };
}
async function stopCluster() {
  workers.forEach((w) => w.kill("SIGKILL"));
  servers.forEach((s) => s.kill("SIGKILL"));
  workers = []; servers = [];
  await wait(500);
}
async function reportAll() {
  const reps = await Promise.all(workers.map((w) => w.ask({ cmd: "report" }, "report")));
  const hist = new Array(BUCKETS.length).fill(0);
  reps.forEach((r) => r.hist.forEach((v, i) => hist[i] += v));
  return {
    received: reps.reduce((a, r) => a + r.received, 0),
    dups: reps.reduce((a, r) => a + r.dups, 0),
    outOfOrder: reps.reduce((a, r) => a + r.outOfOrder, 0),
    clientsConnected: reps.reduce((a, r) => a + r.clients, 0),
    minPerClient: Math.min(...reps.map((r) => r.minPerClient)),
    maxPerClient: Math.max(...reps.map((r) => r.maxPerClient)),
    disconnects: reps.reduce((a, r) => a + r.disconnects, 0),
    connectErrors: reps.reduce((a, r) => a + r.connectErrors, 0),
    clientRssMB: +(reps.reduce((a, r) => a + r.rss, 0) / 1048576).toFixed(1),
    p50: pctFromHist(hist, 0.5), p99: pctFromHist(hist, 0.99), p999: pctFromHist(hist, 0.999),
  };
}
async function drain() {
  let last = -1;
  for (let i = 0; i < 30; i++) {
    const rep = await reportAll();
    if (rep.received === last) return;
    last = rep.received;
    await wait(500);
  }
}
async function broadcastPhase(name, { room = "r", rate, durationMs = PHASE_MS, payloadBytes = 100, expectClients }) {
  await drain();
  await Promise.all(workers.map((w) => w.ask({ cmd: "reset" }, "reset-done")));
  const pids = [broker.pid, ...servers.map((s) => s.pid), ...workers.map((w) => w.pid)];
  const before = sampleAll(pids);
  const t0 = Date.now();
  const done = await servers[0].ask(
    { cmd: "broadcast", room, rate, durationMs, payloadBytes, seqStart: 0 }, "broadcast-done", durationMs + 30000);
  await drain();
  const secs = (Date.now() - t0) / 1000;
  const after = sampleAll(pids);
  const rep = await reportAll();
  const cpu = cpuPct(before, after, secs);
  const phase = {
    name, room, targetRate: rate, sentBroadcasts: done.sent,
    achievedBroadcastsPerSec: +(done.sent / (done.ms / 1000)).toFixed(1),
    expectClients, expectedDeliveries: done.sent * expectClients,
    ...rep,
    deliveryPct: +(rep.received / (done.sent * expectClients) * 100).toFixed(2),
    deliveriesPerSec: Math.round(rep.received / (done.ms / 1000)),
    brokerCpuPct: cpu[broker.pid],
    brokerRssMB: after[broker.pid] ? +(after[broker.pid].rss / 1048576).toFixed(1) : null,
    serverCpuPct: servers.map((s) => cpu[s.pid]),
    serverRssMB: servers.map((s) => after[s.pid] ? +(after[s.pid].rss / 1048576).toFixed(1) : null),
    clientCpuPctTotal: workers.reduce((a, w) => a + (cpu[w.pid] ?? 0), 0).toFixed(1),
  };
  results.phases.push(phase);
  console.log(JSON.stringify(phase));
  return phase;
}

await startBroker();
try {
  if (SCALE) {
    const workersN = Math.ceil(SCALE / 2000);
    const t0 = Date.now();
    const { connected, connectMs } = await startCluster(3, SCALE, workersN);
    const rep0 = await reportAll();
    const p = await broadcastPhase(`scale-${SCALE}`, { rate: 2, durationMs: 5000, expectClients: connected });
    results.phases.push({ name: "scale-connect", requested: SCALE, connected, connectMs,
      wallMs: Date.now() - t0, clientRssMB: rep0.clientRssMB });
    console.log(JSON.stringify(results.phases.at(-1)));
    await stopCluster();
  } else {
    // 3 nodes, CLIENTS clients, full-room fanout
    let c = await startCluster(3, CLIENTS, WORKERS, 3);
    results.phases.push({ name: `connect-3n-${CLIENTS}c`, ...c });
    console.log(JSON.stringify(results.phases.at(-1)));
    for (const rate of FANOUT_RATES)
      await broadcastPhase(`fanout-3n-${CLIENTS}c-${rate}/s`, { rate, expectClients: CLIENTS });
    // small room (WORKERS*3 clients): broker/adapter-bound broadcast rate
    for (const rate of SMALL_RATES)
      await broadcastPhase(`smallroom-${WORKERS * 3}c-${rate}/s`, { room: "small", rate, expectClients: WORKERS * 3 });
    // ack round-trip, small room then full room
    for (const [room, rounds] of [["small", ACK_SMALL], ["r", ACK_FULL]].filter(([, r]) => r > 0)) {
      const { lat } = await servers[0].ask({ cmd: "ack-bench", room, rounds }, "ack-done", 120000);
      const ms = lat.map((l) => l.ms).sort((a, b) => a - b);
      const phase = { name: `ack-${room}`, rounds, acksPerRound: lat[0]?.acks,
        p50ms: +ms[Math.floor(ms.length / 2)].toFixed(2),
        p99ms: +ms[Math.min(ms.length - 1, Math.floor(ms.length * 0.99))].toFixed(2) };
      results.phases.push(phase); console.log(JSON.stringify(phase));
    }
    // reconnect storm
    if (!SKIP.has("reconnect")) {
      const t0 = Date.now();
      const cyc = await Promise.all(workers.map((w) => w.ask({ cmd: "cycle" }, "cycle-done", 120000)));
      const phase = { name: `reconnect-${CLIENTS}`, connected: cyc.reduce((a, r) => a + r.connected, 0),
        wallMs: Date.now() - t0 };
      results.phases.push(phase); console.log(JSON.stringify(phase));
      await wait(1000);
    }
    // node kill mid-broadcast
    if (!SKIP.has("nodekill")) {
      await Promise.all(workers.map((w) => w.ask({ cmd: "reset" }, "reset-done")));
      const doneP = servers[0].ask({ cmd: "broadcast", room: "r", rate: 25, durationMs: 6000, payloadBytes: 100, seqStart: 0 },
        "broadcast-done", 30000);
      await wait(2000);
      servers[2].kill("SIGKILL");
      const done = await doneP;
      await wait(2000);
      const rep = await reportAll();
      const sc = await servers[0].ask({ cmd: "serverCount" }, "serverCount").catch(() => ({ n: null }));
      const phase = { name: "node-kill-mid-broadcast", sentBroadcasts: done.sent,
        survivorsExpectedDeliveriesApprox: Math.round(done.sent * CLIENTS * 2 / 3), ...rep, serverCountAfter: sc.n };
      results.phases.push(phase); console.log(JSON.stringify(phase));
    }
    await stopCluster();
    if (!SKIP.has("onenode")) {
      // 1 node, CLIENTS clients
      c = await startCluster(1, CLIENTS, WORKERS, 0);
      results.phases.push({ name: `connect-1n-${CLIENTS}c`, ...c });
      console.log(JSON.stringify(results.phases.at(-1)));
      await broadcastPhase(`fanout-1n-${CLIENTS}c-25/s`, { rate: 25, expectClients: CLIENTS });
      await stopCluster();
    }
  }
} finally {
  await stopCluster().catch(() => {});
  broker?.kill("SIGKILL");
  const file = process.env.SIO_OUT ??
    new URL(`../results/bench-${ADAPTER}${SCALE ? `-scale${SCALE}` : ""}-${Date.now()}.json`, import.meta.url).pathname;
  mkdirSync(new URL(".", `file://${file}`).pathname, { recursive: true });
  writeFileSync(file, JSON.stringify(results, null, 2));
  console.log("WROTE", file);
}
