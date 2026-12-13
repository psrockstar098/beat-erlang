// Connection ramp: BEAT JS SDK vs hand-written raw net sockets at
// 10k/20k/30k/50k connections, same op counts both sides.
//
//   BEAT_ADDR=127.0.0.1:5555 node bench/ramp.mjs            (real server)
//   BEAT_ADDRS=127.0.0.1:5555,127.0.0.2:5555,... node bench/ramp.mjs
//   node bench/ramp.mjs --mock                              (own mock; fd-capped)
//   BEAT_RAMP_LEVELS=100,500,1000 BEAT_RAMP_OPS=20 node bench/ramp.mjs --mock
//
// Honest-cap design: one Node process cannot hold 50k sockets under
// a typical 4096 fd limit, so connections are sharded across worker
// processes (<= BEAT_RAMP_SHARD, default 2500, per worker) and source
// addresses rotate over 127.0.0.1..8 for ephemeral-port space. The
// SERVER side needs the same headroom: a single server process with
// a 4096 fd limit caps the ramp near 4k no matter what the client
// does — run the server with a raised ulimit -n, or several server
// instances on loopback aliases and pass them via BEAT_ADDRS.
// A level counts as held only with every connection established and
// zero op errors; anything else is reported as the cap, with the
// connect/op error counts that stopped it. All levels are attempted.
import net from "node:net";
import fs from "node:fs";
import { fork } from "node:child_process";
import { fileURLToPath } from "node:url";
import { connect } from "../src/index.js";

const KEY = "ramp:key", VALUE = "value123";
const args = process.argv.slice(2);
const argVal = (name, dflt) => {
  const i = args.indexOf(name);
  return i >= 0 ? args[i + 1] : dflt;
};

// ------------------------------------------------------------- worker
if (args.includes("--worker")) {
  const side = argVal("--side", "sdk");
  const conns = Number(argVal("--conns", "0"));
  const opsPerConn = Number(argVal("--ops", "20"));
  const addrs = argVal("--addrs", "127.0.0.1:5555").split(",").map((a) => {
    const i = a.lastIndexOf(":");
    return { host: a.slice(0, i), port: Number(a.slice(i + 1)) };
  });
  const offset = Number(argVal("--offset", "0"));
  const dialWave = Number(argVal("--dial-wave", "250"));

  class Raw {
    constructor(sock) {
      this.sock = sock; this.buf = ""; this.waiters = [];
      sock.setNoDelay(true);
      sock.on("data", (d) => {
        this.buf += d.toString("latin1");
        let i;
        while ((i = this.buf.indexOf("\n")) >= 0) {
          const line = this.buf.slice(0, i);
          this.buf = this.buf.slice(i + 1);
          this.waiters.shift()?.(line);
        }
      });
      sock.on("error", (e) => { this.err = e; });
    }
    static open(host, port, localAddress) {
      return new Promise((res, rej) => {
        const s = net.connect({ host, port, localAddress });
        s.once("connect", () => res(new Raw(s)));
        s.once("error", rej);
      });
    }
    op(line) {
      return new Promise((res, rej) => {
        if (this.err) return rej(this.err);
        this.waiters.push(res);
        this.sock.write(line);
      });
    }
    close() { this.sock.destroy(); }
  }

  const clients = [];
  let connectErrors = 0, firstError = null;
  const cpu0 = process.cpuUsage();
  const tConnect = performance.now();
  for (let base = 0; base < conns; base += dialWave) {
    const wave = Math.min(dialWave, conns - base);
    const settled = await Promise.allSettled(Array.from({ length: wave }, (_, j) => {
      const idx = offset + base + j;
      const { host, port } = addrs[idx % addrs.length];
      // Source-IP spread only makes sense toward loopback targets.
      const localAddress = host.startsWith("127.") ? `127.0.0.${1 + (idx % 8)}` : undefined;
      // timeoutMs 0: raw has no per-op deadline timer, so the SDK
      // side runs without one too (parent deadline bounds the level).
      return side === "sdk"
        ? connect({ host, port, localAddress, timeoutMs: 0 })
        : Raw.open(host, port, localAddress);
    }));
    for (const r of settled) {
      if (r.status === "fulfilled") clients.push(r.value);
      else { connectErrors++; firstError ??= String(r.reason?.message ?? r.reason); }
    }
  }
  const connectMs = performance.now() - tConnect;
  const memAfterConnect = process.memoryUsage();
  process.send({ type: "ready", connected: clients.length, connectErrors, firstError,
                 connectMs: Math.round(connectMs),
                 rssMB: +(memAfterConnect.rss / 1048576).toFixed(1),
                 heapMB: +(memAfterConnect.heapUsed / 1048576).toFixed(1) });

  await new Promise((res) => process.once("message", (m) => { if (m === "go") res(); }));

  let ops = 0, errors = 0;
  const t0 = performance.now();
  await Promise.all(clients.map(async (c) => {
    for (let i = 0; i < opsPerConn; i++) {
      try {
        const v = side === "sdk" ? await c.get(KEY) : await c.op(`GET ${KEY}\n`);
        const want = side === "sdk" ? VALUE : `$${VALUE}`;
        if (v !== want) { errors++; firstError ??= `bad reply ${JSON.stringify(v)}`; }
        else ops++;
      } catch (e) {
        errors++;
        firstError ??= String(e?.message ?? e);
        break; // connection is dead; remaining ops on it would only cascade
      }
    }
  }));
  const ms = performance.now() - t0;
  const cpu = process.cpuUsage(cpu0);
  const mem = process.memoryUsage();
  process.send({ type: "done", ops, errors, firstError, ms: Math.round(ms),
                 cpuMs: Math.round((cpu.user + cpu.system) / 1000),
                 rssMB: +(Math.max(mem.rss, memAfterConnect.rss) / 1048576).toFixed(1),
                 heapMB: +(mem.heapUsed / 1048576).toFixed(1) });
  await Promise.allSettled(clients.map((c) => side === "sdk" ? c.close() : c.close()));
  process.exit(0);
}

// ------------------------------------------------------------- parent
const useMock = args.includes("--mock") || (!process.env.BEAT_ADDR && !process.env.BEAT_ADDRS);
let mock = null;
let addrs = (process.env.BEAT_ADDRS ?? process.env.BEAT_ADDR ?? "").split(",").filter(Boolean);
if (useMock) {
  const { startMock } = await import("../test/mock-server.mjs");
  mock = await startMock();
  addrs = [`127.0.0.1:${mock.port}`];
}
const levels = (process.env.BEAT_RAMP_LEVELS ?? "10000,20000,30000,50000")
  .split(",").map(Number).filter((n) => n > 0);
const opsPerConn = Number(process.env.BEAT_RAMP_OPS ?? 20);
const shard = Number(process.env.BEAT_RAMP_SHARD ?? 2500);
const timeoutMs = Number(process.env.BEAT_RAMP_TIMEOUT_MS ?? 300000);

function fdLimit() {
  try {
    const line = fs.readFileSync("/proc/self/limits", "utf8")
      .split("\n").find((l) => l.startsWith("Max open files"));
    return line ? line.trim().split(/\s+/).slice(3, 5).join("/") : "unknown";
  } catch { return "unknown"; }
}
console.log(`target: ${useMock ? "MOCK (client overhead + this process's fd cap, not a server ceiling)" : addrs.join(",")}`);
console.log(`levels=${levels.join(",")} opsPerConn=${opsPerConn} shard=${shard}/worker fdLimit(soft/hard)=${fdLimit()}`);

// Seed the key on every target so GET replies are verifiable.
for (const a of addrs) {
  const i = a.lastIndexOf(":");
  const c = await connect({ host: a.slice(0, i), port: Number(a.slice(i + 1)), timeoutMs: 10000 });
  await c.set(KEY, VALUE);
  await c.close();
}

async function runSide(side, level) {
  const shards = [];
  for (let off = 0; off < level; off += shard) shards.push({ off, n: Math.min(shard, level - off) });
  const workers = shards.map(({ off, n }) => {
    const w = fork(fileURLToPath(import.meta.url),
      ["--worker", "--side", side, "--conns", String(n), "--ops", String(opsPerConn),
       "--addrs", addrs.join(","), "--offset", String(off)],
      { silent: true });
    w.stderrTail = "";
    w.stderr.on("data", (d) => { w.stderrTail = (w.stderrTail + d).slice(-2000); });
    w.stdout.on("data", () => {});
    return w;
  });
  const deadline = new Promise((_, rej) =>
    setTimeout(() => rej(new Error(`timeout after ${timeoutMs}ms`)), timeoutMs).unref?.());
  try {
    const ready = await Promise.race([
      Promise.all(workers.map((w) => new Promise((res, rej) => {
        w.once("message", (m) => (m.type === "ready" ? res(m) : rej(new Error("bad worker message"))));
        w.once("exit", (code) => rej(new Error(`worker exited ${code}: ${w.stderrTail}`)));
      }))),
      deadline,
    ]);
    const t0 = performance.now();
    for (const w of workers) w.send("go");
    const done = await Promise.race([
      Promise.all(workers.map((w) => new Promise((res, rej) => {
        w.once("message", (m) => (m.type === "done" ? res(m) : rej(new Error("bad worker message"))));
        w.once("exit", (code) => rej(new Error(`worker exited ${code} before done: ${w.stderrTail}`)));
      }))),
      deadline,
    ]);
    const wallMs = performance.now() - t0;
    const sum = (rows, k) => rows.reduce((a, r) => a + (r[k] ?? 0), 0);
    const connected = sum(ready, "connected");
    const connectErrors = sum(ready, "connectErrors");
    const ops = sum(done, "ops"), errors = sum(done, "errors");
    return {
      side, level, workers: workers.length, connected, connectErrors,
      connectMsMax: Math.max(...ready.map((r) => r.connectMs)),
      ops, errors, wallMs: Math.round(wallMs),
      opsPerSec: Math.round(ops / (wallMs / 1000)),
      cpuMsTotal: sum(done, "cpuMs"),
      rssMBTotal: +sum(done, "rssMB").toFixed(1),
      heapMBTotal: +sum(done, "heapMB").toFixed(1),
      firstError: ready.find((r) => r.firstError)?.firstError ?? done.find((r) => r.firstError)?.firstError ?? null,
      held: connected === level && connectErrors === 0 && errors === 0,
    };
  } catch (e) {
    return { side, level, workers: workers.length, connected: 0, connectErrors: level,
             ops: 0, errors: 0, opsPerSec: 0, held: false, firstError: String(e.message ?? e) };
  } finally {
    for (const w of workers) { try { w.kill(); } catch {} }
    // Let sockets drain before the next side/level reuses the server.
    await new Promise((r) => setTimeout(r, 500));
  }
}

const results = [];
for (let li = 0; li < levels.length; li++) {
  const level = levels[li];
  // Alternate side order per level to cancel drift/contention.
  const sides = li % 2 === 0 ? ["sdk", "raw"] : ["raw", "sdk"];
  const bySide = {};
  for (const side of sides) {
    bySide[side] = await runSide(side, level);
    results.push(bySide[side]);
  }
  const s = bySide.sdk, w = bySide.raw;
  const ratio = w.opsPerSec > 0 ? (s.opsPerSec / w.opsPerSec).toFixed(2) : "n/a";
  console.log(
    `${String(level).padStart(6)} conns | SDK ${String(s.opsPerSec).padStart(8)} ops/s held=${s.held} conn=${s.connected}/${level} err=${s.errors}+${s.connectErrors}conn cpu=${s.cpuMsTotal}ms rss=${s.rssMBTotal}MB` +
    ` | raw ${String(w.opsPerSec).padStart(8)} ops/s held=${w.held} conn=${w.connected}/${level} err=${w.errors}+${w.connectErrors}conn cpu=${w.cpuMsTotal}ms rss=${w.rssMBTotal}MB` +
    ` | SDK/raw ${ratio}x`);
  for (const r of [s, w]) if (r.firstError) console.log(`  ${r.side} firstError: ${r.firstError}`);
}
for (const side of ["sdk", "raw"]) {
  const held = results.filter((r) => r.side === side && r.held).map((r) => r.level);
  console.log(`${side} cap (highest level held, 0 errors): ${held.length ? Math.max(...held) : "none of the attempted levels"}`);
}
console.log(JSON.stringify(results));
await mock?.close();
process.exit(0);
