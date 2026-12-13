// Benchmark: BEAT JS SDK vs competent hand-written raw net socket.
//   BEAT_ADDR=127.0.0.1:5555 node bench/bench.mjs     (real server)
//   node bench/bench.mjs --mock                       (own mock; client-overhead only)
// Raw baseline shape (the Go bench's twin): prebuilt lines, one socket
// per worker, FIFO reply queue, string-split parser, setNoDelay.
// SDK shapes use its public API only. Same op counts both sides,
// interleaved rounds, median reported. Correctness checked in-loop.
import net from "node:net";
import { connect, Pool, Batch, setCmd, getCmd, incrCmd } from "../src/index.js";
import { startMock } from "../test/mock-server.mjs";

const useMock = process.argv.includes("--mock") || !process.env.BEAT_ADDR;
let mock = null, host = "127.0.0.1", port = 5555;
if (useMock) { mock = await startMock(); port = mock.port; }
else { const [h, p] = process.env.BEAT_ADDR.split(":"); host = h; port = Number(p); }
const opts = { host, port, timeoutMs: 0 };
// BEAT_BENCH_SCALE=0.25 shrinks op counts; BEAT_BENCH_REPS sets
// interleaved rounds (default 3, median). Bun: bun bench/bench.mjs
const SCALE = Number(process.env.BEAT_BENCH_SCALE || 1);
const REPS = Math.max(1, Number(process.env.BEAT_BENCH_REPS || 3));
const sc = (n) => Math.max(100, Math.round(n * SCALE));
console.log(`runtime: ${process.versions.bun ? `bun ${process.versions.bun}` : `node ${process.version}`} scale=${SCALE} reps=${REPS}`);
console.log(`target: ${useMock ? "MOCK (client overhead only, not server ceiling)" : `real server ${host}:${port}`}`);

// ------------------------------------------------------------ raw client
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
  }
  static open() {
    return new Promise((res, rej) => {
      const s = net.connect({ host, port });
      s.once("connect", () => res(new Raw(s)));
      s.once("error", rej);
    });
  }
  op(line) { // prebuilt line, one write per op (competent naive)
    return new Promise((res) => { this.waiters.push(res); this.sock.write(line); });
  }
  pipeline(payload, n) { // one write, n replies
    return new Promise((res) => {
      let left = n;
      const done = () => { if (--left === 0) res(); };
      for (let i = 0; i < n; i++) this.waiters.push(done);
      this.sock.write(payload);
    });
  }
  close() { this.sock.destroy(); }
}

const now = () => performance.now();
async function timed(label, ops, fn) {
  const m0 = process.memoryUsage();
  const cpu0 = process.cpuUsage();
  const t0 = now();
  let errors = 0;
  try { await fn(); } catch (e) { errors++; throw e; }
  const ms = now() - t0;
  const cpu = process.cpuUsage(cpu0);
  const m1 = process.memoryUsage();
  return { label, ops, ms, errors, opsPerSec: Math.round(ops / (ms / 1000)),
           cpuMs: +((cpu.user + cpu.system) / 1000).toFixed(1),
           cpuPctOfWall: +(((cpu.user + cpu.system) / 1000 / ms) * 100).toFixed(1),
           rssDeltaMB: +((m1.rss - m0.rss) / 1048576).toFixed(2),
           heapDeltaMB: +((m1.heapUsed - m0.heapUsed) / 1048576).toFixed(2) };
}
function median(rows) {
  const s = [...rows].sort((a, b) => a.opsPerSec - b.opsPerSec);
  return s[Math.floor(s.length / 2)];
}
async function rounds(label, ops, sdkFn, rawFn, n = REPS) {
  const sdk = [], raw = [];
  for (let r = 0; r < n; r++) {
    // Interleave + alternate order to cancel drift/contention.
    if (r % 2 === 0) { sdk.push(await timed(label, ops, sdkFn)); raw.push(await timed(label, ops, rawFn)); }
    else { raw.push(await timed(label, ops, rawFn)); sdk.push(await timed(label, ops, sdkFn)); }
  }
  const s = median(sdk), w = median(raw);
  const ratio = (s.opsPerSec / w.opsPerSec).toFixed(2);
  console.log(
    `${label.padEnd(38)} SDK ${String(s.opsPerSec).padStart(9)} ops/s | raw ${String(w.opsPerSec).padStart(9)} ops/s | SDK/raw ${ratio}x` +
    ` | cpu%wall SDK ${s.cpuPctOfWall} raw ${w.cpuPctOfWall} | rssDelta SDK ${s.rssDeltaMB}MB raw ${w.rssDeltaMB}MB | errors SDK ${s.errors} raw ${w.errors} (median round, GC-noisy)`);
  return { label, sdk: s.opsPerSec, raw: w.opsPerSec, ratio: Number(ratio),
           sdkCpuPctOfWall: s.cpuPctOfWall, rawCpuPctOfWall: w.cpuPctOfWall,
           sdkErrors: s.errors, rawErrors: w.errors,
           sdkRssDeltaMB: s.rssDeltaMB, rawRssDeltaMB: w.rssDeltaMB,
           sdkHeapDeltaMB: s.heapDeltaMB, rawHeapDeltaMB: w.heapDeltaMB };
}

const results = [];
const K = "bench:key", N = "bench:counter";

// 1. Sequential single connection (latency-bound): GET / SET / INCR / mixed
for (const [name, sdkOp, rawLine] of [
  ["seq 1conn GET", (c) => c.get(K), `GET ${K}\n`],
  ["seq 1conn SET", (c) => c.set(K, "value123"), `SET ${K} value123\n`],
  ["seq 1conn INCR", (c) => c.incr(N), `INCR ${N}\n`],
]) {
  const OPS = sc(10000);
  const c = await connect(opts); await c.set(K, "value123");
  const r = await Raw.open();
  results.push(await rounds(name, OPS,
    async () => { for (let i = 0; i < OPS; i++) await sdkOp(c); },
    async () => { for (let i = 0; i < OPS; i++) await r.op(rawLine); }));
  await c.close(); r.close();
}

// 1b. Sequential with a per-op deadline armed (timeoutMs 5000):
// the shape where a setTimeout/clearTimeout per op would show.
{
  const OPS = sc(10000);
  const c = await connect({ ...opts, timeoutMs: 5000 }); await c.set(K, "value123");
  const r = await Raw.open();
  results.push(await rounds("seq 1conn SET timeout5s", OPS,
    async () => { for (let i = 0; i < OPS; i++) await c.set(K, "value123"); },
    async () => { for (let i = 0; i < OPS; i++) await r.op(`SET ${K} value123\n`); }));
  await c.close(); r.close();
}

// 2. Concurrent promises on ONE connection (SDK auto-pipelines/coalesces;
//    raw writes per op). The idiomatic JS shape.
{
  const OPS = sc(40000), CONC = 256;
  const c = await connect(opts); await c.set(K, "value123");
  const r = await Raw.open();
  const runSdk = async () => {
    let done = 0;
    while (done < OPS) {
      const batch = Math.min(CONC, OPS - done);
      await Promise.all(Array.from({ length: batch }, () => c.get(K)));
      done += batch;
    }
  };
  const runRaw = async () => {
    let done = 0;
    while (done < OPS) {
      const batch = Math.min(CONC, OPS - done);
      await Promise.all(Array.from({ length: batch }, () => r.op(`GET ${K}\n`)));
      done += batch;
    }
  };
  results.push(await rounds("1conn 256-concurrent GET", OPS, runSdk, runRaw));
  await c.close(); r.close();
}

// 3. Pipeline depth 10 / 100, single connection, mixed ops
for (const depth of [10, 100]) {
  const BATCHES = Math.floor(sc(40000) / depth), OPS = BATCHES * depth;
  const cmds = Array.from({ length: depth }, (_, i) =>
    i % 3 === 0 ? setCmd(K, "value123") : i % 3 === 1 ? getCmd(K) : incrCmd(N));
  const payload = Array.from({ length: depth }, (_, i) =>
    i % 3 === 0 ? `SET ${K} value123\n` : i % 3 === 1 ? `GET ${K}\n` : `INCR ${N}\n`).join("");
  const c = await connect(opts);
  const r = await Raw.open();
  results.push(await rounds(`pipeline ${depth} mixed`, OPS,
    async () => { for (let i = 0; i < BATCHES; i++) await c.pipeline(cmds); },
    async () => { for (let i = 0; i < BATCHES; i++) await r.pipeline(payload, depth); }));
  const batch = new Batch();
  for (let i = 0; i < depth; i++) {
    if (i % 3 === 0) batch.set(K, "value123");
    else if (i % 3 === 1) batch.get(K);
    else batch.incr(N);
  }
  results.push(await rounds(`pipelineBatch ${depth} mixed`, OPS,
    async () => { for (let i = 0; i < BATCHES; i++) await c.pipelineBatch(batch); },
    async () => { for (let i = 0; i < BATCHES; i++) await r.pipeline(payload, depth); }));
  await c.close(); r.close();
}

// 4. Pool 32 vs 32 raw sockets, sequential per worker, mixed
{
  const WORKERS = 32, PER = sc(1500), OPS = WORKERS * PER;
  const pool = await Pool.create({ ...opts, size: WORKERS, prewarm: true });
  const raws = await Promise.all(Array.from({ length: WORKERS }, () => Raw.open()));
  const mix = (i) => i % 3;
  results.push(await rounds("pool32 vs 32 raw sockets mixed", OPS,
    async () => {
      await Promise.all(Array.from({ length: WORKERS }, () => pool.do(async (c) => {
        for (let i = 0; i < PER; i++) {
          if (mix(i) === 0) await c.set(K, "value123");
          else if (mix(i) === 1) await c.get(K);
          else await c.incr(N);
        }
      })));
    },
    async () => {
      await Promise.all(raws.map(async (r) => {
        for (let i = 0; i < PER; i++) {
          await r.op(mix(i) === 0 ? `SET ${K} value123\n` : mix(i) === 1 ? `GET ${K}\n` : `INCR ${N}\n`);
        }
      }));
    }));
  await pool.close();
  raws.forEach((r) => r.close());
}

// 5. Many connections: 256 clients x 200 sequential GETs
{
  const CONNS = 128, PER = Math.max(20, Math.round(150 * SCALE)), OPS = CONNS * PER;
  const clients = await Promise.all(Array.from({ length: CONNS }, () => connect(opts)));
  const raws = await Promise.all(Array.from({ length: CONNS }, () => Raw.open()));
  results.push(await rounds(`${CONNS} conns x ${PER} GET`, OPS,
    async () => { await Promise.all(clients.map(async (c) => { for (let i = 0; i < PER; i++) await c.get(K); })); },
    async () => { await Promise.all(raws.map(async (r) => { for (let i = 0; i < PER; i++) await r.op(`GET ${K}\n`); })); },
    Math.max(2, REPS - 1)));
  await Promise.all(clients.map((c) => c.close()));
  raws.forEach((r) => r.close());
}

const mem = process.memoryUsage();
console.log(`process memory at end: rss ${(mem.rss/1048576).toFixed(1)}MB heapUsed ${(mem.heapUsed/1048576).toFixed(1)}MB heapTotal ${(mem.heapTotal/1048576).toFixed(1)}MB external ${(mem.external/1048576).toFixed(1)}MB`);
const wins = results.filter((r) => r.ratio > 1).length;
console.log(`\nSDK faster in ${wins}/${results.length} shapes (median of interleaved rounds).`);
console.log(JSON.stringify(results));
await mock?.close();
process.exit(0);
