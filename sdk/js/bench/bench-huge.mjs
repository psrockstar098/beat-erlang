// BEAT v2 JS bench vs BOTH raw baselines.
//   naive     = per-op writes, per-op Promise, plain parser
//               (readUInt32LE, concat leftover, BigInt ints): the
//               multiplier from changing wire work.
//   competent = same shape, optimally batched by hand: prebuilt
//               payloads/envelopes, microtask collect + BATCH
//               envelope for concurrent shapes, fast parser, bare
//               values (less work than SDK {ok,value} results):
//               the SDK-overhead check. Parity here is the bar.
// Sides interleave in small chunks inside each repetition (order
// rotates) so scheduler drift cancels; median of >=5 reps.
//   node bench/bench-huge.mjs            (mock server, node-spawned)
//   BEAT_ADDR=127.0.0.1:5555 bun bench/bench-huge.mjs
// Mock numbers measure client overhead + mock ceiling, NOT the real
// server. Sequential rows are RTT-bound: ratio ~1.00x is physics.
// BEAT_BENCH_SCALE shrinks chunks; BEAT_BENCH_REPS sets reps (>=5
// for publishable numbers).
import net from "node:net";
import { spawn } from "node:child_process";
import { ClientV2, PoolV2, BatchV2, encodeFrame, encodeHelloRequest, OP } from "../src/v2.js";

const SCALE = Number(process.env.BEAT_BENCH_SCALE || 1);
const REPS = Math.max(1, Number(process.env.BEAT_BENCH_REPS || 5));
const IS_BUN = !!process.versions?.bun;
const readU32 = IS_BUN
  ? (b, o) => b.readUInt32LE(o)
  : (b, o) => (b[o] | b[o + 1] << 8 | b[o + 2] << 16 | b[o + 3] << 24) >>> 0;

async function spawnMock() {
  // Always node for the mock so the server side is identical when
  // the client runtime under test is Bun.
  const child = spawn("node", ["test/mock-v2-server.mjs", "--mode", "v2"],
    { cwd: new URL("..", import.meta.url).pathname, stdio: ["ignore", "pipe", "inherit"] });
  const port = await new Promise((res, rej) => {
    let s = "";
    child.stdout.on("data", (d) => { s += d; const m = s.match(/PORT (\d+)/); if (m) res(Number(m[1])); });
    child.once("exit", () => rej(new Error("mock exited")));
  });
  return { child, port };
}
const real = process.env.BEAT_ADDR;
let mock = null, host = "127.0.0.1", port = 5555;
if (real) { const i = real.lastIndexOf(":"); host = real.slice(0, i); port = Number(real.slice(i + 1)); }
else { mock = await spawnMock(); port = mock.port; }
console.log(`runtime: ${IS_BUN ? `bun ${process.versions.bun}` : `node ${process.version}`}`);
console.log(`target: ${real ? `real server ${host}:${port}` : "MOCK v2 (client overhead + mock ceiling, not server ceiling)"} scale=${SCALE} reps=${REPS}`);

// ------------------------------------------------------------- raw clients
// One socket, two personalities. naive: op() writes immediately,
// plain parser. competent: collect() microtask-batches into a BATCH
// envelope; pipeline()/batch() write one prebuilt payload; fast
// parser. Both resolve bare values.
class Raw {
  constructor(sock, fast) {
    this.sock = sock; this.fast = fast; this.buf = null;
    this.waiters = []; this.head = 0; this.onPush = null;
    this.queue = []; this.queued = false;
    sock.setNoDelay(true);
    sock.on("data", (d) => this.#data(d));
  }
  static async open(fast) {
    const sock = net.connect({ host, port });
    await new Promise((res, rej) => { sock.once("connect", res); sock.once("error", rej); });
    const hello = new Promise((res) => sock.once("data", res));
    sock.write(encodeHelloRequest({}));
    await hello;
    return new Raw(sock, fast);
  }
  #data(d) {
    let buf = this.buf ? Buffer.concat([this.buf, d]) : d;
    let off = 0;
    while (buf.length - off >= 8) {
      const bodyLen = this.fast ? readU32(buf, off + 4) : buf.readUInt32LE(off + 4);
      const total = 8 + ((buf[off + 1] & 2) ? 4 : 0) + bodyLen;
      if (buf.length - off < total) break;
      const type = buf[off];
      if (type === 8) { // PUSH
        let p = off + 8;
        const clen = buf[p] | buf[p + 1] << 8; p += 2 + clen;
        const plen = buf[p] | buf[p + 1] << 8; p += 2 + plen + 16;
        const message = buf.toString("utf8", p, off + total);
        off += total;
        this.onPush?.(message);
        continue;
      }
      if (type === 9) { // BATCH_REPLY: settle sub-frames bare
        let p = off + 8;
        const end = off + total;
        while (p < end) {
          const st = buf[p], sl = readU32(buf, p + 4);
          let v = null;
          if (st === 1) v = buf.toString("utf8", p + 8, p + 8 + sl);
          else if (st === 2) v = this.#int(buf, p + 8);
          p += 8 + sl;
          this.waiters[this.head++]?.(v);
        }
        off = end;
        continue;
      }
      let v = null;
      if (type === 1) v = buf.toString("utf8", off + 8, off + total);
      else if (type === 2) v = this.#int(buf, off + 8);
      off += total;
      this.waiters[this.head++]?.(v);
    }
    this.buf = off < buf.length ? Buffer.from(buf.subarray(off)) : null;
    if (this.head > 4096) { this.waiters = this.waiters.slice(this.head); this.head = 0; }
  }
  #int(buf, off) {
    if (!this.fast) return Number(buf.readBigInt64LE(off));
    const lo = readU32(buf, off);
    const hi = IS_BUN ? buf.readInt32LE(off + 4)
      : buf[off + 4] | buf[off + 5] << 8 | buf[off + 6] << 16 | buf[off + 7] << 24;
    return hi * 4294967296 + lo;
  }
  op(frame) { // naive + competent sequential: one write, one waiter
    return new Promise((res) => { this.waiters.push(res); this.sock.write(frame); });
  }
  collect(frame) { // competent concurrent: microtask -> BATCH envelope
    return new Promise((res) => {
      this.queue.push(frame, res);
      if (!this.queued) {
        this.queued = true;
        queueMicrotask(() => {
          this.queued = false;
          const q = this.queue; this.queue = [];
          const n = q.length / 2;
          if (n === 1) { this.waiters.push(q[1]); this.sock.write(q[0]); return; }
          let body = 0;
          for (let i = 0; i < q.length; i += 2) body += q[i].length;
          const buf = Buffer.allocUnsafe(8 + body);
          buf[0] = OP.BATCH; buf[1] = 0x04;
          buf.writeUInt16LE(0, 2); buf.writeUInt32LE(body, 4);
          let o = 8;
          for (let i = 0; i < q.length; i += 2) {
            q[i].copy(buf, o); o += q[i].length;
            this.waiters.push(q[i + 1]);
          }
          this.sock.write(buf);
        });
      }
    });
  }
  payload(buf, n) { // competent pipeline/batch: one prebuilt write
    return new Promise((res) => {
      const out = new Array(n); let left = n;
      for (let i = 0; i < n; i++)
        this.waiters.push((v) => { out[i] = v; if (--left === 0) res(out); });
      this.sock.write(buf);
    });
  }
  close() { this.sock.destroy(); }
}
// Competent pool: collect same-tick ops, split envelopes over conns.
class RawPool {
  constructor(conns) { this.conns = conns; this.queue = []; this.queued = false; this.rr = 0; }
  collect(frame) {
    return new Promise((res) => {
      this.queue.push(frame, res);
      if (!this.queued) {
        this.queued = true;
        queueMicrotask(() => {
          this.queued = false;
          const q = this.queue; this.queue = [];
          const per = Math.ceil(q.length / 2 / this.conns.length);
          for (let c = 0; c < this.conns.length; c++) {
            const a = c * per * 2, b = Math.min(q.length, a + per * 2);
            if (a >= b) break;
            const conn = this.conns[(this.rr + c) % this.conns.length];
            if (b - a === 2) { conn.waiters.push(q[a + 1]); conn.sock.write(q[a]); continue; }
            let body = 0;
            for (let i = a; i < b; i += 2) body += q[i].length;
            const buf = Buffer.allocUnsafe(8 + body);
            buf[0] = OP.BATCH; buf[1] = 0x04;
            buf.writeUInt16LE(0, 2); buf.writeUInt32LE(body, 4);
            let o = 8;
            for (let i = a; i < b; i += 2) {
              q[i].copy(buf, o); o += q[i].length;
              conn.waiters.push(q[i + 1]);
            }
            conn.sock.write(buf);
          }
          this.rr++;
        });
      }
    });
  }
}

// ------------------------------------------------------------- harness
const now = () => performance.now();
// fns: {sdk, naive, competent} chunk functions; chunk(lat) runs
// chunkOps ops, pushing per-op latency ms samples when lat != null
// (round shapes push one round-latency sample per round).
async function compare(label, chunkOps, chunks, fns) {
  if (process.env.BEAT_BENCH_ONLY && !label.includes(process.env.BEAT_BENCH_ONLY)) return;
  const keys = Object.keys(fns);
  for (const k of keys) { try { await fns[k](null); } catch { /* warmup */ } }
  const perRep = Object.fromEntries(keys.map((k) => [k, []]));
  for (let rep = 0; rep < REPS; rep++) {
    const acc = Object.fromEntries(keys.map((k) =>
      [k, { ms: 0, cpu: 0, rss0: process.memoryUsage().rss, errors: 0, lat: [] }]));
    for (let c = 0; c < chunks; c++) {
      const rot = (c + rep) % keys.length;
      const order = [...keys.slice(rot), ...keys.slice(0, rot)];
      for (const k of order) {
        const a = acc[k], cpu0 = process.cpuUsage(), t0 = now();
        try { await fns[k](a.lat); } catch (e) { a.errors++; console.error("  ERR", k, e.message); }
        a.ms += now() - t0;
        const cpu = process.cpuUsage(cpu0);
        a.cpu += (cpu.user + cpu.system) / 1000;
      }
    }
    for (const k of keys) {
      const a = acc[k], ops = chunkOps * chunks;
      const s = [...a.lat].sort((x, y) => x - y);
      perRep[k].push({
        opsPerSec: Math.round(ops / (a.ms / 1000)),
        cpuPct: +(a.cpu / a.ms * 100).toFixed(1),
        rssDeltaMB: +((process.memoryUsage().rss - a.rss0) / 1048576).toFixed(2),
        errors: a.errors,
        p50us: s.length ? Math.round(s[s.length >> 1] * 1000) : 0,
        p99us: s.length ? Math.round(s[Math.floor(s.length * 0.99)] * 1000) : 0,
      });
    }
  }
  const med = Object.fromEntries(keys.map((k) =>
    [k, [...perRep[k]].sort((a, b) => a.opsPerSec - b.opsPerSec)[REPS >> 1]]));
  console.log(`\n${label} (${chunkOps * chunks} ops/side/rep, median of ${REPS}, interleaved)`);
  for (const k of keys) {
    const m = med[k];
    const ratio = k === "sdk"
      ? `  ${(m.opsPerSec / med.naive.opsPerSec).toFixed(2)}x naive  ${(m.opsPerSec / med.competent.opsPerSec).toFixed(2)}x competent`
      : "";
    console.log(`  ${k.padEnd(9)} ${String(m.opsPerSec).padStart(9)} ops/s${ratio}` +
      `  p50 ${m.p50us}us p99 ${m.p99us}us  cpu ${m.cpuPct}% rssΔ ${m.rssDeltaMB}MB errors ${m.errors}`);
  }
  return med;
}

// ------------------------------------------------------------------ setup
const sdk = await ClientV2.connect({ host, port, decode: "utf8" });
const naive = await Raw.open(false);
const comp = await Raw.open(true);
await sdk.set("bench-k", "bench-v");
const GET_F = encodeFrame(OP.GET, Buffer.from("bench-k"));
const SET_F = encodeFrame(OP.SET, Buffer.from("bench-k"), Buffer.from("bench-v"));
const INCR_F = encodeFrame(OP.INCR, Buffer.from("bench-ctr"));
const batchOf = (n, fill) => { const b = new BatchV2(); for (let i = 0; i < n; i++) fill(b); return b; };
const pipePayload = (frame, n) => Buffer.concat(Array.from({ length: n }, () => frame));
const batchPayload = (frame, n) => {
  const body = pipePayload(frame, n);
  const buf = Buffer.allocUnsafe(8 + body.length);
  buf[0] = OP.BATCH; buf[1] = 0x04; buf.writeUInt16LE(0, 2);
  buf.writeUInt32LE(body.length, 4); body.copy(buf, 8);
  return buf;
};
const sc = (n) => Math.max(2, Math.round(n * SCALE));

// Sequential chunk: n awaited ops, per-op latency samples.
const seq = (n, fn) => async (lat) => {
  for (let i = 0; i < n; i++) {
    const t = lat ? now() : 0;
    await fn();
    if (lat) lat.push(now() - t);
  }
};
// Concurrent chunk: `workers` loops sharing an op budget; per-op
// latency sampled in the worker (same cost every side).
const conc = (workers, ops, fn) => async (lat) => {
  let done = 0;
  await Promise.all(Array.from({ length: workers }, async () => {
    while (done < ops) {
      done++;
      const t = lat ? now() : 0;
      await fn();
      if (lat) lat.push(now() - t);
    }
  }));
};
// Round chunk: `rounds` awaited rounds; latency sample = round time
// (every op in the round completes at round end).
const rounds = (r, fn) => async (lat) => {
  for (let i = 0; i < r; i++) {
    const t = lat ? now() : 0;
    await fn();
    if (lat) lat.push(now() - t);
  }
};

await seq(100, () => sdk.get("bench-k"))(null);
await seq(100, () => naive.op(GET_F))(null);

const SEQ_OPS = 50, SEQ_CHUNKS = sc(20);
await compare("seq GET", SEQ_OPS, SEQ_CHUNKS, {
  sdk: seq(SEQ_OPS, () => sdk.get("bench-k")),
  naive: seq(SEQ_OPS, () => naive.op(GET_F)),
  competent: seq(SEQ_OPS, () => comp.op(GET_F)),
});
await compare("seq SET", SEQ_OPS, SEQ_CHUNKS, {
  sdk: seq(SEQ_OPS, () => sdk.set("bench-k", "bench-v")),
  naive: seq(SEQ_OPS, () => naive.op(SET_F)),
  competent: seq(SEQ_OPS, () => comp.op(SET_F)),
});
await compare("seq INCR", SEQ_OPS, SEQ_CHUNKS, {
  sdk: seq(SEQ_OPS, () => sdk.incr("bench-ctr")),
  naive: seq(SEQ_OPS, () => naive.op(INCR_F)),
  competent: seq(SEQ_OPS, () => comp.op(INCR_F)),
});
{
  const mix = (get, set, incr) => async (lat) => {
    for (let i = 0; i < SEQ_OPS / 2; i++) {
      for (const fn of [get, set, incr, get]) {
        const t = lat ? now() : 0;
        await fn();
        if (lat) lat.push(now() - t);
      }
    }
  };
  await compare("mixed seq GET/SET/INCR/GET", SEQ_OPS * 2, SEQ_CHUNKS, {
    sdk: mix(() => sdk.get("bench-k"), () => sdk.set("bench-k", "bench-v"), () => sdk.incr("bench-ctr")),
    naive: mix(() => naive.op(GET_F), () => naive.op(SET_F), () => naive.op(INCR_F)),
    competent: mix(() => comp.op(GET_F), () => comp.op(SET_F), () => comp.op(INCR_F)),
  });
}

for (const n of [10, 100, 1000]) {
  const r = n === 10 ? 20 : n === 100 ? 4 : 1;
  const b = batchOf(n, (x) => x.get("bench-k"));
  const payload = pipePayload(GET_F, n);
  await compare(`pipeline-${n} GET`, n * r, sc(n === 1000 ? 12 : 20), {
    sdk: rounds(r, () => sdk.pipeline(b)),
    naive: conc(n, n * r, () => naive.op(GET_F)),
    competent: rounds(r, () => comp.payload(payload, n)),
  });
}
{
  const b = batchOf(100, (x) => x.get("bench-k"));
  const payload = batchPayload(GET_F, 100);
  await compare("batch-100 GET", 400, sc(20), {
    sdk: rounds(4, () => sdk.batch(b)),
    naive: conc(100, 400, () => naive.op(GET_F)),
    competent: rounds(4, () => comp.payload(payload, 100)),
  });
}
for (const w of [64, 256, 1024]) {
  const ops = w * 4;
  await compare(`concurrent-${w} GET 1conn`, ops, sc(w === 1024 ? 8 : 16), {
    sdk: conc(w, ops, () => sdk.get("bench-k")),
    naive: conc(w, ops, () => naive.op(GET_F)),
    competent: conc(w, ops, () => comp.collect(GET_F)),
  });
}
{
  const pool = await PoolV2.create({ host, port, size: 8, decode: "utf8" });
  const naivePool = await Promise.all(Array.from({ length: 8 }, () => Raw.open(false)));
  const compPool = new RawPool(await Promise.all(Array.from({ length: 8 }, () => Raw.open(true))));
  let ni = 0;
  await compare("pool8 256 workers GET", 1024, sc(16), {
    sdk: conc(256, 1024, () => pool.get("bench-k")),
    naive: conc(256, 1024, () => naivePool[ni++ % 8].op(GET_F)),
    competent: conc(256, 1024, () => compPool.collect(GET_F)),
  });
  await pool.close();
  for (const c of naivePool) c.close();
  for (const c of compPool.conns) c.close();
}
{
  // Pub/sub: 100 publishes/round, 1 subscriber; chunk ends when all
  // deliveries arrived. SDK/competent pipeline the publishes;
  // naive writes per publish.
  const sdkSub = await ClientV2.connect({ host, port, decode: "utf8" });
  const naiveSub = await Raw.open(false);
  const compSub = await Raw.open(true);
  const state = { sdk: 0, naive: 0, competent: 0 };
  const waiters = { sdk: null, naive: null, competent: null };
  const hit = (k) => { if (++state[k] >= 100 && waiters[k]) { const w = waiters[k]; waiters[k] = null; w(); } };
  const sub = await sdkSub.subscribe("bench-chan-sdk", () => hit("sdk"));
  naiveSub.onPush = () => hit("naive");
  compSub.onPush = () => hit("competent");
  await naiveSub.op(encodeFrame(OP.SUBSCRIBE, Buffer.from("bench-chan-naive")));
  await compSub.op(encodeFrame(OP.SUBSCRIBE, Buffer.from("bench-chan-comp")));
  const pubBatch = batchOf(100, (x) => x.publish("bench-chan-sdk", "hello"));
  const compPayload = pipePayload(
    encodeFrame(OP.PUBLISH, Buffer.from("bench-chan-comp"), Buffer.from("hello")), 100);
  const naivePubF = encodeFrame(OP.PUBLISH, Buffer.from("bench-chan-naive"), Buffer.from("hello"));
  const pubRound = (k, fn) => async (lat) => {
    for (let r = 0; r < 4; r++) {
      state[k] = 0;
      const t = lat ? now() : 0;
      const done = new Promise((res) => { waiters[k] = res; });
      await fn();
      await done;
      if (lat) lat.push(now() - t);
    }
  };
  await compare("pubsub publish-100 -> 1 subscriber (deliveries/s)", 400, sc(16), {
    sdk: pubRound("sdk", () => sdk.pipeline(pubBatch)),
    naive: pubRound("naive", () => Promise.all(
      Array.from({ length: 100 }, () => naive.op(naivePubF)))),
    competent: pubRound("competent", () => comp.payload(compPayload, 100)),
  });
  await sub.close();
  await sdkSub.close();
  naiveSub.close(); compSub.close();
}

naive.close(); comp.close(); await sdk.close();
mock?.child.kill();
console.log("\ndone.");
