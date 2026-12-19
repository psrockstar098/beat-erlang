// BEAT v2 JS bench: SDK vs BOTH raw baselines, every workload.
//   rawPerOp   = naive hand client: one write + one promise per op,
//                plain FIFO parser, bare values.
//   rawBatched = optimally batched hand client, same shape: prebuilt
//                payload / BATCH envelope / microtask collect,
//                bare values (less work than SDK {ok,value} results
//                and typed per-op promises — that gap is the point).
// Sequential shapes are RTT-bound: both baselines are the same
// per-op client there (batching cannot change an awaited RTT).
// Sides alternate in small chunks inside each repetition so
// scheduler drift on this shared VM cancels; median of reps.
//   node bench/bench-protocol.mjs                 (mock, labeled)
//   BEAT_ADDR=127.0.0.1:5555 node bench/bench-protocol.mjs  (real)
// Mock numbers measure client overhead + mock ceiling, NOT the real
// server. BEAT_BENCH_SCALE=0.25 shrinks counts; BEAT_BENCH_REPS
// sets repetitions (default 5). Bun: BEAT_ADDR=... bun bench/...
import net from "node:net";
import { spawn } from "node:child_process";
import { ClientV2, PoolV2, BatchV2, encodeFrame, encodeHelloRequest, OP } from "../src/protocol.js";

const SCALE = Number(process.env.BEAT_BENCH_SCALE || 1);
const sc = (n) => Math.max(10, Math.round(n * SCALE));
const REPS = Math.max(1, Number(process.env.BEAT_BENCH_REPS || 5));

async function spawnMock() {
  const child = spawn(process.execPath, ["test/mock-protocol-server.mjs", "--mode", "v2"],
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
if (real) { const [h, p] = real.split(":"); host = h; port = Number(p); }
else { mock = await spawnMock(); port = mock.port; }
console.log(`runtime: ${process.versions.bun ? `bun ${process.versions.bun}` : `node ${process.version}`}`);
console.log(`target: ${real ? `real server ${host}:${port}` : "MOCK v2 (client overhead only, not server ceiling)"} scale=${SCALE} reps=${REPS}`);

// ------------------------------------------------------- raw v2 baseline
// One raw client used for both baselines; the difference is how the
// workload drives it (per-op writes vs one batched write/collect).
class RawV2 {
  constructor(sock) {
    this.sock = sock; this.buf = null; this.waiters = []; this.head = 0;
    this.batchState = null; // {results, idx, left, resolve} pipeline lane
    this.onPush = null;
    sock.setNoDelay(true);
    sock.on("data", (d) => {
      let buf = this.buf ? Buffer.concat([this.buf, d]) : d;
      let off = 0;
      while (buf.length - off >= 8) {
        const bodyLen = buf.readUInt32LE(off + 4);
        const total = 8 + ((buf[off + 1] & 2) ? 4 : 0) + bodyLen;
        if (buf.length - off < total) break;
        const type = buf[off];
        if (type === 8) { // PUSH: parse channel+message like a real client
          let p = off + 8;
          const clen = buf.readUInt16LE(p); p += 2;
          const channel = buf.toString("utf8", p, p + clen); p += clen;
          const plen = buf.readUInt16LE(p); p += 2 + plen + 16;
          const message = buf.toString("utf8", p, off + total);
          off += total;
          this.onPush?.({ channel, message });
          continue;
        }
        if (type === 9) { // BATCH_REPLY: resolve one waiter per sub-frame
          let p = off + 8; const end = off + total;
          while (p < end) {
            const st = buf[p], slen = buf.readUInt32LE(p + 4);
            let val = null;
            if (st === 1) val = buf.toString("utf8", p + 8, p + 8 + slen);
            else if (st === 2) val = Number(buf.readBigInt64LE(p + 8));
            p += 8 + slen;
            if (this.batchState) this.#batchVal(val);
            else this.waiters[this.head++]?.(val);
          }
          off += total;
          continue;
        }
        let val = null;
        if (type === 1) val = buf.toString("utf8", off + 8, off + total);
        else if (type === 2) val = Number(buf.readBigInt64LE(off + 8));
        else if (type === 5) { // ARRAY (MGET gather): bare values
          const count = buf.readUInt32LE(off + 8);
          val = new Array(count); let p = off + 12;
          for (let i = 0; i < count; i++) {
            const tag = buf[p], elen = buf.readUInt32LE(p + 1); p += 5;
            val[i] = tag === 1 ? buf.toString("utf8", p, p + elen) : null;
            p += elen;
          }
        }
        off += total;
        if (this.batchState) this.#batchVal(val);
        else this.waiters[this.head++]?.(val);
      }
      this.buf = off < buf.length ? Buffer.from(buf.subarray(off)) : null;
      if (this.head > 4096) { this.waiters = this.waiters.slice(this.head); this.head = 0; }
    });
  }
  static async open() {
    const sock = net.connect({ host, port });
    await new Promise((res, rej) => { sock.once("connect", res); sock.once("error", rej); });
    const helloReply = new Promise((res) => sock.once("data", res));
    sock.write(encodeHelloRequest({}));
    await helloReply;
    return new RawV2(sock);
  }
  op(frame) { return new Promise((res) => { this.waiters.push(res); this.sock.write(frame); }); }
  #batchVal(val) {
    const b = this.batchState;
    b.results[b.idx++] = val;
    if (--b.left === 0) { this.batchState = null; b.resolve(b.results); }
  }
  // n ops, ONE prebuilt write (pipeline payload or BATCH envelope);
  // values collected bare into a preallocated array, no per-op
  // waiter closures (the competent hand-rolled shape).
  pipeline(payload, n) {
    return new Promise((res) => {
      this.batchState = { results: new Array(n), idx: 0, left: n, resolve: res };
      this.sock.write(payload);
    });
  }
  close() { this.sock.destroy(); }
}
// Optimally-batched concurrent raw: same-tick ops collect for one
// microtask, then one BATCH envelope write (<=1024/envelope).
class RawBatched {
  constructor(raw, frame) {
    this.raw = raw; this.frame = frame; this.q = []; this.queued = false;
    this.envelopes = new Map(); // n -> prebuilt BATCH envelope
  }
  #envelope(n) {
    let e = this.envelopes.get(n);
    if (!e) {
      const body = Buffer.concat(Array.from({ length: n }, () => this.frame));
      const hdr = Buffer.allocUnsafe(8);
      hdr[0] = OP.BATCH; hdr[1] = 0x04; hdr.writeUInt16LE(0, 2);
      hdr.writeUInt32LE(body.length, 4);
      e = Buffer.concat([hdr, body]);
      if (this.envelopes.size < 8) this.envelopes.set(n, e);
    }
    return e;
  }
  op() {
    return new Promise((res) => {
      this.q.push(res);
      if (!this.queued) {
        this.queued = true;
        queueMicrotask(() => {
          this.queued = false;
          const q = this.q; this.q = [];
          for (let i = 0; i < q.length; i += 1024) {
            const n = Math.min(1024, q.length - i);
            for (let j = 0; j < n; j++) this.raw.waiters.push(q[i + j]);
            this.raw.sock.write(this.#envelope(n));
          }
        });
      }
    });
  }
}

// ------------------------------------------------------------- harness
const now = () => performance.now();
// fns: {sdk, rawPerOp, rawBatched?}; chunkOps per chunk; chunks per
// rep. chunkFn(lat|null) performs chunkOps ops. Alternate sides.
async function compare(label, chunkOps, chunks, fns, { reps = REPS, lat = false } = {}) {
  const keys = Object.keys(fns);
  for (const k of keys) { try { await fns[k](null); } catch { /* warmup */ } }
  const perRep = Object.fromEntries(keys.map((k) => [k, []]));
  for (let rep = 0; rep < reps; rep++) {
    const acc = Object.fromEntries(keys.map((k) =>
      [k, { ms: 0, cpu: 0, rss0: process.memoryUsage().rss, errors: 0, lat: lat ? [] : null }]));
    for (let c = 0; c < chunks; c++) {
      const order = keys.map((_, i) => keys[(i + c + rep) % keys.length]);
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
      const r = { opsPerSec: Math.round(ops / (a.ms / 1000)),
        cpuPct: +(a.cpu / a.ms * 100).toFixed(1),
        rssDeltaMB: +((process.memoryUsage().rss - a.rss0) / 1048576).toFixed(2),
        errors: a.errors };
      if (a.lat?.length) {
        const s = [...a.lat].sort((x, y) => x - y);
        r.p50us = Math.round(s[s.length >> 1] * 1000);
        r.p99us = Math.round(s[Math.floor(s.length * 0.99)] * 1000);
      }
      perRep[k].push(r);
    }
  }
  const med = Object.fromEntries(keys.map((k) =>
    [k, [...perRep[k]].sort((a, b) => a.opsPerSec - b.opsPerSec)[reps >> 1]]));
  console.log(`\n${label} (${chunkOps * chunks} ops/side/rep, median of ${reps}, interleaved)`);
  for (const k of keys) {
    const m = med[k];
    const ratios = k === "sdk"
      ? `  ${(m.opsPerSec / med.rawPerOp.opsPerSec).toFixed(2)}x per-op` +
        (med.rawBatched ? `  ${(m.opsPerSec / med.rawBatched.opsPerSec).toFixed(2)}x batched` : "  (batched = per-op, RTT)")
      : "";
    console.log(`  ${k.padEnd(10)} ${String(m.opsPerSec).padStart(9)} ops/s${ratios}` +
      (m.p50us ? `  p50 ${m.p50us}us p99 ${m.p99us}us` : "") +
      `  cpu ${m.cpuPct}% rssΔ ${m.rssDeltaMB}MB errors ${m.errors}`);
  }
  return med;
}

// ------------------------------------------------------------------ setup
const sdk = await ClientV2.connect({ host, port, decode: "utf8" });
const raw = await RawV2.open();       // per-op baseline connection
const rawB = await RawV2.open();      // batched baseline connection
await sdk.set("bench-k", "bench-v");
const GET_F = encodeFrame(OP.GET, Buffer.from("bench-k"));
const SET_F = encodeFrame(OP.SET, Buffer.from("bench-k"), Buffer.from("bench-v"));
const INCR_F = encodeFrame(OP.INCR, Buffer.from("bench-ctr"));
const seqChunk = (n, fn) => async (lat) => {
  for (let i = 0; i < n; i++) {
    const t = lat ? now() : 0;
    await fn();
    if (lat) lat.push(now() - t);
  }
};
const pipePayload = (frame, n) => Buffer.concat(Array.from({ length: n }, () => frame));
const batchPayload = (frame, n) => {
  const body = pipePayload(frame, n);
  const hdr = Buffer.allocUnsafe(8);
  hdr[0] = OP.BATCH; hdr[1] = 0x04; hdr.writeUInt16LE(0, 2);
  hdr.writeUInt32LE(body.length, 4);
  return Buffer.concat([hdr, body]);
};
const sdkBatchOf = (n, fill) => { const b = new BatchV2(); for (let i = 0; i < n; i++) fill(b); return b; };
// Per-op raw for a burst shape: n individual writes, n promises.
const perOpBurst = (frame, n, rounds) => async () => {
  for (let r = 0; r < rounds; r++)
    await Promise.all(Array.from({ length: n }, () => raw.op(frame)));
};

await seqChunk(200, () => sdk.get("bench-k"))(null);
await seqChunk(200, () => raw.op(GET_F))(null);

const SEQ_N = 25, SEQ_CHUNKS = Math.max(10, Math.round(120 * SCALE));
await compare("1 sequential GET", SEQ_N, SEQ_CHUNKS, {
  sdk: seqChunk(SEQ_N, () => sdk.get("bench-k")),
  rawPerOp: seqChunk(SEQ_N, () => raw.op(GET_F)),
}, { lat: true });
await compare("2 sequential SET", SEQ_N, SEQ_CHUNKS, {
  sdk: seqChunk(SEQ_N, () => sdk.set("bench-k", "bench-v")),
  rawPerOp: seqChunk(SEQ_N, () => raw.op(SET_F)),
}, { lat: true });
await compare("3 sequential INCR", SEQ_N, SEQ_CHUNKS, {
  sdk: seqChunk(SEQ_N, () => sdk.incr("bench-ctr")),
  rawPerOp: seqChunk(SEQ_N, () => raw.op(INCR_F)),
}, { lat: true });
await compare("4 mixed sequential GET/SET/INCR/GET", SEQ_N * 4, SEQ_CHUNKS, {
  sdk: async (lat) => {
    for (let i = 0; i < SEQ_N; i++) {
      const t = lat ? now() : 0;
      await sdk.get("bench-k"); await sdk.set("bench-k", "bench-v");
      await sdk.incr("bench-ctr"); await sdk.get("bench-k");
      if (lat) lat.push((now() - t) / 4);
    }
  },
  rawPerOp: async (lat) => {
    for (let i = 0; i < SEQ_N; i++) {
      const t = lat ? now() : 0;
      await raw.op(GET_F); await raw.op(SET_F);
      await raw.op(INCR_F); await raw.op(GET_F);
      if (lat) lat.push((now() - t) / 4);
    }
  },
}, { lat: true });

const PIPE_ROUNDS = sc(120);
for (const [label, n] of [["5 pipeline-10 GET", 10], ["6 pipeline-100 GET", 100],
                          ["7 pipeline-1000 GET", 1000]]) {
  const rounds = Math.max(1, Math.round(100 / n));
  const b = sdkBatchOf(n, (x) => x.get("bench-k"));
  const payload = pipePayload(GET_F, n);
  await compare(label, n * rounds, Math.round(PIPE_ROUNDS * 100 / (n * rounds)), {
    sdk: async () => { for (let r = 0; r < rounds; r++) await sdk.pipeline(b); },
    rawPerOp: perOpBurst(GET_F, n, rounds),
    rawBatched: async () => { for (let r = 0; r < rounds; r++) await rawB.pipeline(payload, n); },
  });
}
{
  const b = sdkBatchOf(100, (x) => x.get("bench-k"));
  const payload = batchPayload(GET_F, 100);
  await compare("8 batch-100 envelope GET", 100, PIPE_ROUNDS, {
    sdk: async () => { await sdk.batch(b); },
    rawPerOp: perOpBurst(GET_F, 100, 1),
    rawBatched: async () => { await rawB.pipeline(payload, 100); },
  });
}
// Gather: one MGET of 100 keys vs 100 per-op GETs vs prebuilt MGET.
{
  const keys = Array.from({ length: 100 }, (_, i) => `bench-g${i}`);
  await sdk.mSet(keys.map((k) => [k, "bench-v"]));
  const args = [Buffer.alloc(4)];
  args[0].writeUInt32LE(100);
  for (const k of keys) {
    const kb = Buffer.from(k), h = Buffer.alloc(2);
    h.writeUInt16LE(kb.length); args.push(h, kb);
  }
  const MGET_F = encodeFrame(OP.MGET, null, Buffer.concat(args));
  const rounds = 10;
  await compare("9 gather mget-100 (ops = keys)", 100 * rounds, sc(60), {
    sdk: async () => { for (let r = 0; r < rounds; r++) await sdk.mGet(keys); },
    rawPerOp: async () => {
      for (let r = 0; r < rounds; r++)
        await Promise.all(keys.map((k) => raw.op(encodeFrame(OP.GET, Buffer.from(k)))));
    },
    rawBatched: async () => { for (let r = 0; r < rounds; r++) await rawB.op(MGET_F); },
  });
}
const CONC_OPS = sc(800);
for (const w of [64, 256, 1024]) {
  const batched = new RawBatched(rawB, GET_F);
  const workers = (fn) => async () => {
    let done = 0;
    await Promise.all(Array.from({ length: w }, async () => {
      while (done < CONC_OPS) { done++; await fn(); }
    }));
  };
  await compare(`10 concurrent ${w} in-flight GET, 1 conn`, CONC_OPS, 30, {
    sdk: workers(() => sdk.get("bench-k")),
    rawPerOp: workers(() => raw.op(GET_F)),
    rawBatched: workers(() => batched.op()),
  });
}
const pool = await PoolV2.create({ host, port, size: 8, decode: "utf8" });
const rawPool = await Promise.all(Array.from({ length: 8 }, () => RawV2.open()));
{
  const batched = new RawBatched(rawB, GET_F);
  const workers = (fn) => async () => {
    let done = 0;
    await Promise.all(Array.from({ length: 64 }, async () => {
      while (done < CONC_OPS) { done++; await fn(); }
    }));
  };
  let i = 0;
  await compare("11 pool 8 conns, 64 workers GET (batched raw = 1-conn collect)", CONC_OPS, 30, {
    sdk: workers(() => pool.get("bench-k")),
    rawPerOp: workers(() => rawPool[i++ % 8].op(GET_F)),
    rawBatched: workers(() => batched.op()),
  });
}
await pool.close();
for (const c of rawPool) c.close();

// Pub/sub: publisher sends 100 publishes/round; one subscriber per
// side counts deliveries; chunk ends when all deliveries arrived.
{
  const sdkSub = await ClientV2.connect({ host, port, decode: "utf8" });
  const rawSub = await RawV2.open();
  let sdkGot = 0, rawGot = 0, sdkWaiter = null, rawWaiter = null;
  const sub = await sdkSub.subscribe("bench-chan-sdk", () => {
    if (++sdkGot >= pubTarget && sdkWaiter) { const w = sdkWaiter; sdkWaiter = null; w(); }
  });
  rawSub.onPush = () => {
    if (++rawGot >= pubTarget && rawWaiter) { const w = rawWaiter; rawWaiter = null; w(); }
  };
  await rawSub.op(encodeFrame(OP.SUBSCRIBE, Buffer.from("bench-chan-raw")));
  var pubTarget = 100;
  const pubBatch = sdkBatchOf(100, (x) => x.publish("bench-chan-sdk", "hello"));
  const PUB_F = encodeFrame(OP.PUBLISH, Buffer.from("bench-chan-raw"), Buffer.from("hello"));
  const pubPayload = pipePayload(PUB_F, 100);
  const deliver = (send) => async () => {
    rawGot = 0;
    const done = new Promise((r) => { rawWaiter = r; });
    await send();
    await done;
  };
  await compare("12 pubsub publish-100 -> 1 subscriber (deliveries/s)", pubTarget, sc(90), {
    sdk: async () => {
      sdkGot = 0;
      const done = new Promise((r) => { sdkWaiter = r; });
      await sdk.pipeline(pubBatch);
      await done;
    },
    rawPerOp: deliver(() => Promise.all(Array.from({ length: 100 }, () => raw.op(PUB_F)))),
    rawBatched: deliver(() => rawB.pipeline(pubPayload, 100)),
  });
  await sub.close();
  await sdkSub.close();
  rawSub.close();
}

raw.close(); rawB.close(); await sdk.close();
mock?.child.kill();
console.log(`\ndone. end rss ${(process.memoryUsage().rss / 1048576).toFixed(1)}MB heapUsed ${(process.memoryUsage().heapUsed / 1048576).toFixed(1)}MB. Shared VM; mock is Node single-thread.`);
