// BEAT v2 JS bench: SDK v2 vs competent hand-written raw v2 client.
// 10 workloads: seq GET/SET/INCR, mixed, pipeline-10, pipeline-100,
// batch-100, concurrent-64, pool-8x64, pubsub. Same op counts both
// sides; sides alternate in small chunks inside each repetition so
// scheduler drift on this shared VM cancels; median of 3 repetitions.
//   node bench/bench-protocol.mjs
//   BEAT_ADDR=127.0.0.1:5555 node bench/bench-protocol.mjs   (real v2 server)
// Mock numbers measure client overhead + mock ceiling, NOT the real
// server. Raw = prebuilt frames, FIFO waiters, values collected bare
// (less work than the SDK's {ok,value} results, which are lazy).
// BEAT_BENCH_SCALE=0.25 shrinks op counts for iteration;
// BEAT_BENCH_REPS sets repetitions (default 5, median reported).
// Run under Bun too: BEAT_ADDR=... bun bench/bench-protocol.mjs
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
class RawV2 {
  constructor(sock) {
    this.sock = sock; this.buf = null; this.waiters = []; this.head = 0;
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
        let val = null;
        if (type === 1) val = buf.toString("utf8", off + 8, off + total);
        else if (type === 2) val = Number(buf.readBigInt64LE(off + 8));
        off += total;
        this.waiters[this.head++]?.(val);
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
  pipeline(payload, n) {
    return new Promise((res) => {
      let left = n;
      const results = new Array(n);
      for (let i = 0; i < n; i++)
        this.waiters.push((v) => { results[i] = v; if (--left === 0) res(results); });
      this.sock.write(payload);
    });
  }
  close() { this.sock.destroy(); }
}

// ------------------------------------------------------------- harness
const now = () => performance.now();
// fns: {sdk: chunkFn, raw: chunkFn}; chunkOps per chunk; chunks per rep.
// chunkFn(lat|null) performs chunkOps ops. Alternate sides per chunk.
async function compare(label, chunkOps, chunks, fns, { reps = REPS, lat = false } = {}) {
  const keys = Object.keys(fns);
  for (const k of keys) { try { await fns[k](null); } catch { /* warmup */ } }
  const perRep = Object.fromEntries(keys.map((k) => [k, []]));
  for (let rep = 0; rep < reps; rep++) {
    const acc = Object.fromEntries(keys.map((k) =>
      [k, { ms: 0, cpu: 0, rss0: process.memoryUsage().rss, errors: 0, lat: lat ? [] : null }]));
    for (let c = 0; c < chunks; c++) {
      const order = (c + rep) % 2 ? [...keys].reverse() : keys;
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
  const base = med.raw.opsPerSec;
  console.log(`\n${label} (${chunkOps * chunks} ops/side/rep, median of ${reps}, interleaved)`);
  for (const k of keys) {
    const m = med[k];
    console.log(`  ${k.padEnd(6)} ${String(m.opsPerSec).padStart(9)} ops/s` +
      (k !== "raw" ? `  ${(m.opsPerSec / base).toFixed(2)}x raw` : "          ") +
      (m.p50us ? `  p50 ${m.p50us}us p99 ${m.p99us}us` : "") +
      `  cpu ${m.cpuPct}% rssΔ ${m.rssDeltaMB}MB errors ${m.errors}`);
  }
  return med;
}

// ------------------------------------------------------------------ setup
const sdk = await ClientV2.connect({ host, port, decode: "utf8" });
const raw = await RawV2.open();
await sdk.set("bench-k", "bench-v");
const GET_F = encodeFrame(OP.GET, Buffer.from("bench-k"));
const SET_F = encodeFrame(OP.SET, Buffer.from("bench-k"), Buffer.from("bench-v"));
const INCR_F = encodeFrame(OP.INCR, Buffer.from("bench-ctr"));
const PUB_F = encodeFrame(OP.PUBLISH, Buffer.from("bench-chan"), Buffer.from("hello"));
const seqChunk = (n, fn) => async (lat) => {
  for (let i = 0; i < n; i++) {
    const t = lat ? now() : 0;
    await fn();
    if (lat) lat.push(now() - t);
  }
};
const pipePayload = (frame, n) => Buffer.concat(Array.from({ length: n }, () => frame));
const sdkBatchOf = (n, fill) => { const b = new BatchV2(); for (let i = 0; i < n; i++) fill(b); return b; };

// warmup
await seqChunk(200, () => sdk.get("bench-k"))(null);
await seqChunk(200, () => raw.op(GET_F))(null);

const SEQ_N = 25, SEQ_CHUNKS = Math.max(10, Math.round(120 * SCALE));
await compare("1 sequential GET", SEQ_N, SEQ_CHUNKS, {
  sdk: seqChunk(SEQ_N, () => sdk.get("bench-k")),
  raw: seqChunk(SEQ_N, () => raw.op(GET_F)),
}, { lat: true });
await compare("2 sequential SET", SEQ_N, SEQ_CHUNKS, {
  sdk: seqChunk(SEQ_N, () => sdk.set("bench-k", "bench-v")),
  raw: seqChunk(SEQ_N, () => raw.op(SET_F)),
}, { lat: true });
await compare("3 sequential INCR", SEQ_N, SEQ_CHUNKS, {
  sdk: seqChunk(SEQ_N, () => sdk.incr("bench-ctr")),
  raw: seqChunk(SEQ_N, () => raw.op(INCR_F)),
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
  raw: async (lat) => {
    for (let i = 0; i < SEQ_N; i++) {
      const t = lat ? now() : 0;
      await raw.op(GET_F); await raw.op(SET_F);
      await raw.op(INCR_F); await raw.op(GET_F);
      if (lat) lat.push((now() - t) / 4);
    }
  },
}, { lat: true });

const PIPE_ROUNDS = sc(120);
for (const [label, n] of [["5 pipeline-10 GET", 10], ["6 pipeline-100 GET", 100]]) {
  const rounds = Math.max(1, Math.round(100 / n));
  const b = sdkBatchOf(n, (x) => x.get("bench-k"));
  const payload = pipePayload(GET_F, n);
  await compare(label, n * rounds, Math.round(PIPE_ROUNDS * 100 / (n * rounds)), {
    sdk: async () => { for (let r = 0; r < rounds; r++) await sdk.pipeline(b); },
    raw: async () => { for (let r = 0; r < rounds; r++) await raw.pipeline(payload, n); },
  });
}
{
  const b = sdkBatchOf(100, (x) => x.get("bench-k"));
  const payload = pipePayload(GET_F, 100);
  const rounds = 1;
  await compare("7 batch-100 envelope GET (raw=pipeline-100)", 100 * rounds, PIPE_ROUNDS, {
    sdk: async () => { for (let r = 0; r < rounds; r++) await sdk.batch(b); },
    raw: async () => { for (let r = 0; r < rounds; r++) await raw.pipeline(payload, 100); },
  });
}
const CONC_OPS = sc(800);
await compare("8 concurrent 64 in-flight GET, 1 conn", CONC_OPS, 30, {
  sdk: async () => {
    let done = 0;
    await Promise.all(Array.from({ length: 64 }, async () => {
      while (done < CONC_OPS) { done++; await sdk.get("bench-k"); }
    }));
  },
  raw: async () => {
    let done = 0;
    await Promise.all(Array.from({ length: 64 }, async () => {
      while (done < CONC_OPS) { done++; await raw.op(GET_F); }
    }));
  },
});
const pool = await PoolV2.create({ host, port, size: 8, decode: "utf8" });
const rawPool = await Promise.all(Array.from({ length: 8 }, () => RawV2.open()));
await compare("9 pool 8 conns, 64 workers GET", CONC_OPS, 30, {
  sdk: async () => {
    let done = 0;
    await Promise.all(Array.from({ length: 64 }, async () => {
      while (done < CONC_OPS) { done++; await pool.get("bench-k"); }
    }));
  },
  raw: async () => {
    let done = 0, i = 0;
    await Promise.all(Array.from({ length: 64 }, async () => {
      const c = rawPool[i++ % 8];
      while (done < CONC_OPS) { done++; await c.op(GET_F); }
    }));
  },
});
await pool.close();
for (const c of rawPool) c.close();

// Pub/sub: publisher pipelines 100 publishes/round; one subscriber
// counts deliveries; chunk ends when all deliveries arrived.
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
  const rounds = 1;
  var pubTarget = rounds * 100;
  const pubBatch = sdkBatchOf(100, (x) => x.publish("bench-chan-sdk", "hello"));
  const pubPayload = pipePayload(encodeFrame(OP.PUBLISH, Buffer.from("bench-chan-raw"), Buffer.from("hello")), 100);
  await compare("10 pubsub publish-pipeline-100 -> 1 subscriber (deliveries/s)", pubTarget, sc(90), {
    sdk: async () => {
      sdkGot = 0;
      const done = new Promise((r) => { sdkWaiter = r; });
      for (let r = 0; r < rounds; r++) await sdk.pipeline(pubBatch);
      await done;
    },
    raw: async () => {
      rawGot = 0;
      const done = new Promise((r) => { rawWaiter = r; });
      for (let r = 0; r < rounds; r++) await raw.pipeline(pubPayload, 100);
      await done;
    },
  });
  await sub.close();
  await sdkSub.close();
  rawSub.close();
}

raw.close(); await sdk.close();
mock?.child.kill();
console.log("\ndone. Ceilings: 2-CPU VM shared with other lanes; mock server is Node single-thread per process.");
