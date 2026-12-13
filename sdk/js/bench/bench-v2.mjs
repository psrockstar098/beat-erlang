// BEAT v2 JS bench: SDK v2 vs competent hand-written raw v2 client vs SDK v1.
//   node bench/bench-v2.mjs              (own mock servers, separate processes)
//   BEAT_ADDR=127.0.0.1:5555 node bench/bench-v2.mjs   (real v2 server; v1 rows skipped)
// Mock numbers measure client overhead + mock ceiling, NOT the real server.
// Same op counts both sides, interleaved rounds, median reported.
import net from "node:net";
import { spawn } from "node:child_process";
import { ClientV2, PoolV2, BatchV2, encodeFrame, encodeHelloRequest, OP } from "../src/v2.js";
import { connect as connectV1, Batch as BatchV1 } from "../src/index.js";

async function spawnMock(mode) {
  const child = spawn(process.execPath, ["test/mock-v2-server.mjs", "--mode", mode],
    { cwd: new URL("..", import.meta.url).pathname, stdio: ["ignore", "pipe", "inherit"] });
  const port = await new Promise((res, rej) => {
    let s = "";
    child.stdout.on("data", (d) => { s += d; const m = s.match(/PORT (\d+)/); if (m) res(Number(m[1])); });
    child.once("exit", () => rej(new Error("mock exited")));
  });
  return { child, port };
}
const real = process.env.BEAT_ADDR;
let mockV2 = null, mockV1 = null, host = "127.0.0.1", port = 5555, portV1 = null;
if (real) { const [h, p] = real.split(":"); host = h; port = Number(p); }
else { mockV2 = await spawnMock("v2"); port = mockV2.port; mockV1 = await spawnMock("v1"); portV1 = mockV1.port; }
console.log(`target: ${real ? `real server ${host}:${port}` : "MOCK v2+v1 (client overhead only, not server ceiling)"}`);

// ------------------------------------------------------- raw v2 baseline
// Competent hand-rolled: prebuilt frames, one socket, FIFO waiters,
// header-scan parser (no per-reply object), setNoDelay, HELLO by hand.
class RawV2 {
  constructor(sock) {
    this.sock = sock; this.buf = null; this.waiters = []; this.head = 0;
    sock.setNoDelay(true);
    sock.on("data", (d) => {
      let buf = this.buf ? Buffer.concat([this.buf, d]) : d;
      let off = 0;
      while (buf.length - off >= 8) {
        const bodyLen = buf.readUInt32LE(off + 4);
        const total = 8 + ((buf[off + 1] & 2) ? 4 : 0) + bodyLen;
        if (buf.length - off < total) break;
        const type = buf[off];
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
  pipeline(payload, n) { // collects values like the SDK results array (fair work)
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

const now = () => performance.now();
async function timed(ops, fn, latSamples = null) {
  const m0 = process.memoryUsage(), cpu0 = process.cpuUsage(), t0 = now();
  let errors = 0;
  try { await fn(latSamples); } catch (e) { errors++; console.error("  ERR", e.message); }
  const ms = now() - t0, cpu = process.cpuUsage(cpu0), m1 = process.memoryUsage();
  const r = { ops, ms, errors, opsPerSec: Math.round(ops / (ms / 1000)),
    cpuPct: +(((cpu.user + cpu.system) / 1000 / ms) * 100).toFixed(1),
    rssDeltaMB: +((m1.rss - m0.rss) / 1048576).toFixed(2) };
  if (latSamples?.length) {
    const s = [...latSamples].sort((a, b) => a - b);
    r.p50us = Math.round(s[s.length >> 1] * 1000);
    r.p99us = Math.round(s[Math.floor(s.length * 0.99)] * 1000);
  }
  return r;
}
const median = (rows) => [...rows].sort((a, b) => a.opsPerSec - b.opsPerSec)[rows.length >> 1];
async function compare(label, ops, fns, { rounds = 3, lat = false } = {}) {
  const acc = Object.fromEntries(Object.keys(fns).map((k) => [k, []]));
  const keys = Object.keys(fns);
  for (let r = 0; r < rounds; r++) {
    const order = r % 2 ? [...keys].reverse() : keys;
    for (const k of order) acc[k].push(await timed(ops, fns[k], lat ? [] : null));
  }
  const med = Object.fromEntries(keys.map((k) => [k, median(acc[k])]));
  const base = med.raw?.opsPerSec;
  console.log(`\n${label} (${ops} ops/round, median of ${rounds})`);
  for (const k of keys) {
    const m = med[k];
    console.log(`  ${k.padEnd(10)} ${String(m.opsPerSec).padStart(9)} ops/s` +
      (base && k !== "raw" ? `  ${(m.opsPerSec / base).toFixed(2)}x raw` : "          ") +
      (m.p50us ? `  p50 ${m.p50us}us p99 ${m.p99us}us` : "") +
      `  cpu ${m.cpuPct}% rssΔ ${m.rssDeltaMB}MB errors ${m.errors}`);
  }
  return med;
}

// ------------------------------------------------------------------ setup
const sdk = await ClientV2.connect({ host, port, decode: "utf8" });
const raw = await RawV2.open();
const v1 = portV1 ? await connectV1({ host, port: portV1 }) : null;
await sdk.set("bench-k", "bench-v");
const GET_F = encodeFrame(OP.GET, Buffer.from("bench-k"));
const SET_F = encodeFrame(OP.SET, Buffer.from("bench-k"), Buffer.from("bench-v"));
const INCR_F = encodeFrame(OP.INCR, Buffer.from("bench-ctr"));
const seq = (fn) => async (lat) => {
  const N = 1500;
  for (let i = 0; i < N; i++) {
    const t = lat ? now() : 0;
    await fn();
    if (lat) lat.push(now() - t);
  }
};
const pipePayload = (frame, n) => Buffer.concat(Array.from({ length: n }, () => frame));
const sdkPipe = (n) => async () => {
  const b = new BatchV2();
  for (let i = 0; i < n; i++) b.get("bench-k");
  const rounds = Math.ceil(12000 / n);
  for (let r = 0; r < rounds; r++) await sdk.pipeline(b);
};
const rawPipe = (n) => async () => {
  const payload = pipePayload(GET_F, n);
  const rounds = Math.ceil(12000 / n);
  for (let r = 0; r < rounds; r++) await raw.pipeline(payload, n);
};
const v1Pipe = (n) => async () => {
  const b = new BatchV1();
  for (let i = 0; i < n; i++) b.get("bench-k");
  const rounds = Math.ceil(12000 / n);
  for (let r = 0; r < rounds; r++) await v1.pipelineBatch(b);
};

// warmup
await seq(() => sdk.get("bench-k"))(null);
await seq(() => raw.op(GET_F))(null);

await compare("sequential GET", 1500, {
  sdk: seq(() => sdk.get("bench-k")), raw: seq(() => raw.op(GET_F)),
  ...(v1 ? { v1sdk: seq(() => v1.get("bench-k")) } : {}),
}, { lat: true });
await compare("sequential SET", 1500, {
  sdk: seq(() => sdk.set("bench-k", "bench-v")), raw: seq(() => raw.op(SET_F)),
  ...(v1 ? { v1sdk: seq(() => v1.set("bench-k", "bench-v")) } : {}),
}, { lat: true });
await compare("sequential INCR", 1500, {
  sdk: seq(() => sdk.incr("bench-ctr")), raw: seq(() => raw.op(INCR_F)),
  ...(v1 ? { v1sdk: seq(() => v1.incr("bench-ctr")) } : {}),
}, { lat: true });
await compare("pipeline-10 GET", 12000, {
  sdk: sdkPipe(10), raw: rawPipe(10), ...(v1 ? { v1sdk: v1Pipe(10) } : {}),
});
await compare("pipeline-100 GET", 12000, {
  sdk: sdkPipe(100), raw: rawPipe(100), ...(v1 ? { v1sdk: v1Pipe(100) } : {}),
});
await compare("batch-100 envelope GET (sdk) vs pipeline-100 raw", 12000, {
  sdk: async () => {
    const b = new BatchV2();
    for (let i = 0; i < 100; i++) b.get("bench-k");
    for (let r = 0; r < 120; r++) await sdk.batch(b);
  },
  raw: rawPipe(100),
});
await compare("concurrent 64 in-flight GET, 1 conn", 12000, {
  sdk: async () => {
    let done = 0;
    await Promise.all(Array.from({ length: 64 }, async () => {
      while (done < 12000) { done++; await sdk.get("bench-k"); }
    }));
  },
  raw: async () => {
    let done = 0;
    await Promise.all(Array.from({ length: 64 }, async () => {
      while (done < 12000) { done++; await raw.op(GET_F); }
    }));
  },
});
const pool = await PoolV2.create({ host, port, size: 8, decode: "utf8" });
const rawPool = await Promise.all(Array.from({ length: 8 }, () => RawV2.open()));
await compare("pool 8 conns, 64 workers GET", 12000, {
  sdk: async () => {
    let done = 0;
    await Promise.all(Array.from({ length: 64 }, async () => {
      while (done < 12000) { done++; await pool.get("bench-k"); }
    }));
  },
  raw: async () => {
    let done = 0, i = 0;
    await Promise.all(Array.from({ length: 64 }, async () => {
      const c = rawPool[i++ % 8];
      while (done < 12000) { done++; await c.op(GET_F); }
    }));
  },
});
await pool.close();
for (const c of rawPool) c.close();
raw.close(); await sdk.close(); await v1?.close();
mockV2?.child.kill(); mockV1?.child.kill();
console.log("\ndone. Ceilings: 2-CPU VM shared with other lanes; mock server is Node single-thread per process.");
