// Adapter vs both raw baselines, same run, same payloads.
//
//   adapter       Keyv (real keyv 6.2) over KeyvBeat: serialize
//                 envelope + namespace prefix + BEAT op. This is
//                 the user path, envelope bytes included.
//   raw per-op    beat-js get/set, autoBatch off, storing the
//                 exact envelope string the adapter stored, so
//                 wire bytes match. One frame + round trip/op.
//   raw batched   beat-js BatchV2, 256 get/set sub-ops per
//                 BATCH envelope — the competent raw client.
//
// Shapes: sequential (await each op) and burst-256 (waves of
// 256 concurrent ops) for get and set at 256 B / 4 KiB user
// values, plus batch-256 getMany/setMany (adapter Keyv
// getMany/setMany vs 256 sequential raw ops vs raw MGET/MSET).
// 5 reps per cell, modes rotated per rep; ops/s is the median
// rep, p50/p99 pool all reps. Keys rotate over 256 keys.
//
// Server mode: single (--workers 1, one epoll reactor) +
// --no-wal ephemeral — the light cache-sidecar shape this
// adapter is pitched for, not BEAT's multi-core mode. Loopback,
// client and server on the same VM: absolute numbers move with
// VM contention; compare modes within one run only. BEAT_BIN
// overrides the server binary.

import { spawn } from "node:child_process";
import fs from "node:fs";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { BatchV2, connectV2 } from "beat-js";
import KeyvBeat, { createKeyv } from "../src/index.js";

const here = path.dirname(fileURLToPath(import.meta.url));
const beatBin =
  process.env.BEAT_BIN ??
  path.resolve(here, "../../../zig/zig-out/bin/beat-zig");
const WAVE = 256;
const REPS = 5;
const SHAPES = [
  { name: "sequential", op: "get", payload: 256, ops: 6144 },
  { name: "sequential", op: "set", payload: 256, ops: 6144 },
  { name: "sequential", op: "get", payload: 4096, ops: 4096 },
  { name: "sequential", op: "set", payload: 4096, ops: 4096 },
  { name: "burst-256", op: "get", payload: 256, ops: 8192 },
  { name: "burst-256", op: "set", payload: 256, ops: 8192 },
  { name: "burst-256", op: "get", payload: 4096, ops: 4096 },
  { name: "burst-256", op: "set", payload: 4096, ops: 4096 },
];
const MANY_SHAPES = [
  { op: "getMany", payload: 256, rounds: 32 },
  { op: "setMany", payload: 256, rounds: 32 },
  { op: "getMany", payload: 4096, rounds: 16 },
  { op: "setMany", payload: 4096, rounds: 16 },
];

async function freePort() {
  return new Promise((resolve, reject) => {
    const probe = net.createServer();
    probe.once("error", reject);
    probe.listen(0, "127.0.0.1", () => {
      const { port } = probe.address();
      probe.close(() => resolve(port));
    });
  });
}

const percentile = (sorted, p) =>
  sorted[Math.min(sorted.length - 1, Math.floor((p / 100) * sorted.length))];
const median = (values) => [...values].sort((a, b) => a - b)[values.length >> 1];

async function main() {
  const port = await freePort();
  const dataDir = fs.mkdtempSync(path.join(os.tmpdir(), "beat-keyv-bench-"));
  const server = spawn(
    beatBin,
    ["--port", String(port), "--workers", "1", "--no-wal", "--data-dir", dataDir],
    { stdio: ["ignore", "ignore", "pipe"] },
  );
  let serverLog = "";
  server.stderr.on("data", (chunk) => (serverLog += chunk));

  const keyv = createKeyv({ port }, { namespace: "bench" });
  const rawPerOp = await connectV2({ host: "127.0.0.1", port, autoBatch: false, decode: "utf8" }).catch(
    async (err) => {
      for (let i = 0; i < 50; i++) {
        await new Promise((resolve) => setTimeout(resolve, 100));
        try {
          return await connectV2({ host: "127.0.0.1", port, autoBatch: false, decode: "utf8" });
        } catch {}
      }
      throw err;
    },
  );
  const rawBatched = await connectV2({ host: "127.0.0.1", port, decode: "utf8" });

  const keys = Array.from({ length: WAVE }, (_, i) => `k${i}`);
  const rawKeys = keys.map((key) => `bench::${key}`);

  // The exact stored envelope for a payload size, captured from
  // a real adapter write so raw modes move identical bytes.
  async function envelopeFor(payload) {
    const value = "x".repeat(payload);
    await keyv.set(keys[0], value);
    const envelope = await rawPerOp.get(rawKeys[0]);
    return { value, envelope };
  }

  async function run(mode, shape) {
    const { value, envelope } = await envelopeFor(shape.payload);
    // Seed every key so gets hit.
    await keyv.setMany(keys.map((key) => ({ key, value })));
    let checked = 0;
    const latencies = [];
    const started = performance.now();
    if (mode === "raw-batched") {
      const batch = new BatchV2();
      for (let i = 0; i < WAVE; i++) {
        if (shape.op === "get") batch.get(rawKeys[i]);
        else batch.set(rawKeys[i], envelope);
      }
      for (let done = 0; done < shape.ops; done += WAVE) {
        const batchStart = performance.now();
        const results = await rawBatched.batch(batch);
        const elapsed = performance.now() - batchStart;
        if (shape.op === "get" && results[0].value !== envelope)
          throw new Error("raw-batched get mismatch");
        checked++;
        for (let i = 0; i < WAVE; i++) latencies.push(elapsed);
      }
    } else {
      let n = 0;
      const one = () => {
        const i = n++ % WAVE;
        if (mode === "adapter")
          return shape.op === "get" ? keyv.get(keys[i]) : keyv.set(keys[i], value);
        return shape.op === "get"
          ? rawPerOp.get(rawKeys[i])
          : rawPerOp.set(rawKeys[i], envelope);
      };
      if (shape.name === "sequential") {
        for (let i = 0; i < shape.ops; i++) {
          const opStart = performance.now();
          const result = await one();
          latencies.push(performance.now() - opStart);
          if (shape.op === "get" && result !== (mode === "adapter" ? value : envelope))
            throw new Error(`${mode} get mismatch`);
        }
      } else {
        for (let done = 0; done < shape.ops; done += WAVE) {
          const waveStart = performance.now();
          await Promise.all(
            Array.from({ length: WAVE }, () =>
              one().then(() => latencies.push(performance.now() - waveStart)),
            ),
          );
        }
      }
    }
    const elapsedSec = (performance.now() - started) / 1000;
    return { opsPerSec: shape.ops / elapsedSec, latencies };
  }

  async function runMany(mode, shape) {
    const { value, envelope } = await envelopeFor(shape.payload);
    await keyv.setMany(keys.map((key) => ({ key, value })));
    const entries = keys.map((key) => ({ key, value }));
    const pairs = rawKeys.map((key) => [key, envelope]);
    const latencies = []; // per 256-key round
    const started = performance.now();
    for (let round = 0; round < shape.rounds; round++) {
      const roundStart = performance.now();
      if (mode === "adapter") {
        const result =
          shape.op === "getMany" ? await keyv.getMany(keys) : await keyv.setMany(entries);
        if (shape.op === "getMany" && result[0] !== value)
          throw new Error("adapter getMany mismatch");
      } else if (mode === "raw-batched") {
        const result =
          shape.op === "getMany"
            ? await rawBatched.mGet(rawKeys)
            : await rawBatched.mSet(pairs);
        if (shape.op === "getMany" && result[0] !== envelope)
          throw new Error("raw mGet mismatch");
      } else {
        // raw per-op: 256 sequential ops, the naive client shape.
        for (let i = 0; i < WAVE; i++) {
          if (shape.op === "getMany") await rawPerOp.get(rawKeys[i]);
          else await rawPerOp.set(rawKeys[i], envelope);
        }
      }
      latencies.push(performance.now() - roundStart);
    }
    const elapsedSec = (performance.now() - started) / 1000;
    return { opsPerSec: (shape.rounds * WAVE) / elapsedSec, latencies };
  }

  const modes = ["adapter", "raw-per-op", "raw-batched"];
  async function measure(shapes, runFn, warmup) {
    const results = new Map();
    for (const shape of shapes) {
      const key = `${shape.name ?? "batch-256"} ${shape.op}/${shape.payload}`;
      results.set(
        key,
        new Map(modes.map((mode) => [mode, { rates: [], latencies: [] }])),
      );
      for (const mode of modes) await runFn(mode, warmup(shape));
      for (let rep = 0; rep < REPS; rep++) {
        const order = modes.map((_, i) => modes[(i + rep) % modes.length]);
        for (const mode of order) {
          const result = await runFn(mode, shape);
          const cell = results.get(key).get(mode);
          cell.rates.push(result.opsPerSec);
          cell.latencies.push(...result.latencies);
        }
      }
    }
    return results;
  }

  const results = await measure(SHAPES, run, (shape) => ({
    ...shape,
    ops: shape.name === "sequential" ? 512 : 2048,
  }));
  const manyResults = await measure(MANY_SHAPES, runMany, (shape) => ({
    ...shape,
    rounds: 4,
  }));

  const env256 = (await envelopeFor(256)).envelope.length;
  const env4096 = (await envelopeFor(4096)).envelope.length;
  console.log(
    `node ${process.version}, ${os.cpus().length} cpus (${os.cpus()[0]?.model ?? "?"}), ` +
      `beat ${rawPerOp.hello?.serverVersion}, single mode (--workers 1) + --no-wal, loopback`,
  );
  console.log(
    `stored envelope bytes: 256B value -> ${env256}B, 4KiB value -> ${env4096}B ` +
      `(raw baselines store the identical envelope; adapter keys carry the "bench::" prefix)`,
  );
  console.log("");
  console.log("| shape | op | payload | adapter ops/s | raw per-op ops/s | raw batched ops/s | adapter vs per-op | adapter vs batched |");
  console.log("|---|---|---:|---:|---:|---:|---:|---:|");
  const printRows = (shapes, res) => {
    for (const shape of shapes) {
      const key = `${shape.name ?? "batch-256"} ${shape.op}/${shape.payload}`;
      const rate = (mode) => median(res.get(key).get(mode).rates);
      console.log(
        `| ${shape.name ?? "batch-256"} | ${shape.op} | ${shape.payload}B | ${Math.round(rate("adapter")).toLocaleString()} | ` +
          `${Math.round(rate("raw-per-op")).toLocaleString()} | ${Math.round(rate("raw-batched")).toLocaleString()} | ` +
          `${(rate("adapter") / rate("raw-per-op")).toFixed(2)}x | ${(rate("adapter") / rate("raw-batched")).toFixed(2)}x |`,
      );
    }
  };
  printRows(SHAPES, results);
  printRows(MANY_SHAPES, manyResults);
  console.log("");
  console.log("| shape | op | payload | mode | p50 ms | p99 ms |");
  console.log("|---|---|---:|---|---:|---:|");
  const printLatency = (shapes, res) => {
    for (const shape of shapes) {
      const key = `${shape.name ?? "batch-256"} ${shape.op}/${shape.payload}`;
      for (const mode of modes) {
        const sorted = [...res.get(key).get(mode).latencies].sort((a, b) => a - b);
        console.log(
          `| ${shape.name ?? "batch-256"} | ${shape.op} | ${shape.payload}B | ${mode} | ` +
            `${percentile(sorted, 50).toFixed(3)} | ${percentile(sorted, 99).toFixed(3)} |`,
        );
      }
    }
  };
  printLatency(SHAPES, results);
  printLatency(MANY_SHAPES, manyResults);
  console.log("");
  console.log("batch-256 latency is per 256-key round; other rows are per op");
  console.log("(raw-batched per-op latency = whole-batch latency).");

  await keyv.disconnect();
  await Promise.all([rawPerOp.close(), rawBatched.close()]);
  server.kill("SIGTERM");
  fs.rmSync(dataDir, { recursive: true, force: true });
  if (serverLog && process.env.BENCH_VERBOSE) console.error(serverLog);
}

await main();
