// Driver benchmark: adapter vs both raw baselines, within one run.
//
//   adapter          createStorage + beat driver, defaults (watch
//                    on: every set also publishes a watch event,
//                    issued same-tick so the SDK coalesces it with
//                    the write)
//   adapter-no-watch same, watch: false (isolates the publish cost)
//   raw per-op       beat-js set/get, autoBatch off — one frame and
//                    one round trip per op, the naive client shape
//   raw batched      beat-js BatchV2, 256 sets/gets per BATCH
//                    envelope, batches issued sequentially — the
//                    competent same-shape raw client. Its latency
//                    row is whole-batch latency per op.
//
// Plus a bulk shape: adapter setItems/getItems (256 items per call)
// vs raw MSET/MGET vs raw BatchV2. Bulk ops/s counts items.
//
// Same payload bytes for every mode; keys rotate over a 4096-key
// pool so no mode rides the SDK's single-key prepared-frame cache.
// Sequential = await each op. Burst = waves of 256 concurrent ops.
// 5 reps per cell, modes rotated per rep; ops/s is the median rep,
// p50/p99 pool all reps. Loopback, beat-zig --no-wal, client and
// server on the same VM: absolute numbers move with VM contention;
// compare modes within one run only.

import { spawn } from "node:child_process";
import fs from "node:fs";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { createStorage } from "unstorage";
import { BatchV2, connectV2 } from "beat-js";
import beatDriver from "../src/index.js";

const here = path.dirname(fileURLToPath(import.meta.url));
const beatBin = path.resolve(here, "../../../zig/zig-out/bin/beat-zig");
const WAVE = 256;
const REPS = 5;
const KEY_POOL = 4096;
const SHAPES = [
  { name: "set sequential", op: "set", burst: false, payload: 256, ops: 4096 },
  { name: "set sequential", op: "set", burst: false, payload: 4096, ops: 4096 },
  { name: "get sequential", op: "get", burst: false, payload: 256, ops: 4096 },
  { name: "get sequential", op: "get", burst: false, payload: 4096, ops: 4096 },
  { name: "set burst-256", op: "set", burst: true, payload: 256, ops: 8192 },
  { name: "set burst-256", op: "set", burst: true, payload: 4096, ops: 4096 },
  { name: "get burst-256", op: "get", burst: true, payload: 256, ops: 8192 },
  { name: "get burst-256", op: "get", burst: true, payload: 4096, ops: 4096 },
];
const BULK = [
  { name: "setItems bulk-256", op: "set", payload: 256, calls: 64 },
  { name: "setItems bulk-256", op: "set", payload: 4096, calls: 32 },
  { name: "getItems bulk-256", op: "get", payload: 256, calls: 64 },
  { name: "getItems bulk-256", op: "get", payload: 4096, calls: 32 },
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
  const dataDir = fs.mkdtempSync(path.join(os.tmpdir(), "beat-unstorage-bench-"));
  const server = spawn(
    beatBin,
    ["--port", String(port), "--no-wal", "--data-dir", dataDir],
    { stdio: ["ignore", "ignore", "pipe"] },
  );
  let serverLog = "";
  server.stderr.on("data", (chunk) => (serverLog += chunk));

  const connect = async (opts) => {
    for (let i = 0; i < 50; i++) {
      try {
        return await connectV2({ host: "127.0.0.1", port, ...opts });
      } catch {
        await new Promise((resolve) => setTimeout(resolve, 100));
      }
    }
    throw new Error(`beat-zig never listened:\n${serverLog}`);
  };

  const adapterDriver = beatDriver({ port, base: "bench" });
  const adapter = createStorage({ driver: adapterDriver });
  const adapterNoWatchDriver = beatDriver({
    port,
    base: "bench-nowatch",
    watch: false,
  });
  const adapterNoWatch = createStorage({ driver: adapterNoWatchDriver });
  const rawPerOp = await connect({ autoBatch: false });
  const rawBatched = await connect({});
  await adapterDriver.getInstance();
  await adapterNoWatchDriver.getInstance();

  const keyAt = (i) => `k:${i % KEY_POOL}`;
  // Prefill every namespace at both payload sizes for the get shapes.
  for (const payload of [256, 4096]) {
    const value = "a".repeat(payload);
    await adapter.setItems(
      Array.from({ length: KEY_POOL }, (_, i) => ({
        key: `p${payload}:${keyAt(i)}`,
        value,
      })),
    );
    await adapterNoWatch.setItems(
      Array.from({ length: KEY_POOL }, (_, i) => ({
        key: `p${payload}:${keyAt(i)}`,
        value,
      })),
    );
    for (let i = 0; i < KEY_POOL; i += WAVE) {
      const batch = new BatchV2();
      for (let j = i; j < i + WAVE; j++) {
        batch.set(`bench-raw:p${payload}:${keyAt(j)}`, value);
      }
      await rawBatched.batch(batch);
    }
  }

  // One run of one mode for one shape. Returns { opsPerSec, latencies }.
  async function run(mode, shape) {
    const value = "a".repeat(shape.payload);
    const aKey = (i) => `p${shape.payload}:${keyAt(i)}`;
    const rKey = (i) => `bench-raw:p${shape.payload}:${keyAt(i)}`;
    const latencies = [];
    const started = performance.now();

    if (mode === "raw-batched") {
      for (let i = 0; i < shape.ops; i += WAVE) {
        const batch = new BatchV2();
        for (let j = i; j < i + WAVE; j++) {
          if (shape.op === "set") batch.set(rKey(j), value);
          else batch.get(rKey(j));
        }
        const t0 = performance.now();
        const results = await rawBatched.batch(batch);
        const dt = performance.now() - t0;
        if (results.some((r) => !r.ok)) throw new Error("raw batch failed");
        for (let j = 0; j < WAVE; j++) latencies.push(dt);
      }
    } else {
      const one = (i) => {
        if (mode === "adapter") {
          return shape.op === "set"
            ? adapter.setItem(aKey(i), value)
            : adapter.getItem(aKey(i));
        }
        if (mode === "adapter-no-watch") {
          return shape.op === "set"
            ? adapterNoWatch.setItem(aKey(i), value)
            : adapterNoWatch.getItem(aKey(i));
        }
        return shape.op === "set"
          ? rawPerOp.set(rKey(i), value)
          : rawPerOp.get(rKey(i));
      };
      if (shape.burst) {
        for (let i = 0; i < shape.ops; i += WAVE) {
          await Promise.all(
            Array.from({ length: WAVE }, (_, j) => {
              const t0 = performance.now();
              return one(i + j).then(() => latencies.push(performance.now() - t0));
            }),
          );
        }
      } else {
        for (let i = 0; i < shape.ops; i++) {
          const t0 = performance.now();
          await one(i);
          latencies.push(performance.now() - t0);
        }
      }
    }
    const elapsed = (performance.now() - started) / 1000;
    return { opsPerSec: shape.ops / elapsed, latencies };
  }

  async function runBulk(mode, shape) {
    const value = "a".repeat(shape.payload);
    const items = Array.from({ length: WAVE }, (_, i) => ({
      key: `p${shape.payload}:${keyAt(i)}`,
      value,
    }));
    const rawKeys = items.map((item) => `bench-raw:${item.key}`);
    const latencies = [];
    const started = performance.now();
    for (let call = 0; call < shape.calls; call++) {
      const t0 = performance.now();
      if (mode === "adapter") {
        if (shape.op === "set") await adapter.setItems(items);
        else await adapter.getItems(items.map((item) => item.key));
      } else if (mode === "adapter-no-watch") {
        if (shape.op === "set") await adapterNoWatch.setItems(items);
        else await adapterNoWatch.getItems(items.map((item) => item.key));
      } else if (mode === "raw-mset-mget") {
        if (shape.op === "set") {
          await rawBatched.mSet(rawKeys.map((key) => [key, value]));
        } else {
          await rawBatched.mGet(rawKeys);
        }
      } else {
        const batch = new BatchV2();
        for (const key of rawKeys) {
          if (shape.op === "set") batch.set(key, value);
          else batch.get(key);
        }
        await rawBatched.batch(batch);
      }
      latencies.push(performance.now() - t0);
    }
    const elapsed = (performance.now() - started) / 1000;
    return { opsPerSec: (shape.calls * WAVE) / elapsed, latencies };
  }

  async function measure(modes, shape, runner) {
    // Warmup one short pass per mode, then REPS rotated reps.
    for (const mode of modes) {
      await runner(mode, { ...shape, ops: WAVE, calls: 2 });
    }
    const perMode = new Map(
      modes.map((mode) => [mode, { rates: [], latencies: [] }]),
    );
    for (let rep = 0; rep < REPS; rep++) {
      const rotated = modes.map((_, i) => modes[(i + rep) % modes.length]);
      for (const mode of rotated) {
        const result = await runner(mode, shape);
        perMode.get(mode).rates.push(result.opsPerSec);
        perMode.get(mode).latencies.push(...result.latencies);
      }
    }
    const out = {};
    for (const mode of modes) {
      const { rates, latencies } = perMode.get(mode);
      latencies.sort((a, b) => a - b);
      out[mode] = {
        opsPerSec: Math.round(median(rates)),
        p50: percentile(latencies, 50),
        p99: percentile(latencies, 99),
      };
    }
    return out;
  }

  console.log(
    `node ${process.version}, beat-zig --no-wal loopback, ` +
      `${REPS} reps, median ops/s, pooled p50/p99`,
  );

  const modes = ["adapter", "adapter-no-watch", "raw-per-op", "raw-batched"];
  for (const shape of SHAPES) {
    const r = await measure(modes, shape, run);
    console.log(
      `\n${shape.name} ${shape.payload}B (${shape.ops} ops/rep)`,
    );
    for (const mode of modes) {
      const ratio =
        mode === "adapter"
          ? ` vs per-op ${(r.adapter.opsPerSec / r["raw-per-op"].opsPerSec).toFixed(2)}x` +
            ` vs batched ${(r.adapter.opsPerSec / r["raw-batched"].opsPerSec).toFixed(2)}x`
          : "";
      console.log(
        `  ${mode.padEnd(17)} ${String(r[mode].opsPerSec).padStart(8)} ops/s` +
          `  p50 ${r[mode].p50.toFixed(3)}ms  p99 ${r[mode].p99.toFixed(3)}ms${ratio}`,
      );
    }
  }

  const bulkModes = ["adapter", "adapter-no-watch", "raw-mset-mget", "raw-batched"];
  for (const shape of BULK) {
    const r = await measure(bulkModes, shape, runBulk);
    console.log(
      `\n${shape.name} ${shape.payload}B (${shape.calls} calls x ${WAVE} items/rep, ops/s = items/s, latency = per call)`,
    );
    for (const mode of bulkModes) {
      const ratio =
        mode === "adapter"
          ? ` vs mset/mget ${(r.adapter.opsPerSec / r["raw-mset-mget"].opsPerSec).toFixed(2)}x` +
            ` vs batched ${(r.adapter.opsPerSec / r["raw-batched"].opsPerSec).toFixed(2)}x`
          : "";
      console.log(
        `  ${mode.padEnd(17)} ${String(r[mode].opsPerSec).padStart(8)} items/s` +
          `  p50 ${r[mode].p50.toFixed(3)}ms  p99 ${r[mode].p99.toFixed(3)}ms${ratio}`,
      );
    }
  }

  // Correctness spot-check after the beating.
  const check = await adapter.getItem("p256:k:7");
  if (check !== "a".repeat(256)) throw new Error("post-bench value mismatch");
  console.log("\npost-bench spot-check ok");

  await adapterDriver.dispose();
  await adapterNoWatchDriver.dispose();
  await rawPerOp.close();
  await rawBatched.close();
  server.kill("SIGTERM");
  fs.rmSync(dataDir, { recursive: true, force: true });
}

await main();
