// Publish-path benchmark: adapter vs both raw baselines.
//
//   adapter       Beat.publishUpdate (envelope + Hocuspocus sync
//                 framing around the update, BEAT SDK auto-batch)
//   raw per-op    beat-js publish, autoBatch off — one frame and
//                 one round trip per op, the naive client shape
//   raw batched   beat-js BatchV2, 256 publishes per BATCH
//                 envelope — the competent same-shape raw client
//
// Same payload sizes for all three (the update/payload bytes);
// the adapter's wire message is larger by its framing, reported
// below. Sequential = await each op. Burst = waves of 256
// concurrent ops. 5 reps per cell, modes rotated per rep;
// ops/s is the median rep, p50/p99 pool all reps. A raw
// subscriber on the channel counts deliveries; losses are
// reported, not hidden. This measures the publish path only —
// no Yjs apply on the receiving side.
//
// Loopback, beat-zig --no-wal, client and server on the same
// VM: absolute numbers move with VM contention; compare modes
// within one run only.

import { spawn } from "node:child_process";
import fs from "node:fs";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { BatchV2, connectV2 } from "beat-js";
import { OutgoingMessage } from "@hocuspocus/server";
import { Beat } from "../src/index.js";

const here = path.dirname(fileURLToPath(import.meta.url));
const beatBin = path.resolve(here, "../../../zig/zig-out/bin/beat-zig");
const DOC = "bench-doc";
const WAVE = 256;
const REPS = 5;
const SHAPES = [
  { name: "sequential", payload: 256, ops: 6144 },
  { name: "sequential", payload: 4096, ops: 4096 },
  { name: "burst-256", payload: 256, ops: 8192 },
  { name: "burst-256", payload: 4096, ops: 4096 },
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
  const dataDir = fs.mkdtempSync(path.join(os.tmpdir(), "beat-hocuspocus-bench-"));
  const server = spawn(
    beatBin,
    ["--port", String(port), "--no-wal", "--data-dir", dataDir],
    { stdio: ["ignore", "ignore", "pipe"] },
  );
  let serverLog = "";
  server.stderr.on("data", (chunk) => (serverLog += chunk));

  const extension = new Beat({
    port,
    prefix: "bench",
    identifier: "bench-a",
    resyncCheckMs: 0,
    onError: (err, context) => console.error(context, err),
  });
  const channel = extension.documentChannel(DOC);

  let received = 0;
  let gaps = 0;
  const counterOpts = { host: "127.0.0.1", port, onGap: () => gaps++ };
  const counter = await connectV2(counterOpts).catch(async (err) => {
    // Server may not be listening yet; retry briefly.
    for (let i = 0; i < 50; i++) {
      await new Promise((resolve) => setTimeout(resolve, 100));
      try {
        return await connectV2(counterOpts);
      } catch {}
    }
    throw err;
  });
  await counter.subscribe(channel, () => received++);
  const rawPerOp = await connectV2({ host: "127.0.0.1", port, autoBatch: false });
  const rawBatched = await connectV2({ host: "127.0.0.1", port });
  await extension.ensureClients();

  async function drain(expected) {
    const deadline = Date.now() + 5_000;
    while (received < expected && Date.now() < deadline) {
      await new Promise((resolve) => setTimeout(resolve, 5));
    }
    return received;
  }

  // One run of one mode; returns { opsPerSec, latenciesMs, lost }.
  async function run(mode, shape) {
    const payload = Buffer.alloc(shape.payload, 0x61);
    if (gaps > 0) {
      // Slow-consumer GAP closed the counter connection; the SDK
      // resubscribes on reconnect. Without this, every later run
      // would silently lose all deliveries.
      gaps = 0;
      await counter.reconnect().catch(() => {});
      await new Promise((resolve) => setTimeout(resolve, 100));
    }
    received = 0;
    const latencies = [];
    const started = performance.now();
    if (mode === "raw-batched") {
      const batch = new BatchV2();
      for (let i = 0; i < WAVE; i++) batch.publish(channel, payload);
      for (let done = 0; done < shape.ops; done += WAVE) {
        const batchStart = performance.now();
        await rawBatched.batch(batch);
        const elapsed = performance.now() - batchStart;
        // Every op in the batch experiences the batch latency.
        for (let i = 0; i < WAVE; i++) latencies.push(elapsed);
      }
    } else {
      const publish =
        mode === "adapter"
          ? () => extension.publishUpdate(DOC, payload)
          : () => rawPerOp.publish(channel, payload);
      if (shape.name === "sequential") {
        for (let i = 0; i < shape.ops; i++) {
          const opStart = performance.now();
          await publish();
          latencies.push(performance.now() - opStart);
        }
      } else {
        for (let done = 0; done < shape.ops; done += WAVE) {
          const waveStart = performance.now();
          await Promise.all(
            Array.from({ length: WAVE }, () =>
              publish().then(() => latencies.push(performance.now() - waveStart)),
            ),
          );
        }
      }
    }
    const elapsedSec = (performance.now() - started) / 1000;
    const delivered = await drain(shape.ops);
    return {
      opsPerSec: shape.ops / elapsedSec,
      latencies,
      lost: shape.ops - delivered,
      gaps,
    };
  }

  const modes = ["adapter", "raw-per-op", "raw-batched"];
  const results = new Map(); // shapeKey -> mode -> {rates, latencies, lost}
  for (const shape of SHAPES) {
    const key = `${shape.name}/${shape.payload}`;
    results.set(key, new Map(modes.map((mode) => [mode, { rates: [], latencies: [], lost: 0, gaps: 0 }])));
    for (const mode of modes) await run(mode, { ...shape, ops: shape.name === "sequential" ? 512 : 2048 }); // warmup
    for (let rep = 0; rep < REPS; rep++) {
      const order = modes.map((_, i) => modes[(i + rep) % modes.length]);
      for (const mode of order) {
        const result = await run(mode, shape);
        const cell = results.get(key).get(mode);
        cell.rates.push(result.opsPerSec);
        cell.latencies.push(...result.latencies);
        cell.lost += result.lost;
        cell.gaps += result.gaps;
      }
    }
  }

  const framing = (payload) =>
    new OutgoingMessage(DOC)
      .createSyncMessage()
      .writeUpdate(Buffer.alloc(payload))
      .toUint8Array().length +
    2 +
    Buffer.byteLength(extension.configuration.identifier);

  console.log(
    `node ${process.version}, ${os.cpus().length} cpus (${os.cpus()[0]?.model ?? "?"}), ` +
      `beat ${counter.hello?.serverVersion}, loopback, --no-wal, 1 subscriber`,
  );
  console.log(
    `adapter wire bytes: 256B update -> ${framing(256)}B, 4KiB update -> ${framing(4096)}B ` +
      `(raw baselines publish exactly 256B / 4096B)`,
  );
  console.log("");
  console.log("| shape | payload | adapter ops/s | raw per-op ops/s | raw batched ops/s | adapter vs per-op | adapter vs batched |");
  console.log("|---|---:|---:|---:|---:|---:|---:|");
  for (const shape of SHAPES) {
    const key = `${shape.name}/${shape.payload}`;
    const rate = (mode) => median(results.get(key).get(mode).rates);
    console.log(
      `| ${shape.name} | ${shape.payload}B | ${Math.round(rate("adapter")).toLocaleString()} | ` +
        `${Math.round(rate("raw-per-op")).toLocaleString()} | ${Math.round(rate("raw-batched")).toLocaleString()} | ` +
        `${(rate("adapter") / rate("raw-per-op")).toFixed(2)}x | ${(rate("adapter") / rate("raw-batched")).toFixed(2)}x |`,
    );
  }
  console.log("");
  console.log("| shape | payload | mode | p50 ms | p99 ms | lost | subscriber gaps |");
  console.log("|---|---:|---|---:|---:|---:|---:|");
  for (const shape of SHAPES) {
    const key = `${shape.name}/${shape.payload}`;
    for (const mode of modes) {
      const cell = results.get(key).get(mode);
      const sorted = [...cell.latencies].sort((a, b) => a - b);
      console.log(
        `| ${shape.name} | ${shape.payload}B | ${mode} | ${percentile(sorted, 50).toFixed(3)} | ` +
          `${percentile(sorted, 99).toFixed(3)} | ${cell.lost} | ${cell.gaps} |`,
      );
    }
  }

  await extension.destroy();
  await Promise.all([counter.close(), rawPerOp.close(), rawBatched.close()]);
  server.kill("SIGTERM");
  fs.rmSync(dataDir, { recursive: true, force: true });
  if (serverLog && process.env.BENCH_VERBOSE) console.error(serverLog);
}

await main();
