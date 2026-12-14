// Broker-path isolation: 1 publisher -> 3 subscribers, 100B payload,
// pipelined publishes. This is the exact fanout an adapter broadcast
// does between nodes, without Socket.IO per-client encode cost.
import { spawn } from "node:child_process";
import net from "node:net";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { createClient } from "redis";
import { connectV2 } from "beat-js/v2";

const BEAT_BIN = process.env.BEAT_BIN ??
  `${process.env.HOME}/workspace/beat-ultra-server/zig/zig-out/bin/beat-zig`;
const wait = (ms) => new Promise((r) => setTimeout(r, ms));
async function waitPort(port) {
  for (let i = 0; i < 100; i++) {
    const ok = await new Promise((res) => {
      const s = net.connect(port, "127.0.0.1");
      s.once("connect", () => { s.destroy(); res(true); });
      s.once("error", () => res(false));
    });
    if (ok) return; await wait(100);
  }
  throw new Error("port never opened");
}
const N = Number(process.env.SIO_BURST_N ?? 50000), payload = Buffer.alloc(100, 0x78);

const dataDir = fs.mkdtempSync(path.join(os.tmpdir(), "sio-pub-beat-"));
const beat = spawn(BEAT_BIN, ["--port", "16558", "--data-dir", dataDir, "--no-wal"], { stdio: "inherit" });
const redis = spawn("redis-server", ["--port", "16382", "--save", "", "--appendonly", "no", "--protected-mode", "no", "--dir", dataDir], { stdio: "inherit" });
try {
  await waitPort(16558); await waitPort(16382);
  // BEAT
  {
    let got = 0;
    const subs = [];
    for (let i = 0; i < 3; i++) {
      const c = await connectV2({ addr: "127.0.0.1:16558", maxPending: 0 });
      await c.subscribe("sio-bench", () => got++, { maxQueue: 0 });
      subs.push(c);
    }
    const pub = await connectV2({ addr: "127.0.0.1:16558", maxPending: 0 });
    const t0 = Date.now();
    const jobs = [];
    for (let i = 0; i < N; i++) jobs.push(pub.publish("sio-bench", payload));
    await Promise.all(jobs);
    const pubMs = Date.now() - t0;
    while (got < N * 3 && Date.now() - t0 < 30000) await wait(50);
    console.log(JSON.stringify({ broker: "beat", publishes: N, subscribers: 3, delivered: got,
      publishPerSec: Math.round(N / (pubMs / 1000)),
      deliveriesPerSec: Math.round(got / ((Date.now() - t0) / 1000)) }));
    await pub.close(); for (const c of subs) await c.close();
  }
  // Redis
  {
    let got = 0;
    const subs = [];
    for (let i = 0; i < 3; i++) {
      const c = createClient({ url: "redis://127.0.0.1:16382" });
      await c.connect();
      await c.subscribe("sio-bench", () => got++, true);
      subs.push(c);
    }
    const pub = createClient({ url: "redis://127.0.0.1:16382" });
    await pub.connect();
    const t0 = Date.now();
    const jobs = [];
    for (let i = 0; i < N; i++) jobs.push(pub.publish("sio-bench", payload));
    await Promise.all(jobs);
    const pubMs = Date.now() - t0;
    while (got < N * 3 && Date.now() - t0 < 30000) await wait(50);
    console.log(JSON.stringify({ broker: "redis", publishes: N, subscribers: 3, delivered: got,
      publishPerSec: Math.round(N / (pubMs / 1000)),
      deliveriesPerSec: Math.round(got / ((Date.now() - t0) / 1000)) }));
    await pub.quit(); for (const c of subs) await c.quit();
  }
} finally { beat.kill("SIGKILL"); redis.kill("SIGKILL"); }
