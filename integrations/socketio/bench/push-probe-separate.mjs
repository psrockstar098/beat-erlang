// Probe: 50k burst to v2 subscribers in SEPARATE processes (the real
// Socket.IO topology: publisher node != receiving nodes), vs the
// same-process push-probe.mjs where publisher+subscribers share one
// event loop. Reports delivered/expected, gaps, closed per subscriber.
import { spawn, fork } from "node:child_process";
import { connectV2 } from "beat-js/v2";

if (process.env.SUB_CHILD) {
  const N = Number(process.env.N);
  let got = 0, gaps = 0, errors = 0;
  const c = await connectV2({
    addr: "127.0.0.1:16560", maxPending: 0,
    onPushError: () => errors++, onGap: () => gaps++,
  });
  await c.subscribe("burst-sep", () => got++, { maxQueue: 0 });
  process.send({ type: "ready" });
  const iv = setInterval(() => {
    process.send({ type: "report", got, gaps, errors, closed: c.closed });
    if (got >= N || c.closed) { clearInterval(iv); }
  }, 250);
} else {
  const BEAT_BIN = process.env.BEAT_BIN ??
    `${process.env.HOME}/workspace/beat-ultra-server/zig/zig-out/bin/beat-zig`;
  const N = Number(process.env.N ?? 50000);
  const SUBS = Number(process.env.SUBS ?? 3);
  const beatArgs = ["--port", "16560", "--data-dir", "/tmp/sio-sep-beat"];
  if (!process.env.WAL) beatArgs.push("--no-wal");
  if (process.env.WORKERS) beatArgs.push("--workers", process.env.WORKERS);
  if (process.env.PUSH_QUEUE_BYTES) beatArgs.push("--push-queue-bytes", process.env.PUSH_QUEUE_BYTES);
  if (process.env.PUSH_TOTAL_BYTES) beatArgs.push("--push-total-bytes", process.env.PUSH_TOTAL_BYTES);
  const beat = spawn(BEAT_BIN, beatArgs, { stdio: "ignore" });
  const wait = (ms) => new Promise((r) => setTimeout(r, ms));
  try {
    await wait(800);
    const kids = [];
    for (let i = 0; i < SUBS; i++) {
      const k = fork(new URL(import.meta.url).pathname, [], {
        env: { ...process.env, SUB_CHILD: "1", N: String(N) },
        stdio: ["ignore", "inherit", "inherit", "ipc"],
      });
      k.last = { got: 0, gaps: 0, errors: 0, closed: false };
      k.on("message", (m) => { if (m.type === "report") k.last = m; });
      k.ready = new Promise((res) => k.once("message", res));
      kids.push(k);
    }
    await Promise.all(kids.map((k) => k.ready));
    const pub = await connectV2({ addr: "127.0.0.1:16560", maxPending: 0 });
    const payload = Buffer.alloc(100, 0x78);
    const t0 = Date.now();
    const chunk = Number(process.env.CHUNK ?? 0);
    let acks = [];
    if (chunk > 0) {
      for (let i = 0; i < N; i += chunk) {
        const jobs = [];
        for (let j = i; j < Math.min(N, i + chunk); j++) jobs.push(pub.publish("burst-sep", payload));
        acks.push(...await Promise.all(jobs));
      }
    } else {
      const jobs = [];
      for (let i = 0; i < N; i++) jobs.push(pub.publish("burst-sep", payload));
      acks = await Promise.all(jobs);
    }
    const pubMs = Date.now() - t0;
    const queued = acks.reduce((a, b) => a + (typeof b === "number" ? b : 0), 0);
    let lastTotal = -1, stable = 0;
    while (Date.now() - t0 < 60000) {
      await wait(500);
      const total = kids.reduce((a, k) => a + k.last.got, 0);
      if (total >= N * SUBS) break;
      if (total === lastTotal) { if (++stable >= 6) break; } else stable = 0;
      lastTotal = total;
    }
    await wait(300);
    console.log(JSON.stringify({
      mode: "separate-process-subs", N, subs: SUBS, workers: process.env.WORKERS ?? "auto", wal: !!process.env.WAL, chunk: Number(process.env.CHUNK ?? 0),
      delivered: kids.reduce((a, k) => a + k.last.got, 0),
      expected: N * SUBS, publishAckQueuedSum: queued,
      pubMs, totalMs: Date.now() - t0,
      perSub: kids.map((k) => k.last),
    }));
    kids.forEach((k) => k.kill("SIGKILL"));
    await pub.close();
  } finally { beat.kill("SIGKILL"); }
}
