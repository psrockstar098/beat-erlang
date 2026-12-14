// Bench Socket.IO node. Env: ADAPTER=beat|redis PORT KEY BEAT_PORT REDIS_PORT
import { createServer } from "node:http";
import { Server } from "socket.io";
import { createClient } from "redis";
import { createAdapter as createRedisAdapter } from "@socket.io/redis-adapter";
import { createAdapter as createBeatAdapter } from "../src/index.js";

const { ADAPTER, PORT, KEY, BEAT_PORT, REDIS_PORT } = process.env;
const http = createServer();
const io = new Server(http, { transports: ["websocket"], perMessageDeflate: false });
let adapterErrors = 0;
if (ADAPTER === "beat") {
  io.adapter(createBeatAdapter({
    addr: `127.0.0.1:${BEAT_PORT}`, key: KEY,
    heartbeatInterval: 1000, heartbeatTimeout: 3000,
    onError: () => adapterErrors++,
  }));
  await io.of("/").adapter.ready();
} else {
  const pub = createClient({ url: `redis://127.0.0.1:${REDIS_PORT}` });
  const sub = pub.duplicate();
  pub.on("error", () => adapterErrors++);
  sub.on("error", () => adapterErrors++);
  await Promise.all([pub.connect(), sub.connect()]);
  io.adapter(createRedisAdapter(pub, sub, { key: KEY }));
}
io.on("connection", (socket) => {
  socket.on("join", (room, ack) => { socket.join(room); ack?.(); });
});
await new Promise((r) => http.listen(Number(PORT), r));
process.send({ type: "ready", pid: process.pid });

process.on("message", async (m) => {
  if (m.cmd === "broadcast") {
    // Paced broadcast: rate msgs/s for durationMs, seq from seqStart.
    const { room, rate, durationMs, payloadBytes, seqStart } = m;
    const pad = "x".repeat(Math.max(0, payloadBytes - 40));
    let seq = seqStart, sent = 0;
    const t0 = Date.now();
    const perTick = Math.max(1, Math.round(rate / 100));
    const timer = setInterval(() => {
      for (let i = 0; i < perTick; i++) {
        io.to(room).emit("msg", { seq: seq++, ts: Number(process.hrtime.bigint()), pad });
        sent++;
      }
      if (Date.now() - t0 >= durationMs) {
        clearInterval(timer);
        process.send({ type: "broadcast-done", sent, seqEnd: seq, ms: Date.now() - t0 });
      }
    }, 10);
  } else if (m.cmd === "ack-bench") {
    const { room, rounds } = m;
    const lat = [];
    for (let i = 0; i < rounds; i++) {
      const t0 = process.hrtime.bigint();
      const acks = await io.to(room).timeout(10000).emitWithAck("ackme", i);
      lat.push({ ms: Number(process.hrtime.bigint() - t0) / 1e6, acks: acks.length });
    }
    process.send({ type: "ack-done", lat });
  } else if (m.cmd === "stats") {
    process.send({
      type: "stats", pid: process.pid,
      clients: io.of("/").sockets.size, adapterErrors,
      adapterStats: io.of("/").adapter.stats ?? null,
      rss: process.memoryUsage().rss,
    });
  } else if (m.cmd === "serverCount") {
    const n = await io.of("/").adapter.serverCount?.().catch(() => null);
    process.send({ type: "serverCount", n });
  }
});
