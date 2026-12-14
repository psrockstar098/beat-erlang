// Bench client worker: COUNT socket.io clients spread over PORTS.
// Env: PORTS=4001,4002 COUNT ROOM SMALL_ROOM_COUNT (first k join "small")
import { io as ioClient } from "socket.io-client";

const ports = process.env.PORTS.split(",").map(Number);
const count = Number(process.env.COUNT);
const room = process.env.ROOM ?? "r";
const smallCount = Number(process.env.SMALL_COUNT ?? 0);
const BUCKETS = [0, .5, 1, 2, 3, 5, 7, 10, 15, 20, 30, 50, 75, 100, 150, 200, 300, 500, 750, 1000, 2000, 5000, Infinity];

let clients = [], received = 0, dups = 0, outOfOrder = 0, hist = new Array(BUCKETS.length).fill(0);
let perClient = new Map(); // id -> {last, n}
let connectErrors = 0, disconnects = 0;

async function connectAll() {
  const t0 = Date.now();
  const jobs = [];
  for (let i = 0; i < count; i++) {
    const port = ports[i % ports.length];
    const c = ioClient(`http://127.0.0.1:${port}`, {
      transports: ["websocket"], reconnection: false, forceNew: true,
    });
    clients.push(c);
    jobs.push(new Promise((resolve) => {
      c.once("connect", async () => {
        const st = { last: -1, n: 0 };
        perClient.set(c.id, st);
        c.on("msg", (v) => {
          received++;
          const latMs = (Number(process.hrtime.bigint()) - v.ts) / 1e6;
          for (let b = 0; b < BUCKETS.length; b++) if (latMs <= BUCKETS[b]) { hist[b]++; break; }
          if (v.seq <= st.last) { if (v.seq === st.last) dups++; else outOfOrder++; }
          else st.last = v.seq;
          st.n++;
        });
        c.on("ackme", (v, ack) => ack(v));
        await new Promise((r) => c.emit("join", room, r));
        if (i < smallCount) await new Promise((r) => c.emit("join", "small", r));
        resolve(true);
      });
      c.once("connect_error", () => { connectErrors++; resolve(false); });
      c.on("disconnect", () => disconnects++);
    }));
    if (i % 200 === 199) await new Promise((r) => setTimeout(r, 20)); // soften SYN burst
  }
  const ok = (await Promise.all(jobs)).filter(Boolean).length;
  return { connected: ok, ms: Date.now() - t0 };
}

const first = await connectAll();
process.send({ type: "ready", pid: process.pid, ...first });

process.on("message", async (m) => {
  if (m.cmd === "report") {
    const counts = [...perClient.values()].map((s) => s.n);
    process.send({
      type: "report", pid: process.pid, received, dups, outOfOrder, hist,
      clients: clients.filter((c) => c.connected).length,
      minPerClient: counts.length ? Math.min(...counts) : 0,
      maxPerClient: counts.length ? Math.max(...counts) : 0,
      connectErrors, disconnects, rss: process.memoryUsage().rss,
    });
  } else if (m.cmd === "reset") {
    received = 0; dups = 0; outOfOrder = 0; hist = new Array(BUCKETS.length).fill(0);
    perClient.forEach((s) => { s.last = -1; s.n = 0; });
    process.send({ type: "reset-done" });
  } else if (m.cmd === "cycle") {
    // Disconnect all, reconnect all (reconnect storm timing).
    clients.forEach((c) => c.close());
    clients = []; perClient = new Map();
    await new Promise((r) => setTimeout(r, 300));
    const res = await connectAll();
    process.send({ type: "cycle-done", ...res });
  }
});
