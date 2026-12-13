// SDK tests. Default: own mock server (protocol shapes). Real server:
//   BEAT_ADDR=127.0.0.1:5555 node --test test/   (also BEAT_TLS_* for mTLS)
// New-command tests are skipped against a real server that replies
// -ERR unknown command (core lane may not have landed them yet).
import { test, before, after } from "node:test";
import assert from "node:assert/strict";
import {
  Client, Pool, Batch, connect, connectWithBackoff, subscribe,
  cmd, setCmd, getCmd, incrCmd, kind, dialRetryable, defaultBackoff,
} from "../src/index.js";
import { startMock } from "./mock-server.mjs";

const REAL = process.env.BEAT_ADDR;
let mock, opts;
before(async () => {
  if (REAL) opts = { addr: REAL, timeoutMs: 5000 };
  else { mock = await startMock(); opts = { host: "127.0.0.1", port: mock.port, timeoutMs: 5000 }; }
});
after(async () => { await mock?.close(); });

const uniq = (p) => `${p}:${Date.now()}:${Math.floor(Math.random() * 1e9)}`;

test("ping/set/get/del/incr/addset/hasset parity", async () => {
  const c = await connect(opts);
  const k = uniq("k"), s = uniq("s"), n = uniq("n");
  await c.ping();
  assert.equal(await c.get(k), null);
  await c.set(k, "hello");
  assert.equal(await c.get(k), "hello");
  assert.equal(await c.del(k), true);
  assert.equal(await c.del(k), false);
  assert.equal(await c.incr(n), 1);
  assert.equal(await c.incr(n), 2);
  assert.equal(await c.get(n), "2"); // counters read as decimal
  await c.addSet(s, "alice");
  assert.equal(await c.hasSet(s, "alice"), true);
  assert.equal(await c.hasSet(s, "bob"), false);
  await c.close();
  assert.equal(c.closed, true);
  await assert.rejects(c.ping(), (e) => kind(e) === "closed");
});

test("invalid tokens fail locally, nothing sent, client stays usable", async () => {
  const c = await connect(opts);
  for (const bad of ["", "has space", "tab\there", "x".repeat(257), "émoji"]) {
    await assert.rejects(c.set(bad, "v"), (e) => kind(e) === "invalid_token");
    await assert.rejects(c.get(bad), (e) => kind(e) === "invalid_token");
  }
  await c.ping(); // still in sync
  await c.close();
});

test("server -ERR surfaces as kind=server with message, conn usable", async () => {
  const c = await connect(opts);
  await assert.rejects(c.command("NOSUCHCMD", "x"),
    (e) => kind(e) === "server" && e.serverMessage.length > 0);
  await c.ping();
  await c.close();
});

test("generic command API + typed new commands", async (t) => {
  const c = await connect(opts);
  const s = uniq("s"), k = uniq("k"), n = uniq("n");
  try {
    await c.addSet(s, "a"); await c.addSet(s, "b");
    assert.equal(await c.card(s), 2);
    assert.deepEqual((await c.members(s)).sort(), ["a", "b"]);
    assert.equal(await c.delSet(s, "a"), true);
    assert.equal(await c.delSet(s, "a"), false);
    assert.equal(await c.card(s), 1);
    assert.deepEqual(await c.members(uniq("empty")), []);
    await c.set(k, "v");
    assert.equal(await c.expire(k, 60), true);
    assert.equal(await c.expire(uniq("nope"), 60), false);
    assert.equal(await c.incrBy(n, 5), 5);
    assert.equal(await c.incrBy(n, -2), 3);
    assert.equal(await c.decr(n), 2);
    assert.equal(await c.decr(n), 1);
    assert.equal(await c.command("CARD", s), 1); // generic path
    assert.equal(await c.publish(uniq("chan"), "hi"), 0);
  } catch (e) {
    if (REAL && kind(e) === "server") { t.skip(`new commands not on this server: ${e.serverMessage}`); }
    else throw e;
  } finally { await c.close(); }
});

test("pub/sub: subscribe receives publish, iterator + callback", async (t) => {
  const chan = uniq("chan");
  const got = [];
  let sub;
  try {
    sub = await subscribe(opts, chan, (m) => got.push(m));
  } catch (e) { if (REAL) return t.skip("SUBSCRIBE not on this server"); throw e; }
  const c = await connect(opts);
  try {
    const n = await c.publish(chan, "hello1");
    if (REAL && n === 0) return t.skip("PUBLISH not on this server");
    await c.publish(chan, "hello2");
    const it = sub[Symbol.asyncIterator]();
    const first = await Promise.race([it.next(), new Promise((_, r) => setTimeout(() => r(new Error("no push in 2s")), 2000))]);
    assert.equal(first.value.message, "hello1");
    assert.equal(first.value.channel, chan);
    await new Promise((r) => setTimeout(r, 100));
    assert.deepEqual(got, ["hello1", "hello2"]);
  } catch (e) {
    if (REAL && kind(e) === "server") return t.skip(`pub/sub not on this server: ${e.serverMessage}`);
    throw e;
  } finally { await sub.close(); await c.close(); }
});

test("pipeline + Batch: one write, ordered per-command results", async () => {
  const c = await connect(opts);
  const k = uniq("k"), n = uniq("n");
  const results = await c.pipeline([setCmd(k, "v1"), getCmd(k), incrCmd(n), cmd("NOSUCHCMD")]);
  assert.deepEqual(results.map((r) => r.ok), [true, true, true, false]);
  assert.equal(results[1].value, "v1");
  assert.equal(results[2].value, 1);
  assert.equal(kind(results[3].error), "server");
  const b = new Batch().set(k, "v2").get(k).incr(n);
  const r2 = await c.pipelineBatch(b.reset().set(k, "v3").get(k));
  assert.equal(r2[1].value, "v3");
  // invalid token anywhere => nothing sent
  await assert.rejects(c.pipeline([setCmd(k, "bad value")]), (e) => kind(e) === "invalid_token");
  assert.equal(await c.get(k), "v3");
  await c.close();
});

test("concurrent calls on one client auto-pipeline in order", async () => {
  const c = await connect(opts);
  const n = uniq("n");
  const totals = await Promise.all(Array.from({ length: 200 }, () => c.incr(n)));
  assert.deepEqual([...totals].sort((a, b) => a - b), Array.from({ length: 200 }, (_, i) => i + 1));
  await c.close();
});

test("pool: bounded checkout, tryAcquire exhausted, do(), broken discard", async () => {
  const pool = await Pool.create({ ...opts, size: 2, prewarm: true });
  assert.equal(pool.idle, 2);
  const a = await pool.acquire(), b = await pool.acquire();
  await assert.rejects(pool.tryAcquire(), (e) => kind(e) === "pool_exhausted");
  await assert.rejects(pool.acquire({ timeoutMs: 50 }), (e) => kind(e) === "timeout");
  pool.release(a);
  const v = await pool.do(async (c) => { await c.set(uniq("pk"), "x"); return 42; });
  assert.equal(v, 42);
  // broken client discarded, replaced lazily
  b.close(); // mark closed while checked out
  pool.release(b);
  await pool.do((c) => c.ping());
  await pool.close();
  await assert.rejects(pool.acquire(), (e) => kind(e) === "closed");
});

test("pool concurrent workers", async () => {
  const pool = await Pool.create({ ...opts, size: 8 });
  const n = uniq("n");
  await Promise.all(Array.from({ length: 64 }, () => pool.do((c) => c.incr(n))));
  const total = await pool.do((c) => c.get(n));
  assert.equal(total, "64");
  await pool.close();
});

test("abort: pre-aborted sends nothing; client usable", async () => {
  const c = await connect(opts);
  const ac = new AbortController(); ac.abort();
  await assert.rejects(c.get("k", { signal: ac.signal }), (e) => kind(e) === "canceled");
  await c.ping();
  await c.close();
});

test("connect refused is io + dialRetryable; backoff retries dial only", async () => {
  await assert.rejects(connect({ host: "127.0.0.1", port: 1, timeoutMs: 1000 }),
    (e) => kind(e) === "io" && dialRetryable(e));
  let retries = 0;
  await assert.rejects(
    connectWithBackoff({ host: "127.0.0.1", port: 1, timeoutMs: 500 },
      { maxAttempts: 3, initialMs: 10, maxMs: 20, jitter: 0, onRetry: () => retries++ }),
    (e) => kind(e) === "io");
  assert.equal(retries, 2);
  assert.equal(defaultBackoff().maxAttempts, 5);
});

test("reconnect redials, never replays", async () => {
  const c = await connect(opts);
  const n = uniq("n");
  assert.equal(await c.incr(n), 1);
  await c.reconnect({ maxAttempts: 3, initialMs: 10, jitter: 0 });
  assert.equal(await c.get(n), "1"); // not replayed to 2
  assert.equal(await c.incr(n), 2);
  await c.close();
});

// Mock-only fault shapes (real server cannot be made to do these).
test("timeout + protocol garbage kill the connection (mock only)", async (t) => {
  if (REAL) return t.skip("mock-only");
  const slow = await startMock({ delayMs: 300 });
  const c1 = await connect({ host: "127.0.0.1", port: slow.port, timeoutMs: 50 });
  await assert.rejects(c1.ping(), (e) => kind(e) === "timeout");
  assert.equal(c1.closed, true);
  await c1.close(); await slow.close();

  const bad = await startMock({ garbage: true });
  const c2 = await connect({ host: "127.0.0.1", port: bad.port, timeoutMs: 1000 });
  await assert.rejects(c2.ping(), (e) => kind(e) === "protocol");
  assert.equal(c2.closed, true);
  await c2.close(); await bad.close();
});

test("regressions: batch reuse, pool double-release, bad deltas, subscribe -ERR", async (t) => {
  const c = await connect(opts);
  const k = uniq("rk");
  const b = new Batch().set(k, "v1").get(k);
  assert.equal((await c.pipelineBatch(b))[1].value, "v1");
  b.reset().set(k, "v2").get(k); // same cmds array, new contents
  assert.equal((await c.pipelineBatch(b))[1].value, "v2");
  assert.equal(await c.get(k), "v2");
  // NaN/float deltas fail locally; connection stays in sync
  await assert.rejects(c.incrBy(k, NaN), (e) => kind(e) === "invalid_token");
  await assert.rejects(c.incrBy(k, 1.5), (e) => kind(e) === "invalid_token");
  await assert.rejects(c.expire(k, 1.5), (e) => kind(e) === "invalid_token");
  await c.ping();
  await c.close();

  const pool = await Pool.create({ ...opts, size: 2, prewarm: true });
  const a = await pool.acquire();
  pool.release(a); pool.release(a); // double release: no-op
  const x = await pool.acquire(), y = await pool.acquire();
  assert.notEqual(x, y);
  pool.release(x); pool.release(y);
  await pool.close();

  if (!REAL) {
    // Server that -ERRs SUBSCRIBE (origin/main shape): subscribe rejects.
    const net = await import("node:net");
    const srv = net.createServer((sock) => {
      sock.on("data", (d) => { if (String(d).startsWith("SUBSCRIBE")) sock.write("-ERR unknown command SUBSCRIBE\n"); });
      sock.on("error", () => {});
    });
    await new Promise((r) => srv.listen(0, "127.0.0.1", r));
    await assert.rejects(
      subscribe({ host: "127.0.0.1", port: srv.address().port, timeoutMs: 2000 }, "chan"),
      (e) => kind(e) === "server");
    srv.closeAllConnections?.(); srv.close();
  }
});

test("mTLS options reach tls.connect (bad CA fails as tls/io, never hangs)", async (t) => {
  if (process.env.BEAT_TLS_ADDR) {
    const fs = await import("node:fs");
    const c = await connect({
      addr: process.env.BEAT_TLS_ADDR, timeoutMs: 5000,
      tls: {
        ca: fs.readFileSync(process.env.BEAT_TLS_CA),
        cert: fs.readFileSync(process.env.BEAT_TLS_CERT),
        key: fs.readFileSync(process.env.BEAT_TLS_KEY),
      },
    });
    await c.ping();
    await c.close();
  } else if (!REAL) {
    // Plain mock port + TLS client: handshake must fail typed, fast.
    await assert.rejects(
      connect({ host: "127.0.0.1", port: mock.port, timeoutMs: 2000, tls: { rejectUnauthorized: false } }),
      (e) => ["tls", "io", "timeout"].includes(kind(e)));
  } else t.skip("set BEAT_TLS_ADDR/CA/CERT/KEY for mTLS test");
});

test("fast paths: bulk pipeline arrays/errors, ordering vs queued ops, batch version", async () => {
  const c = await connect(opts);
  const s = uniq("bs"), k = uniq("bk"), n = uniq("bn");
  await c.addSet(s, "a"); await c.addSet(s, "b");
  // Bulk pipeline (idle conn): array reply, server error, int, value.
  const r = await c.pipeline([
    { name: "MEMBERS", args: [s] },
    cmd("NOSUCHCMD"),
    incrCmd(n),
    setCmd(k, "v1"),
    getCmd(k),
  ]);
  assert.deepEqual([...r[0].value].sort(), ["a", "b"]);
  assert.equal(r[1].ok, false);
  assert.equal(kind(r[1].error), "server");
  assert.equal(r[2].value, 1);
  assert.equal(r[4].value, "v1");
  await c.ping(); // still in sync after bulk + -ERR
  // Same Batch object reused across mutations (version cache).
  const b = new Batch().set(k, "v2").get(k);
  assert.equal((await c.pipelineBatch(b))[1].value, "v2");
  assert.equal((await c.pipelineBatch(b))[1].value, "v2"); // cache hit
  b.add(getCmd(k));
  const r3 = await c.pipelineBatch(b);
  assert.equal(r3.length, 3);
  assert.equal(r3[2].value, "v2");
  b.reset().set(k, "v3").get(k);
  assert.equal((await c.pipelineBatch(b))[1].value, "v3");
  // Ordering: single op, then pipeline, then queued op — FIFO replies.
  const p1 = c.incr(n); // single fast path (n=1 -> 2)
  const p2 = c.pipeline([incrCmd(n), incrCmd(n)]); // queued behind single
  const p3 = c.incr(n); // queued behind pipeline
  assert.equal(await p1, 2);
  assert.deepEqual((await p2).map((x) => x.value), [3, 4]);
  assert.equal(await p3, 5);
  // Concurrent burst still coalesces and stays ordered.
  const totals = await Promise.all(Array.from({ length: 100 }, () => c.incr(n)));
  assert.deepEqual([...totals].sort((a, b2) => a - b2), Array.from({ length: 100 }, (_, i) => i + 6));
  await c.close();
});

test("fast paths: single + bulk deadline timeouts kill connection (mock only)", async (t) => {
  if (REAL) return t.skip("mock-only");
  const slow = await startMock({ delayMs: 300 });
  const c1 = await connect({ host: "127.0.0.1", port: slow.port, timeoutMs: 50 });
  await assert.rejects(c1.get("k"), (e) => kind(e) === "timeout"); // single path
  assert.equal(c1.closed, true);
  await c1.close();
  const c2 = await connect({ host: "127.0.0.1", port: slow.port, timeoutMs: 50 });
  await assert.rejects(c2.pipeline([getCmd("k"), getCmd("k")]), (e) => kind(e) === "timeout"); // bulk path
  assert.equal(c2.closed, true);
  await c2.close(); await slow.close();
});

test("localAddress source bind connects", async () => {
  const c = await connect({ ...opts, localAddress: "127.0.0.1" });
  await c.ping();
  await c.close();
});
test("hash verbs exact semantics (v1)", async () => {
  const c = await connect(opts);
  const h = uniq("h");
  assert.equal(await c.hlen(h), 0);
  assert.equal(await c.hget(h, "f"), null);
  assert.deepEqual(await c.hgetAll(h), {});
  assert.equal(await c.hset(h, "name", "alice"), true);
  assert.equal(await c.hset(h, "name", "bob"), false);
  assert.equal(await c.hset(h, "age", "30"), true);
  assert.equal(await c.hget(h, "name"), "bob");
  assert.equal(await c.hlen(h), 2);
  assert.deepEqual(await c.hgetAll(h), { age: "30", name: "bob" });
  assert.equal(await c.hincrBy(h, "count", 5), 5);
  assert.equal(await c.hincrBy(h, "count", -2), 3);
  assert.equal(await c.hincrBy(h, "zero", 0), 0);
  await assert.rejects(c.hincrBy(h, "name", 1),
    (e) => kind(e) === "server");
  assert.equal(await c.hdel(h, "name"), true);
  assert.equal(await c.hdel(h, "name"), false);
  await c.close();
});

test("HELLO 2: binary + empty + large values, hash binary", async () => {
  const c = await connect({ ...opts, protocol: 2 });
  const k = uniq("bin"), h = uniq("hb");
  const payload = Buffer.from([0, 1, 2, 10, 32, 255, 0, 65]);
  await c.set(k, payload);
  assert.deepEqual(await c.get(k), payload);
  await c.set(k, Buffer.alloc(0));
  assert.deepEqual(await c.get(k), Buffer.alloc(0));
  const big = Buffer.alloc(100000, 0x61);
  await c.set(k, big);
  assert.deepEqual(await c.get(k), big);
  assert.equal(await c.hset(h, "f", payload), true);
  assert.deepEqual(await c.hget(h, "f"), payload);
  assert.deepEqual(await c.hgetAll(h), { f: payload });
  assert.equal(await c.hincrBy(h, "n", 7), 7);
  await c.ping();
  await c.close();
});

test("v1 GET of binary value -> server error, conn usable", async () => {
  const c2 = await connect({ ...opts, protocol: 2 });
  const k = uniq("binv1");
  await c2.set(k, Buffer.from([0, 65]));
  await c2.close();
  const c = await connect(opts);
  await assert.rejects(c.get(k), (e) => kind(e) === "server");
  await c.ping();
  await c.close();
});

test("psubscribe + channels + unsubscribe counts", async () => {
  const base = uniq("room");
  const got = [];
  const sub = await subscribe({ ...opts, pattern: true }, `${base}:*`,
    (m) => got.push(m));
  const c = await connect(opts);
  assert.equal(await c.publish(`${base}:1`, "hello"), 1);
  assert.equal(await c.publish(`${base}:2`, "world"), 1);
  assert.equal(await c.publish(uniq("other"), "nope"), 0);
  await new Promise((r) => setTimeout(r, 150));
  assert.deepEqual(got, ["hello", "world"]);
  // Pattern subs do not create channels.
  assert.deepEqual(await c.channels(`${base}:*`), []);
  const exact = await subscribe(opts, `${base}:1`, () => {});
  assert.deepEqual(await c.channels(`${base}:*`), [`${base}:1`]);
  await exact.close();
  await sub.close();
  await c.close();
});

test("pipeline: array reply + per-command -ERR inside one pipeline", async () => {
  const c = await connect(opts);
  const s = uniq("ps"), k = uniq("pk");
  await c.addSet(s, "a"); await c.addSet(s, "b"); await c.set(k, "v");
  const r = await c.pipeline([
    cmd("MEMBERS", s), cmd("NOSUCHCMD"), getCmd(k), incrCmd(uniq("pn")),
  ]);
  assert.equal(r[0].ok, true);
  assert.deepEqual([...r[0].value].sort(), ["a", "b"]);
  assert.equal(r[1].ok, false);
  assert.equal(kind(r[1].error), "server");
  assert.deepEqual(r[2], { ok: true, value: "v" });
  assert.deepEqual(r[3], { ok: true, value: 1 });
  await c.ping(); // stream still in sync after array + error
  // General path (abort signal present, so no bulk collector):
  // still one pending entry, same array/-ERR semantics.
  const ac = new AbortController();
  const r2 = await c.pipeline(
    [cmd("MEMBERS", s), cmd("NOSUCHCMD"), getCmd(k)],
    { signal: ac.signal });
  assert.deepEqual([...r2[0].value].sort(), ["a", "b"]);
  assert.equal(r2[1].ok, false);
  assert.equal(kind(r2[1].error), "server");
  assert.deepEqual(r2[2], { ok: true, value: "v" });
  await c.ping();
  // Mutating a cmd object in place must not resend cached lines
  // (flat snapshot compare, not array/cmd identity).
  const cmds = [setCmd(k, "one"), getCmd(k)];
  assert.equal((await c.pipeline(cmds))[1].value, "one");
  cmds[0].args[1] = "two";
  assert.equal((await c.pipeline(cmds))[1].value, "two");
  await c.close();
});

test("shared deadline timer: many sequential timed ops, then real timeout", async (t) => {
  const c = await connect({ ...opts, timeoutMs: 5000 });
  const k = uniq("tk");
  for (let i = 0; i < 50; i++) { await c.set(k, "v"); assert.equal(await c.get(k), "v"); }
  // Concurrent timed ops + a timed pipeline ride the same timer.
  await Promise.all(Array.from({ length: 32 }, () => c.get(k)));
  assert.equal((await c.pipeline([getCmd(k), getCmd(k)]))[1].value, "v");
  await c.close();
  if (REAL) return;
  // Deadline still enforced when a reply never arrives in time,
  // and a pipeline deadline rejects the whole pipeline once.
  const slow = await startMock({ delayMs: 300 });
  const c2 = await connect({ host: "127.0.0.1", port: slow.port, timeoutMs: 50 });
  await assert.rejects(c2.pipeline([setCmd("a", "b"), getCmd("a")]),
    (e) => kind(e) === "timeout");
  assert.equal(c2.closed, true);
  await c2.close();
  // A short per-op deadline rearms earlier than the long connect
  // deadline already armed on the shared timer.
  const c3 = await connect({ host: "127.0.0.1", port: slow.port, timeoutMs: 5000 });
  await c3.get("k"); // arms the shared timer ~5s out, completes in 300ms
  await assert.rejects(c3.get("k", { timeoutMs: 50 }),
    (e) => kind(e) === "timeout");
  assert.equal(c3.closed, true);
  await c3.close(); await slow.close();
});

test("split-packet replies parse by range (mock only)", async (t) => {
  if (REAL) return t.skip("mock-only");
  const net = await import("node:net");
  const srv = net.createServer((sock) => {
    sock.on("data", async (d) => {
      const line = String(d);
      const parts = line.startsWith("GET") ? ["$val", "ue123", "\r\n"]
        : line.startsWith("INCR") ? [":", "42", "\n"]
        : ["+O", "K\n"];
      for (const part of parts) {
        sock.write(part);
        await new Promise((r) => setTimeout(r, 10));
      }
    });
    sock.on("error", () => {});
  });
  await new Promise((r) => srv.listen(0, "127.0.0.1", r));
  const c = await connect({ host: "127.0.0.1", port: srv.address().port, timeoutMs: 2000 });
  assert.equal(await c.get("k"), "value123");
  assert.equal(await c.incr("n"), 42);
  await c.set("k", "v");
  await c.close();
  srv.closeAllConnections?.(); srv.close();
});

test("localAddress binds source IP", async () => {
  const c = await connect({ ...opts, localAddress: "127.0.0.2" });
  await c.ping();
  await c.close();
});
