// Audit regressions (2026-12-14): bugs found by reading the full
// JS SDK and probing edge cases against the mocks. Each test names
// the failure it pins. Mock-only; real-server runs use sdk.test /
// v2.test / real-v2.
import { test } from "node:test";
import assert from "node:assert/strict";
import net from "node:net";
import {
  connect, subscribe, Pool, getCmd, kind,
} from "../src/index.js";
import {
  ClientV2, PoolV2, BatchV2, encodeFrame, OP, FEATURE, ALL_FEATURES,
} from "../src/protocol.js";
import { startMock } from "./mock-server.mjs";
import { startMockV2 } from "./mock-protocol-server.mjs";

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

// ------------------------------------------------------------------ v1
test("v1 audit: mutated cmd object does not resend stale line", async () => {
  const mock = await startMock();
  const c = await connect({ port: mock.port, timeoutMs: 2000 });
  await c.set("pa", "A"); await c.set("pb", "B");
  const cmdObj = getCmd("pa");
  assert.equal(await c.commandOpts(cmdObj), "A");
  cmdObj.args[0] = "pb"; // in-place mutation must not hit the line cache
  assert.equal(await c.commandOpts(cmdObj), "B");
  await c.close(); await mock.close();
});

test("v1 audit: NaN key and 1e21 delta rejected locally, conn usable", async () => {
  const mock = await startMock();
  const c = await connect({ port: mock.port, timeoutMs: 2000 });
  await assert.rejects(c.get(NaN), (e) => kind(e) === "invalid_token");
  await assert.rejects(c.get(Infinity), (e) => kind(e) === "invalid_token");
  // 1e21 stringifies to "1e+21": sending it desynced the reply stream.
  await assert.rejects(c.incrBy("ctr", 1e21), (e) => kind(e) === "invalid_token");
  await assert.rejects(c.expire("k", 1e21), (e) => kind(e) === "invalid_token");
  await c.ping();
  await c.close(); await mock.close();
});

test("v1 audit: hgetAll __proto__ field is an own property", async () => {
  const mock = await startMock();
  const c = await connect({ port: mock.port, timeoutMs: 2000 });
  await c.hset("h", "__proto__", "polluted");
  const all = await c.hgetAll("h");
  assert.equal(Object.hasOwn(all, "__proto__"), true);
  assert.equal(all["__proto__"], "polluted");
  assert.equal({}.polluted, undefined);
  await c.close(); await mock.close();
});

test("v1 audit: bad addr/port reject as BeatError, not RangeError", async () => {
  await assert.rejects(connect({ addr: "127.0.0.1" }),
    (e) => kind(e) === "invalid_token");
  await assert.rejects(connect({ host: "127.0.0.1", port: 99999 }),
    (e) => kind(e) === "invalid_token");
  await assert.rejects(connect({ host: "127.0.0.1", port: NaN }),
    (e) => kind(e) === "invalid_token");
});

test("v1 audit: subscribe message with spaces + handler throw isolation", async () => {
  const srv = net.createServer((sock) => {
    sock.on("data", (d) => {
      if (d.toString().startsWith("SUBSCRIBE"))
        sock.write("+OK\n! chan hello world again\n");
    });
  });
  await new Promise((r) => srv.listen(0, "127.0.0.1", r));
  const errors = [], msgs = [];
  const sub = await subscribe(
    { host: "127.0.0.1", port: srv.address().port, timeoutMs: 1000,
      onError: (e) => errors.push(e.message) },
    "chan", (msg, ch) => { msgs.push([ch, msg]); throw new Error("handler boom"); });
  await sleep(80);
  assert.deepEqual(msgs, [["chan", "hello world again"]]);
  assert.deepEqual(errors, ["handler boom"]);
  assert.equal(sub.closed, false);
  await sub.close(); srv.close();
});

test("v1 audit: pool size validated; acquire bound covers checkout ping", async () => {
  assert.throws(() => new Pool({ size: 0 }), (e) => kind(e) === "invalid_token");
  assert.throws(() => new Pool({ size: 2.5 }), (e) => kind(e) === "invalid_token");
  // Fake client whose ping takes 120ms: acquire timeout must fire
  // during checkout, and the landed client must return to idle
  // (not leak as a phantom checkout).
  const fake = () => ({
    closed: false,
    ping: () => sleep(120),
    close: async () => {},
  });
  const pool = await Pool.create({ size: 1, prewarm: true, pingOnAcquire: true, dial: async () => fake() });
  await assert.rejects(pool.acquire({ timeoutMs: 20 }),
    (e) => kind(e) === "timeout");
  await sleep(200);
  assert.equal(pool.idle, 1);
  const c = await pool.acquire({ timeoutMs: 1000 });
  pool.release(c);
  await pool.close();
});

// ------------------------------------------------------------------ v2
test("v2 audit: abort after settle does not kill the client", async () => {
  const mock = await startMockV2();
  const c = await ClientV2.connect({ port: mock.port, decode: "utf8" });
  await c.set("k", "v");
  const ac = new AbortController();
  assert.equal(await c.get("k", { signal: ac.signal }), "v");
  ac.abort();
  await sleep(30);
  assert.equal(c.closed, false);
  assert.equal(await c.get("k"), "v");
  await c.close(); await mock.close();
});

test("v2 audit: abort before flush keeps connection usable", async () => {
  const mock = await startMockV2({ delayMs: 30 });
  const c = await ClientV2.connect({ port: mock.port, decode: "utf8" });
  await c.set("k", "v");
  // Teach the client concurrency so the next op queues in outbox.
  const burst = Promise.all(Array.from({ length: 16 }, () => c.get("k")));
  const ac = new AbortController();
  const doomed = c.get("k", { signal: ac.signal });
  ac.abort(); // still queued: nothing sent for this op
  await assert.rejects(doomed, (e) => e.kind === "canceled" && !e.maybeCommitted);
  assert.ok((await burst).every((v) => v === "v"));
  assert.equal(c.closed, false);
  assert.equal(await c.get("k"), "v");
  await c.close(); await mock.close();
});

test("v2 audit: pipeline/batch pre-aborted signal sends nothing", async () => {
  const mock = await startMockV2();
  const c = await ClientV2.connect({ port: mock.port, decode: "utf8" });
  await c.set("k", "v");
  const ac = new AbortController(); ac.abort();
  await assert.rejects(c.pipeline([{ name: "get", key: "k" }], { signal: ac.signal }),
    (e) => e.kind === "canceled");
  await assert.rejects(c.batch([{ name: "get", key: "k" }], { signal: ac.signal }),
    (e) => e.kind === "canceled");
  assert.deepEqual(await c.pipeline([]), []);
  assert.deepEqual(await c.batch([]), []);
  assert.equal(await c.get("k"), "v");
  await c.close(); await mock.close();
});

test("v2 audit: validation errors are BeatV2Error, not RangeError/truncation", async () => {
  const mock = await startMockV2();
  const c = await ClientV2.connect({ port: mock.port, decode: "utf8" });
  await c.set("k", "v");
  for (const p of [
    c.membersPage("k", -1n),
    c.mGet("abc"),
    c.mSet("abc"),
    c.cancel(-1),
    c.get("k", { id: -1 }),
    c.batch([{ name: "get", key: "k" }], { id: -1 }),
    c.batch([{ name: "get", key: "k" }], { quiet: true }),
    c.pipeline([{ name: "get", key: "k", opts: { timeoutMs: 5 } }]),
  ]) await assert.rejects(p, (e) => e.kind === "invalid");
  assert.throws(() => encodeFrame(OP.GET, Buffer.alloc(70000)),
    (e) => e.kind === "invalid");
  assert.equal(await c.get("k"), "v"); // nothing desynced
  await c.close(); await mock.close();
});

test("v2 audit: concurrent hot ops honor timeoutMs (shared deadline)", async () => {
  const mock = await startMockV2({ delayMs: 250 });
  const c = await ClientV2.connect({ port: mock.port, decode: "utf8", timeoutMs: 60 });
  const results = await Promise.allSettled(
    Array.from({ length: 32 }, () => c.get("k")));
  assert.ok(results.every((r) => r.status === "rejected" && r.reason.kind === "timeout"),
    JSON.stringify(results.map((r) => r.status)));
  await c.close().catch(() => {}); await mock.close();
});

test("v2 audit: pool bounds, no resurrection after close", async () => {
  const mock = await startMockV2();
  await assert.rejects(PoolV2.create({ port: mock.port, size: 0 }),
    (e) => e.kind === "invalid");
  const pool = await PoolV2.create({ port: mock.port, size: 2, prewarm: false, decode: "utf8" });
  await Promise.all(Array.from({ length: 10 }, () => pool.do((c) => c.get("k"))));
  assert.ok(pool.idle <= 2, `idle=${pool.idle}`);
  await pool.close();
  await assert.rejects(pool.get("k"), (e) => e.kind === "closed");
  await assert.rejects(pool.do((c) => c.get("k")), (e) => e.kind === "closed");
  await assert.rejects(pool.pipeline([{ name: "get", key: "k" }]),
    (e) => e.kind === "closed");
  await mock.close();
});

test("v2 audit: iterator concurrent next, pattern close keeps other sub", async () => {
  const mock = await startMockV2();
  const c = await ClientV2.connect({ port: mock.port, decode: "utf8" });
  const sub = await c.subscribe("chan2", null);
  const it = sub[Symbol.asyncIterator]();
  const n1 = it.next(), n2 = it.next();
  await c.publish("chan2", "m1"); await c.publish("chan2", "m2");
  assert.equal((await n1).value.message, "m1");
  assert.equal((await n2).value.message, "m2");
  await sub.close();

  let gotOther = 0;
  const pat = await c.pSubscribe("news.*", () => {});
  const other = await c.subscribe("other", () => { gotOther++; });
  await pat.close(); // must not unsubscribe everything
  await c.publish("other", "x");
  await sleep(60);
  assert.equal(gotOther, 1);
  await other.close();
  await c.close(); await mock.close();
});

test("v2 audit: push handler throw isolated via onPushError", async () => {
  const mock = await startMockV2();
  const errors = [];
  const c = await ClientV2.connect({ port: mock.port, decode: "utf8",
    onPushError: (e) => errors.push(e.message) });
  await c.set("k", "v");
  const sub = await c.subscribe("chan1", () => { throw new Error("handler boom"); });
  await c.publish("chan1", "hello");
  await sleep(60);
  assert.deepEqual(errors, ["handler boom"]);
  assert.equal(c.closed, false);
  assert.equal(await c.get("k"), "v");
  await sub.close(); await c.close(); await mock.close();
});

test("v2 audit: BatchV2 plan not replayed across clients/limits", async () => {
  const mockA = await startMockV2();
  const mockB = await startMockV2({ features: ALL_FEATURES & ~FEATURE.HASH_OPS });
  const a = await ClientV2.connect({ port: mockA.port, decode: "utf8" });
  const b = await ClientV2.connect({ port: mockB.port, decode: "utf8" });
  const batch = new BatchV2().hSet("h", "f", "v").hGet("h", "f");
  const r = await a.batch(batch);
  assert.equal(r[1].value, "v");
  // Same BatchV2 on a client without HASH_OPS: must re-plan and
  // feature-gate, not replay frames encoded for client A.
  await assert.rejects(b.batch(batch), (e) => e.code === 5);
  await a.close(); await b.close(); await mockA.close(); await mockB.close();
});

test("v2 audit: large binary value round-trips (chunk accumulation)", async () => {
  const mock = await startMockV2();
  const c = await ClientV2.connect({ port: mock.port });
  const big = Buffer.alloc(1024 * 1024);
  for (let i = 0; i < big.length; i++) big[i] = i & 0xff;
  await c.set("big", big);
  const got = await c.get("big");
  assert.equal(got.length, big.length);
  assert.ok(got.equals(big));
  await c.close(); await mock.close();
});

test("v2 audit: concurrent reconnect shares; op during reconnect waits", async () => {
  const mock = await startMockV2();
  const c = await ClientV2.connect({ port: mock.port, decode: "utf8" });
  await c.set("k", "v");
  const [r1, r2, v] = await Promise.all([c.reconnect(), c.reconnect(), c.get("k")]);
  assert.equal(r1, c); assert.equal(r2, c); assert.equal(v, "v");
  await c.close(); await mock.close();
});

test("v2 audit: close is bounded when peer never replies", async () => {
  const mock = await startMockV2({ delayMs: 3000 });
  const c = await ClientV2.connect({ port: mock.port, helloTimeoutMs: 5000 });
  const t0 = Date.now();
  await c.close();
  assert.ok(Date.now() - t0 < 2500, `close took ${Date.now() - t0}ms`);
  await mock.close();
});

// ------------------------------------------------- audit2: bounds
// Backpressure, iterator caps, and batch-mutation cache safety
// (2026-12-14 second pass). Each test pins a previously-unbounded
// or stale-replay path.
import { Batch, getCmd as getCmdV1, setCmd as setCmdV1 } from "../src/index.js";

test("v1 audit2: maxPending bounds slots, pipeline counts sub-ops", async () => {
  const mock = await startMock({ delayMs: 60 });
  const c = await connect({ port: mock.port, timeoutMs: 2000, maxPending: 4 });
  await c.set("k", "v");
  const inflight = [c.get("k"), c.get("k"), c.get("k"), c.get("k")];
  assert.equal(c.pendingCount, 4);
  await assert.rejects(c.get("k"), (e) => kind(e) === "overloaded");
  await assert.rejects(
    c.pipeline([getCmdV1("k"), getCmdV1("k"), getCmdV1("k"), getCmdV1("k"), getCmdV1("k")]),
    (e) => kind(e) === "overloaded"); // 5 slots > cap alone
  assert.deepEqual(await Promise.all(inflight), ["v", "v", "v", "v"]);
  assert.equal(c.pendingCount, 0); // slots released, cap not leaked
  const r = await c.pipeline([getCmdV1("k"), getCmdV1("k")]);
  assert.deepEqual(r.map((x) => x.value), ["v", "v"]);
  assert.equal(c.pendingCount, 0);
  await assert.rejects(connect({ port: mock.port, maxPending: -1 }),
    (e) => kind(e) === "invalid_token");
  await assert.rejects(connect({ port: mock.port, maxQueue: 1.5 }),
    (e) => kind(e) === "invalid_token");
  await c.close(); await mock.close();
});

test("v1 audit2: Batch field mutation cannot replay stale payload", async () => {
  const mock = await startMock();
  const c = await connect({ port: mock.port, timeoutMs: 2000 });
  await c.set("ba", "A"); await c.set("bb", "B");
  const batch = new Batch().get("ba");
  assert.equal((await c.pipelineBatch(batch))[0].value, "A");
  batch.cmds[0].args[0] = "bb"; // direct field mutation, no version bump
  assert.equal((await c.pipelineBatch(batch))[0].value, "B");
  batch.cmds.push(getCmdV1("ba")); // direct array mutation
  const r = await c.pipelineBatch(batch);
  assert.deepEqual(r.map((x) => x.value), ["B", "A"]);
  batch.cmds[0] = setCmdV1("ba", "A2"); // replace a cmd object
  const r2 = await c.pipelineBatch(batch);
  assert.equal(r2[1].value, "A2");
  await c.close(); await mock.close();
});

test("v1 audit2: iterator queue overflow closes with overloaded", async () => {
  const srv = net.createServer((sock) => {
    sock.on("data", (d) => {
      if (d.toString().startsWith("SUBSCRIBE"))
        sock.write("+OK\n! chan m1\n! chan m2\n! chan m3\n! chan m4\n");
    });
    sock.on("error", () => {});
  });
  await new Promise((r) => srv.listen(0, "127.0.0.1", r));
  const errors = [];
  const sub = await subscribe(
    { host: "127.0.0.1", port: srv.address().port, timeoutMs: 1000, maxQueue: 2,
      onError: (e) => errors.push(e.kind) },
    "chan", () => {});
  await sleep(80);
  assert.equal(sub.closed, true); // overflow closed it, not unbounded growth
  assert.deepEqual(errors, ["overloaded"]);
  const it = sub[Symbol.asyncIterator]();
  assert.equal((await it.next()).value.message, "m1"); // buffered drains first
  assert.equal((await it.next()).value.message, "m2");
  await assert.rejects(it.next(), (e) => kind(e) === "overloaded");
  srv.closeAllConnections?.(); srv.close();
});

test("v1 audit2: pool waiter queue is bounded", async () => {
  const fake = () => ({ closed: false, ping: async () => {}, close: async () => {} });
  const pool = await Pool.create({ size: 1, prewarm: true, maxWaiters: 1,
    dial: async () => fake() });
  const held = await pool.acquire();
  const waiter = pool.acquire(); // the one allowed waiter
  await assert.rejects(pool.acquire(), (e) => kind(e) === "pool_exhausted");
  pool.release(held);
  const got = await waiter;
  pool.release(got);
  await pool.close();
});

test("v2 audit2: maxPending bounds slots; overloaded is NOT_EXECUTED", async () => {
  const mock = await startMockV2({ delayMs: 60 });
  const c = await ClientV2.connect({ port: mock.port, decode: "utf8", maxPending: 4 });
  await c.set("k", "v");
  const inflight = [c.get("k"), c.get("k"), c.get("k"), c.get("k")];
  assert.equal(c.pendingCount, 4);
  await assert.rejects(c.get("k"),
    (e) => e.kind === "overloaded" && e.code === 11 && e.codeName === "OVERLOADED" &&
      e.executionState === "NOT_EXECUTED" && e.retryable === true && !e.maybeCommitted);
  assert.deepEqual(await Promise.all(inflight), ["v", "v", "v", "v"]);
  assert.equal(c.pendingCount, 0);
  await assert.rejects(
    c.batch(new BatchV2().get("k").get("k").get("k").get("k").get("k")),
    (e) => e.kind === "overloaded"); // batch counts sub-op slots
  const r = await c.batch(new BatchV2().get("k").get("k"));
  assert.deepEqual(r.map((x) => x.value), ["v", "v"]);
  assert.equal(c.pendingCount, 0);
  await assert.rejects(ClientV2.connect({ port: mock.port, maxPending: -1 }),
    (e) => e.kind === "invalid");
  await c.close(); await mock.close();
});

test("v2 audit2: pool burst queue bounded by maxPending", async () => {
  const mock = await startMockV2();
  const pool = await PoolV2.create({ port: mock.port, size: 1, decode: "utf8", maxPending: 2 });
  await pool.set("k", "v");
  const results = await Promise.allSettled([pool.get("k"), pool.get("k"), pool.get("k"), pool.get("k")]);
  assert.deepEqual(results.map((r) => r.status),
    ["fulfilled", "fulfilled", "rejected", "rejected"]);
  assert.ok(results.slice(2).every((r) => r.reason.kind === "overloaded"));
  await pool.close(); await mock.close();
});

test("v2 audit2: BatchV2 field/Buffer/opts mutation cannot replay stale plan", async () => {
  const mock = await startMockV2();
  const c = await ClientV2.connect({ port: mock.port, decode: "utf8" });
  await c.set("ba", "A"); await c.set("bb", "B");
  const batch = new BatchV2().get("ba");
  assert.equal((await c.batch(batch))[0].value, "A");
  batch.ops[0].key = "bb"; // direct field mutation, no version bump
  assert.equal((await c.batch(batch))[0].value, "B");
  batch.ops.push({ name: "get", key: "ba" }); // direct array mutation
  assert.deepEqual((await c.batch(batch)).map((x) => x.value), ["B", "A"]);
  // Buffer contents mutated in place.
  const buf = Buffer.from("x1");
  const b2 = new BatchV2().set("bk", buf).get("bk");
  assert.equal((await c.batch(b2))[1].value, "x1");
  buf[1] = "2".charCodeAt(0);
  assert.equal((await c.batch(b2))[1].value, "x2");
  // Direct hot op with a Buffer mutated in place (frame cache
  // must not key on Buffer identity).
  const direct = Buffer.from("d1");
  await c.set("bd", direct);
  assert.equal(await c.get("bd"), "d1");
  direct[1] = "2".charCodeAt(0);
  await c.set("bd", direct);
  assert.equal(await c.get("bd"), "d2");
  // Nested keys array mutated in place.
  const b3 = new BatchV2().mGet(["ba"]);
  assert.deepEqual((await c.batch(b3))[0].value, ["A"]);
  b3.ops[0].keys[0] = "bb";
  assert.deepEqual((await c.batch(b3))[0].value, ["B"]);
  // opts added after planning (quiet changes reply slots).
  const b4 = new BatchV2().set("bq", "1").get("bq");
  assert.equal((await c.batch(b4))[0].quiet, undefined);
  b4.ops[0].opts = { quiet: true };
  const r4 = await c.batch(b4);
  assert.equal(r4[0].quiet, true);
  assert.equal(r4[1].value, "1");
  await c.close(); await mock.close();
});

test("v2 audit2: iterator overflow, waiter cap, return() closes", async () => {
  const mock = await startMockV2();
  const errors = [];
  const c = await ClientV2.connect({ port: mock.port, decode: "utf8",
    onPushError: (e) => errors.push(e.kind) });
  const sub = await c.subscribe("chanq", null, { maxQueue: 2 });
  const it = sub[Symbol.asyncIterator]();
  for (const m of ["m1", "m2", "m3", "m4"]) await c.publish("chanq", m);
  await sleep(80);
  assert.deepEqual(errors, ["overloaded"]);
  assert.equal((await it.next()).value.message, "m1"); // buffered drains
  assert.equal((await it.next()).value.message, "m2");
  await assert.rejects(it.next(),
    (e) => e.kind === "overloaded" && e.code === 11);
  // Waiter cap + for-await return() closes the subscription.
  const sub2 = await c.subscribe("chanw", null, { maxQueue: 1 });
  const it2 = sub2[Symbol.asyncIterator]();
  const pending = it2.next();
  await assert.rejects(it2.next(), (e) => e.kind === "overloaded");
  await it2.return();
  assert.deepEqual(await pending, { value: undefined, done: true });
  await c.publish("chanw", "after-close");
  await sleep(40);
  assert.equal(c.closed, false);
  assert.equal(await c.get("missing"), null);
  await c.close(); await mock.close();
});
