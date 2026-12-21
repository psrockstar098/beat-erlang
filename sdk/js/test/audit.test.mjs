// Audit regressions (2026-12-14): bugs found by reading the full
// JS SDK and probing edge cases against the mocks. Each test names
// the failure it pins. Mock-only; real-server runs use sdk.test /
// v2.test / real-v2.
import { test } from "node:test";
import assert from "node:assert/strict";
import net from "node:net";
import {
  ClientV2, PoolV2, BatchV2, encodeFrame, OP, FEATURE, ALL_FEATURES,
  parseArrayBody, parseMapBody,
} from "../src/protocol.js";
import { startMockV2 } from "./mock-protocol-server.mjs";

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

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

test("wave1219: gather fast lane (mGet/mSet seq, concurrent, unicode, buffers)", async () => {
  const mock = await startMockV2();
  const c = await ClientV2.connect({ port: mock.port, decode: "utf8" });
  // Direct-string encode: multibyte keys/values, empty value.
  assert.equal(await c.mSet([["kéy-🔑", "välue"], ["empty", ""], ["plain", "1"]]), 3);
  assert.deepEqual(await c.mGet(["kéy-🔑", "missing", "empty", "plain"]),
    ["välue", null, "", "1"]);
  // Buffer keys/values keep the general encoder semantics.
  assert.equal(await c.mSet([[Buffer.from("bk"), Buffer.from("bv")]]), 1);
  assert.deepEqual(await c.mGet([Buffer.from("bk"), "plain"]), ["bv", "1"]);
  // Validation still rejects before send; client stays usable.
  await assert.rejects(c.mGet([""]), /must not be empty/);
  await assert.rejects(c.mGet([]), /1\.\.10000/);
  await assert.rejects(c.mSet([["", "x"]]), /must not be empty/);
  assert.equal(await c.get("plain"), "1");
  // Concurrent gathers coalesce (auto-batch) and stay ordered.
  const keys = Array.from({ length: 50 }, (_, i) => `g${i}`);
  await c.mSet(keys.map((k, i) => [k, String(i)]));
  const rounds = await Promise.all(
    Array.from({ length: 32 }, () => c.mGet(keys)));
  for (const r of rounds) assert.deepEqual(r, keys.map((_, i) => String(i)));
  // Sequential after the burst: single-flight lane still correct.
  assert.deepEqual(await c.mGet(["g0", "g49"]), ["0", "49"]);
  // Gather frame cache is snapshot-compared: mutating the keys
  // array in place (element or length) is honored, never replayed.
  const mk = ["g1", "g2"];
  assert.deepEqual(await c.mGet(mk), ["1", "2"]);
  assert.deepEqual(await c.mGet(mk), ["1", "2"]); // cache hit
  mk[0] = "g3";
  assert.deepEqual(await c.mGet(mk), ["3", "2"]);
  mk.push("g4");
  assert.deepEqual(await c.mGet(mk), ["3", "2", "4"]);
  await c.close(); await mock.close();
});

test("wave1219: pool mGet/mSet direct lane + collection parse errors", async () => {
  const mock = await startMockV2();
  const pool = await PoolV2.create({ port: mock.port, size: 2, decode: "utf8" });
  assert.equal(await pool.mSet([["pa", "1"], ["pb", "2"]]), 2);
  assert.deepEqual(await pool.mGet(["pa", "nope", "pb"]), ["1", null, "2"]);
  await pool.close(); await mock.close();
  // Inlined element parser keeps every malformed-body rejection.
  const elem = (tag, payload) => {
    const h = Buffer.alloc(5); h[0] = tag; h.writeUInt32LE(payload.length, 1);
    return Buffer.concat([h, payload]);
  };
  const arr = (...els) => {
    const h = Buffer.alloc(4); h.writeUInt32LE(els.length);
    return Buffer.concat([h, ...els]);
  };
  assert.deepEqual(parseArrayBody(arr(elem(1, Buffer.from("a")), elem(0, Buffer.alloc(0))), true),
    ["a", null]);
  assert.throws(() => parseArrayBody(arr(elem(9, Buffer.alloc(0))), true), /unknown element tag/);
  assert.throws(() => parseArrayBody(arr(elem(0, Buffer.from("x"))), true), /NULL element/);
  assert.throws(() => parseArrayBody(Buffer.concat([arr(elem(1, Buffer.from("a"))), Buffer.from("z")]), true),
    /does not tile/);
  const mapBody = (() => {
    const h = Buffer.alloc(4); h.writeUInt32LE(1);
    const k = Buffer.from("k"); const kh = Buffer.alloc(2); kh.writeUInt16LE(1);
    return Buffer.concat([h, kh, k, elem(1, Buffer.from("v"))]);
  })();
  assert.deepEqual([...parseMapBody(mapBody, true)], [["k", "v"]]);
});

test("helium: maxPendingBytes bounds admitted frame bytes", async () => {
  const mock = await startMockV2({ delayMs: 60 });
  // One GET frame is 9 bytes; cap 18 admits exactly two.
  const c = await ClientV2.connect({ port: mock.port, decode: "utf8",
    maxPendingBytes: 18 });
  await c.set("k", "v"); // 10-byte frame, settles before the burst
  assert.equal(c.pendingBytes, 0);
  const inflight = [c.get("k"), c.get("k")];
  assert.equal(c.pendingCount, 2);
  assert.equal(c.pendingBytes, 18);
  await assert.rejects(c.get("k"),
    (e) => e.kind === "overloaded" && e.code === 11 &&
      e.executionState === "NOT_EXECUTED" && /maxPendingBytes/.test(e.message));
  assert.deepEqual(await Promise.all(inflight), ["v", "v"]);
  assert.equal(c.pendingCount, 0);
  assert.equal(c.pendingBytes, 0);
  // Pipeline payload counts whole against the byte cap.
  await assert.rejects(
    c.pipeline(new BatchV2().get("k").get("k").get("k")),
    (e) => e.kind === "overloaded");
  assert.equal(c.pendingBytes, 0);
  await assert.rejects(
    ClientV2.connect({ port: mock.port, maxPendingBytes: -1 }),
    (e) => e.kind === "invalid");
  await c.close(); await mock.close();
});
