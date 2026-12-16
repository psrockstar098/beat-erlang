// BEAT v2.2.1 JS SDK tests: golden vectors from the spec + mock-server
// integration (mock is own-code; real-server run: test/real-protocol.mjs).
import test from "node:test";
import assert from "node:assert/strict";
import {
  OP, FLAG, FEATURE, encodeFrame, decodeFrame, buildExt, encodeHelloRequest,
  decodeHelloReply, parseErrorBody, parsePushBody, parseArrayBody,
  ClientV2, PoolV2, BatchV2, connectAuto, BeatV2Error,
} from "../src/protocol.js";
import { startMockV2 } from "./mock-protocol-server.mjs";

const hex = (b) => Buffer.from(b).toString("hex");

// ---------------------------------------------------------- golden vectors
test("golden: GET frame", () => {
  assert.equal(hex(encodeFrame(OP.GET, Buffer.from("k"))), "02000100010000006b");
});
test("golden: SET frame", () => {
  assert.equal(hex(encodeFrame(OP.SET, Buffer.from("k"), Buffer.from("v"))),
    "03000100020000006b76");
});
test("golden: INCRBY k -2", () => {
  const args = Buffer.alloc(8); args.writeBigInt64LE(-2n);
  assert.equal(hex(encodeFrame(OP.INCRBY, Buffer.from("k"), args)),
    "06000100090000006bfeffffffffffffff");
});
test("golden: GET with HAS_ID 0x01020304 (id after header, not in body_len)", () => {
  assert.equal(hex(encodeFrame(OP.GET, Buffer.from("k"), null, { id: 0x01020304 })),
    "0202010001000000040302016b");
});
test("golden: QUIET SET", () => {
  assert.equal(hex(encodeFrame(OP.SET, Buffer.from("k"), Buffer.from("v"), { quiet: true })),
    "03010100020000006b76");
});
test("golden: SET with DURABILITY L3 ext (HAS_EXT bit4, ext_len incl itself)", () => {
  const ext = buildExt({ durability: 3 });
  assert.equal(hex(ext), "060001010003");
  assert.equal(hex(encodeFrame(OP.SET, Buffer.from("k"), Buffer.from("v"), { ext })),
    "03100100080000000600010100036b76");
});
test("golden: deadline+idempotency ext tiling", () => {
  const ext = buildExt({ deadlineMs: 250, idempotencyKey: Buffer.alloc(16, 0xab) });
  assert.equal(hex(ext), "1c00" + "020400fa000000" + "031000" + "ab".repeat(16));
});
test("golden: HELLO request 40B fixed + TLVs", () => {
  const f = encodeHelloRequest({});
  assert.equal(hex(f),
    "000000003a000000" + // header, body 58
    "02000200" + "ff030000" + "00000000" + // proto 2..2, features, required
    "00000001" + "00001000" + "00000400" + // 16MiB frame, 1MiB value, 256KiB push
    "00".repeat(16) + // ephemeral client_id
    "020700" + Buffer.from("beat-js").toString("hex") +
    "030500" + Buffer.from("0.2.0").toString("hex"));
});
test("golden: HELLO reply 50B fixed decode", () => {
  const body = Buffer.from(
    "0200" + "ff030000" + "00040000" + "00001000" + "00000001" + "10270000" +
    "00040000" + "00000001" + "00000400" + "01" + "03" + "00" + "00" +
    "2a00000000000000" + "005c2605", "hex");
  assert.equal(body.length, 50);
  const h = decodeHelloReply(body);
  assert.equal(h.proto, 2); assert.equal(h.features, 0x3ff);
  assert.equal(h.maxKey, 1024); assert.equal(h.maxValue, 1048576);
  assert.equal(h.maxFrameBody, 16777216); assert.equal(h.maxBatchOps, 10000);
  assert.equal(h.defaultDurability, 1); assert.equal(h.maxDurability, 3);
  assert.equal(h.authRequired, false); assert.equal(h.serverEpoch, 42n);
  assert.equal(h.idempotencyWindowMs, 86400000);
});
test("golden: INT reply decode", () => {
  const f = decodeFrame(Buffer.from("02000000080000002a00000000000000", "hex"));
  assert.equal(f.type, 2); assert.equal(f.body.readBigInt64LE(0), 42n); assert.equal(f.consumed, 16);
});
test("golden: ERROR reply structured (FEATURE, NOT_EXECUTED, missing bits)", () => {
  const frame = Buffer.from("070000000f000000" + "0500" + "00" + "00" + "0700" +
    "02" + "0400" + "04000000" + "6e6f", "hex");
  const f = decodeFrame(frame);
  const e = parseErrorBody(f.body, f.ext);
  assert.equal(e.code, 5); assert.equal(e.codeName, "FEATURE");
  assert.equal(e.executionState, "NOT_EXECUTED"); assert.equal(e.maybeCommitted, false);
  assert.equal(e.details.missingFeatures, 4); assert.equal(e.serverMessage, "no");
});
test("golden: PUSH body (channel, pattern, seq, epoch, payload)", () => {
  const body = Buffer.from("0400" + "6e657773" + "0000" +
    "0100000000000000" + "2a00000000000000" + "6869", "hex");
  const m = parsePushBody(body, true);
  assert.deepEqual([m.channel, m.pattern, m.seq, m.epoch, m.message],
    ["news", null, 1n, 42n, "hi"]);
});
test("golden: ARRAY with VALUE/NULL/INT elements", () => {
  const body = Buffer.from("03000000" + "01" + "01000000" + "61" +
    "00" + "00000000" + "02" + "08000000" + "0300000000000000", "hex");
  assert.deepEqual(parseArrayBody(body, true), ["a", null, 3]);
});
test("golden: BATCH envelope tiling", () => {
  const sub = Buffer.concat([encodeFrame(OP.GET, Buffer.from("a")),
    encodeFrame(OP.INCR, Buffer.from("b"))]);
  const f = encodeFrame(OP.BATCH, null, sub, { batch: true });
  assert.equal(hex(f), "1704000012000000" + "020001000100000061" + "050001000100000062");
});
test("codec: incomplete frame returns null, reserved flags rejected", () => {
  assert.equal(decodeFrame(Buffer.from("02000100", "hex")), null);
  assert.throws(() => decodeFrame(Buffer.from("0280000000000000", "hex")), /reserved/);
  assert.throws(() => decodeFrame(Buffer.from("0204000000000000", "hex")), /MORE/); // MORE on INT
});

// ------------------------------------------------------------- integration
async function withMock(opts, fn) {
  const m = await startMockV2(opts);
  try { return await fn(m.port); } finally { await m.close(); }
}

test("hello + basic ops, binary values, namespaces", () => withMock({}, async (port) => {
  const c = await ClientV2.connect({ port });
  assert.equal(c.hello.proto, 2);
  assert.equal(c.hello.features & FEATURE.BATCH, FEATURE.BATCH);
  assert.equal(await c.get("missing"), null);
  const bin = Buffer.from([0, 1, 2, 250, 10, 32, 255]);
  await c.set("bin", bin);
  assert.deepEqual(await c.get("bin"), bin);
  await c.set("empty", Buffer.alloc(0));
  assert.deepEqual(await c.get("empty"), Buffer.alloc(0)); // VALUE len0 != NULL
  assert.equal(await c.incr("n"), 1);
  assert.equal(await c.incrBy("n", 41), 42);
  assert.equal(await c.decrBy("n", 2), 40);
  assert.equal(await c.del("n"), 1);
  assert.equal(await c.del("n"), 0);
  assert.equal((await c.ping(Buffer.from("echo"))).toString(), "echo");
  await c.close();
}));

test("sets, members paging, expire/ttl, setex", () => withMock({}, async (port) => {
  const c = await ClientV2.connect({ port, decode: "utf8" });
  assert.equal(await c.addSet("s", "b"), 1);
  assert.equal(await c.addSet("s", "b"), 0);
  await c.addSet("s", "a"); await c.addSet("s", "c");
  assert.equal(await c.card("s"), 3);
  assert.equal(await c.hasSet("s", "a"), true);
  const page = await c.membersPage("s", 0n, 2);
  assert.deepEqual(page.items, ["a", "b"]); assert.equal(page.nextCursor, 2n);
  assert.deepEqual(await c.members("s"), ["a", "b", "c"]);
  assert.equal(await c.delSet("s", "b"), 1);
  await c.setEx("temp", 60000, "v");
  assert.equal(await c.get("temp"), "v");
  const ttl = await c.ttl("temp");
  assert.ok(ttl > 0 && ttl <= 60000);
  assert.equal(await c.ttl("nope"), -2);
  assert.equal(await c.expire("temp", 60000), true);
  assert.equal(await c.expire("nope", 60000), false);
  await assert.rejects(c.expire("temp", 0), /ttlMs/);
  await c.close();
}));

test("hash ops, mget/mset, scan, stats, channels", () => withMock({}, async (port) => {
  const c = await ClientV2.connect({ port, decode: "utf8" });
  await c.hSet("h", "f1", "v1"); await c.hSet("h", "f2", "v2");
  assert.equal(await c.hGet("h", "f1"), "v1");
  assert.equal(await c.hGet("h", "zz"), null);
  assert.equal(await c.hLen("h"), 2);
  assert.deepEqual([...(await c.hGetAll("h")).entries()].sort(), [["f1", "v1"], ["f2", "v2"]]);
  assert.equal(await c.hIncrBy("h", "count", 5), 5);
  assert.equal(await c.hDel("h", "f2"), 1);
  assert.equal(await c.mSet([["a", "1"], ["b", "2"]]), 2);
  assert.deepEqual(await c.mGet(["a", "missing", "b"]), ["1", null, "2"]);
  const scan = await c.scanPage("", 0n, 100);
  assert.ok(scan.items.includes("a"));
  const stats = await c.stats();
  assert.ok(stats.get("keys") >= 2);
  await c.close();
}));

test("pipeline + batch envelope, per-op errors, quiet sub-ops", () => withMock({}, async (port) => {
  const c = await ClientV2.connect({ port, decode: "utf8" });
  const r = await c.pipeline(new BatchV2().set("k", "v").get("k").incr("n").get("missing"));
  assert.deepEqual(r.map((x) => [x.ok, x.value]),
    [[true, undefined], [true, "v"], [true, 1], [true, null]]);
  const b = await c.batch(new BatchV2().set("k2", "v2").get("k2")
    .set("quiet-key", "q", { quiet: true }).incr("n"));
  assert.deepEqual(b.map((x) => [x.ok, x.value]),
    [[true, undefined], [true, "v2"], [true, undefined], [true, 2]]);
  assert.equal(await c.get("quiet-key"), "q");
  // illegal-in-batch rejected client-side, nothing sent
  await assert.rejects(c.batch([{ name: "subscribe", channel: "x" }]), /illegal inside BATCH/);
  await c.close();
}));

test("batch MORE splitting reassembles slots", () =>
  withMock({ maxFrameBody: 64 }, async (port) => {
    const c = await ClientV2.connect({ port, decode: "utf8" });
    await c.set("big", "x".repeat(40));
    const b = await c.batch(new BatchV2().get("big").get("big").get("big"));
    assert.equal(b.length, 3);
    assert.ok(b.every((x) => x.ok && x.value.length === 40));
    await c.close();
  }));

test("quiet write + durability meta + idempotency dedup", () => withMock({}, async (port) => {
  const c = await ClientV2.connect({ port, decode: "utf8" });
  await c.set("q", "1", { quiet: true });
  assert.equal(await c.get("q"), "1"); // later op completing implies quiet executed
  const meta = await c.set("d", "v", { durability: 3, meta: true });
  assert.equal(meta.ext.durabilityAchieved, 3);
  const key = ClientV2.idempotencyKey();
  assert.equal(await c.incrBy("ctr", 5, { idempotencyKey: key }), 5);
  assert.equal(await c.incrBy("ctr", 5, { idempotencyKey: key }), 5); // deduped, not 10
  await assert.rejects(c.incrBy("ctr", 7, { idempotencyKey: key }),
    (e) => e.codeName === "IDEMPOTENCY_CONFLICT" && e.executionState === "NOT_EXECUTED");
  await assert.rejects(c.get("q", { quiet: true }), /QUIET not legal/);
  await assert.rejects(c.mSet([["a", "1"]], { idempotencyKey: key }), /idempotencyKey not legal/);
  await c.close();
}));

test("feature gating: no QUIET/BATCH negotiated -> typed FEATURE, NOT_EXECUTED", () =>
  withMock({ features: FEATURE.PUSH_SAME_CONN }, async (port) => {
    const c = await ClientV2.connect({ port });
    await c.set("k", "v");
    await assert.rejects(c.set("k", "v", { quiet: true }),
      (e) => e.codeName === "FEATURE" && e.executionState === "NOT_EXECUTED");
    await assert.rejects(c.batch(new BatchV2().get("k")), (e) => e.codeName === "FEATURE");
    await assert.rejects(c.hSet("h", "f", "v"), (e) => e.codeName === "FEATURE");
    await c.close();
  }));

test("pub/sub same connection: push demux, seq, pattern, unsubscribe", () =>
  withMock({}, async (port) => {
    const c = await ClientV2.connect({ port, decode: "utf8" });
    const got = [];
    const sub = await c.subscribe("news", (m) => got.push(m));
    assert.equal(await c.publish("news", "hello"), 1);
    assert.equal(await c.get("x"), null); // replies still demuxed correctly
    await new Promise((r) => setTimeout(r, 30));
    assert.equal(got.length, 1);
    assert.deepEqual([got[0].channel, got[0].message, got[0].seq, got[0].gap],
      ["news", "hello", 1n, false]);
    const pgot = [];
    const psub = await c.pSubscribe("ev*", (m) => pgot.push(m));
    await c.publish("events", "e1");
    await new Promise((r) => setTimeout(r, 30));
    assert.equal(pgot[0].pattern, "ev*");
    assert.deepEqual(await c.channels("n*"), ["news"]);
    await sub.close(); await psub.close();
    assert.equal(await c.publish("news", "after"), 0);
    await c.close();
  }));

test("pool concurrent + pipeline-100 correctness", () => withMock({}, async (port) => {
  const pool = await PoolV2.create({ port, size: 4, decode: "utf8" });
  await Promise.all(Array.from({ length: 64 }, (_, i) => pool.set(`k${i}`, `v${i}`)));
  const vals = await Promise.all(Array.from({ length: 64 }, (_, i) => pool.get(`k${i}`)));
  assert.ok(vals.every((v, i) => v === `v${i}`));
  const b = new BatchV2();
  for (let i = 0; i < 100; i++) b.incr("pipe-ctr");
  const r = await pool.pipeline(b);
  assert.equal(r[99].value, 100);
  await pool.close();
}));

test("limits validated client-side before send", () => withMock({}, async (port) => {
  const c = await ClientV2.connect({ port });
  await assert.rejects(c.set("k", Buffer.alloc(1024 * 1024 + 1)), /max_value/);
  await assert.rejects(c.set("x".repeat(1025), "v"), /max_key/);
  await assert.rejects(c.publish("ch", Buffer.alloc(256 * 1024 + 1)), /max_push_payload/);
  await c.set("max", Buffer.alloc(1024 * 1024, 7)); // exactly 1MB ok
  assert.equal((await c.get("max")).length, 1024 * 1024);
  await c.close();
}));

test("auth: plaintext refused by default; insecure opt-in works vs mock", () =>
  withMock({ authToken: "s3cret" }, async (port) => {
    await assert.rejects(ClientV2.connect({ port, authToken: "s3cret" }), /plaintext/);
    const c = await ClientV2.connect({ port, authToken: "s3cret", allowInsecureAuth: true });
    await c.set("k", "v");
    assert.equal((await c.get("k")).toString(), "v");
    await c.close();
    await assert.rejects(
      ClientV2.connect({ port, authToken: "wrong", allowInsecureAuth: true }),
      (e) => e.codeName === "UNAUTHENTICATED");
  }));

test("v1 fallback: auto falls back only when allowed", () =>
  withMock({ mode: "v1" }, async (port) => {
    await assert.rejects(ClientV2.connect({ port, helloTimeoutMs: 300 }),
      (e) => e instanceof BeatV2Error);
    const c = await connectAuto({ port, helloTimeoutMs: 300, allowV1Fallback: true });
    assert.equal(c.protocolVersion, 1);
    await c.set("k", "v");
    assert.equal(await c.get("k"), "v");
    await c.close();
    await assert.rejects(connectAuto({ port, helloTimeoutMs: 300 }), /HELLO/);
  }));

test("reconnect resubscribes, never replays", () => withMock({}, async (port) => {
  const c = await ClientV2.connect({ port, decode: "utf8" });
  const got = [];
  await c.subscribe("news", (m) => got.push(m.message));
  await c.reconnect();
  assert.equal(await c.publish("news", "after-reconnect"), 1);
  await new Promise((r) => setTimeout(r, 30));
  assert.deepEqual(got, ["after-reconnect"]);
  await c.close();
}));

test("correlation id opt-in round-trips", () => withMock({}, async (port) => {
  const c = await ClientV2.connect({ port, decode: "utf8" });
  await c.set("k", "v");
  const r = await c.get("k", { id: 777, meta: true });
  assert.equal(r.value, "v"); assert.equal(r.id, 777);
  await c.close();
}));

test("pipeline/batch results: array semantics, held values, errors", () =>
  withMock({}, async (port) => {
    const c = await ClientV2.connect({ port, decode: "utf8" });
    await c.set("k", "v");
    const r = await c.pipeline(new BatchV2().get("k").incr("n").get("missing"));
    assert.ok(Array.isArray(r));
    assert.equal(r.length, 3);
    // Later traffic must not disturb borrowed reply bytes.
    for (let i = 0; i < 50; i++) await c.get("k");
    assert.deepEqual(r, [{ ok: true, value: "v" }, { ok: true, value: 1 },
      { ok: true, value: null }]);
    assert.deepEqual([...r].map((x) => x.value), ["v", 1, null]);
    assert.equal(JSON.parse(JSON.stringify(r))[0].value, "v");
    r[0] = { ok: false, error: new Error("x") };
    assert.equal(r[0].ok, false);
    const b = await c.batch(new BatchV2().get("k").get("k"));
    assert.deepEqual(b.map((x) => x.value), ["v", "v"]);
    // Per-op server error materializes as {ok:false,error}.
    await c.setCtr("max", 9223372036854775807n);
    const e = await c.pipeline(new BatchV2().incr("max")); // OVERFLOW
    assert.equal(e[0].ok, false);
    assert.ok(e[0].error instanceof BeatV2Error);
    await c.close();
  }));

test("int replies: safe-range Number, beyond-safe BigInt", () =>
  withMock({}, async (port) => {
    const c = await ClientV2.connect({ port });
    await c.setCtr("big", 9007199254740991n);
    assert.equal(await c.incr("big"), 9007199254740992n);
    await c.setCtr("neg", -9007199254740991n);
    assert.equal(await c.decrBy("neg", 1), -9007199254740992n);
    await c.setCtr("small", 41);
    assert.equal(await c.incr("small"), 42);
    await c.close();
  }));

test("auto-batch: concurrent burst coalesces, order + per-op errors preserved", () =>
  withMock({}, async (port) => {
    const c = await ClientV2.connect({ port, decode: "utf8" });
    await c.set("k", "v1");
    await c.setCtr("max", 9223372036854775807n);
    // Same-tick burst >=16: one BATCH envelope under the hood.
    // set-then-get in one burst must observe the set (wire order),
    // and the OVERFLOW incr rejects alone without failing siblings.
    const ops = [c.set("k", "v2"), c.get("k"),
      c.incr("max").then(() => "no-throw", (e) => e.codeName)];
    for (let i = 0; i < 61; i++) ops.push(c.get("k"));
    const r = await Promise.all(ops);
    assert.equal(r[1], "v2");
    assert.equal(r[2], "OVERFLOW");
    assert.ok(r.slice(3).every((v) => v === "v2"));
    // Sustained concurrent workers (peak learned, sticky coalescing).
    let done = 0;
    await Promise.all(Array.from({ length: 64 }, async () => {
      while (done < 640) { done++; assert.equal(await c.get("k"), "v2"); }
    }));
    await c.close();
    // Opt-out still correct.
    const c2 = await ClientV2.connect({ port, decode: "utf8", autoBatch: false });
    const vals = await Promise.all(Array.from({ length: 64 }, () => c2.get("k")));
    assert.ok(vals.every((v) => v === "v2"));
    await c2.close();
  }));

test("pool auto-batch: burst on one conn, invalid op rejects alone", () =>
  withMock({}, async (port) => {
    const pool = await PoolV2.create({ port, size: 8, decode: "utf8" });
    await pool.set("k", "v");
    const ops = [pool.set("k", "v2"), pool.get("k"),
      pool.get("").then(() => "no-throw", (e) => e.kind)];
    for (let i = 0; i < 61; i++) ops.push(pool.get("k"));
    const r = await Promise.all(ops);
    assert.equal(r[1], "v2");
    assert.equal(r[2], "invalid");
    assert.ok(r.slice(3).every((v) => v === "v2"));
    // Lone pool op still resolves (single dispatch, no envelope).
    assert.equal(await pool.get("k"), "v2");
    await pool.close();
  }));

test("subscribe: handler-only does not queue; late iterator gets new msgs", () =>
  withMock({}, async (port) => {
    const c = await ClientV2.connect({ port, decode: "utf8" });
    const got = [];
    const sub = await c.subscribe("news", (m) => got.push(m.message));
    await c.publish("news", "first");
    await new Promise((r) => setTimeout(r, 30));
    assert.deepEqual(got, ["first"]);
    const it = sub[Symbol.asyncIterator]();
    await c.publish("news", "second");
    const nxt = await it.next();
    assert.equal(nxt.value.message, "second"); // not the queued "first"
    await sub.close();
    await c.close();
  }));

test("ultra: varying keys, seq after burst, array pipeline, hot-arg validation", () =>
  withMock({}, async (port) => {
    const c = await ClientV2.connect({ port, decode: "utf8" });
    // Varying-key direct encode (unicode key/value byte lengths).
    for (let i = 0; i < 50; i++) await c.set(`kéy-${i}`, `vál-${i}`);
    for (let i = 0; i < 50; i++) assert.equal(await c.get(`kéy-${i}`), `vál-${i}`);
    // Burst teaches coalescing; sequential ops after it still work
    // (idle-streak peak decay) and a second burst still coalesces.
    const burst = await Promise.all(Array.from({ length: 64 }, () => c.get("kéy-1")));
    assert.ok(burst.every((v) => v === "vál-1"));
    for (let i = 0; i < 10; i++) assert.equal(await c.get("kéy-2"), "vál-2");
    const burst2 = await Promise.all(Array.from({ length: 64 }, (_, i) => c.incr("ctr")));
    assert.equal(Math.max(...burst2), 64);
    // Array-form pipeline of plain hot descriptors (prepared frames).
    const res = await c.pipeline([
      { name: "set", key: "pk", value: "pv" },
      { name: "get", key: "pk" },
      { name: "incr", key: "ctr" },
      { name: "del", key: "pk" },
      { name: "get", key: "pk" },
    ]);
    assert.deepEqual(res.map((r) => r.value), [undefined, "pv", 65, 1, null]);
    const bres = await c.batch([{ name: "get", key: "kéy-3" }, { name: "publish", channel: "ch", message: "hi" }]);
    assert.equal(bres[0].value, "vál-3");
    // Hot-arg validation mirrors the general encoder.
    await assert.rejects(c.get(""), /must not be empty/);
    await assert.rejects(c.publish("", "x"), /must not be empty/);
    await assert.rejects(c.set("k", "x".repeat(1024 * 1024 + 1)), /max_value/);
    assert.equal(await c.get("kéy-4"), "vál-4"); // connection still usable
    await c.close();
  }));
