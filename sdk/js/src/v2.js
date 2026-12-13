// BEAT Protocol v2.2.1 client for Node >= 18 and Bun. Zero dependencies.
// Spec: beat-protocol-design.md v2.2.1 (8-byte header, HELLO negotiation,
// BATCH/QUIET/PUSH, extension TLVs, durability L0-L3, structured errors).
//
// v1 stays in ./index.js untouched. connectAuto() tries v2 HELLO first and
// falls back to a v1 Client only when the caller allows it (never silently
// when binary values / auth were required).
//
// Safety contract (spec 9E/22): mutations are NEVER auto-retried. An IO
// failure or timeout after the frame was flushed surfaces
// executionState="MAYBE_COMMITTED" (maybeCommitted=true); before flush it
// is "NOT_EXECUTED". Reconnect redials + HELLO + resubscribes only; it
// never replays writes. BATCH is an envelope, not a transaction (9A).
import net from "node:net";
import tls from "node:tls";
import { randomBytes } from "node:crypto";
import { Client as ClientV1 } from "./index.js";

export const OP = Object.freeze({
  HELLO: 0x00, PING: 0x01, GET: 0x02, SET: 0x03, DEL: 0x04, INCR: 0x05,
  INCRBY: 0x06, DECRBY: 0x07, SETCTR: 0x08, ADDSET: 0x09, DELSET: 0x0a,
  HASSET: 0x0b, CARD: 0x0c, MEMBERS: 0x0d, EXPIRE: 0x0e, TTL: 0x0f,
  SETEX: 0x10, ADDSETEX: 0x11, PUBLISH: 0x12, SUBSCRIBE: 0x13,
  PSUBSCRIBE: 0x14, UNSUBSCRIBE: 0x15, CHANNELS: 0x16, BATCH: 0x17,
  STATS: 0x18, AUTH: 0x19, QUIT: 0x1a, CANCEL: 0x1b,
  HSET: 0x20, HGET: 0x21, HDEL: 0x22, HGETALL: 0x23, HLEN: 0x24,
  HINCRBY: 0x25, SCAN: 0x26, MGET: 0x27, MSET: 0x28,
});
export const REPLY = Object.freeze({
  OK: 0x00, VALUE: 0x01, INT: 0x02, BOOL: 0x03, NULL: 0x04, ARRAY: 0x05,
  MAP: 0x06, ERROR: 0x07, PUSH: 0x08, BATCH_REPLY: 0x09,
});
export const FLAG = Object.freeze({ QUIET: 0x01, HAS_ID: 0x02, BATCH: 0x04, HAS_EXT: 0x10, MORE: 0x04 });
export const FEATURE = Object.freeze({
  BATCH: 1 << 0, PUSH_SAME_CONN: 1 << 1, QUIET: 1 << 2, HAS_ID: 1 << 3,
  DEADLINE: 1 << 4, IDEMPOTENCY: 1 << 5, DURABILITY_LEVELS: 1 << 6,
  AUTH: 1 << 7, HASH_OPS: 1 << 8, MGET_MSET: 1 << 9,
});
export const ALL_FEATURES = 0x3ff;
export const ERR = Object.freeze({
  1: "MALFORMED", 2: "UNKNOWN_OP", 3: "UNKNOWN_EXTENSION", 4: "VERSION",
  5: "FEATURE", 6: "NOT_NEGOTIATED", 7: "ALREADY_NEGOTIATED",
  8: "UNAUTHENTICATED", 9: "FORBIDDEN", 10: "TOO_LARGE", 11: "OVERLOADED",
  12: "DEADLINE_EXCEEDED", 13: "CANCELLED", 14: "TYPE_ERROR", 15: "OVERFLOW",
  16: "IDEMPOTENCY_CONFLICT", 17: "IN_PROGRESS", 18: "DURABILITY_UNSUPPORTED",
  19: "CURSOR_EXPIRED", 20: "UNAVAILABLE", 21: "INTERNAL",
});
export const EXEC_STATE = Object.freeze(["NOT_EXECUTED", "MAYBE_COMMITTED", "EXECUTED_PARTIAL", "EXECUTED_FAILED"]);
export const DURABILITY = Object.freeze({ L0: 0, L1: 1, L2: 2, L3: 3 });
const MAX_VALUE = 1024 * 1024, MAX_FRAME = 16 * 1024 * 1024, MAX_PUSH = 256 * 1024;

// ------------------------------------------------------------------ errors
export class BeatV2Error extends Error {
  constructor(kind, message, { code = null, executionState = "NOT_EXECUTED", retryable = false, details = null, cause } = {}) {
    super(message);
    this.name = "BeatV2Error"; this.kind = kind; this.code = code;
    this.codeName = code != null ? (ERR[code] ?? `CODE_${code}`) : null;
    this.executionState = executionState;
    this.maybeCommitted = executionState === "MAYBE_COMMITTED";
    this.retryable = retryable; this.details = details;
    if (cause !== undefined) this.cause = cause;
  }
}
export class ServerErrorV2 extends BeatV2Error {
  constructor(code, executionState, retryable, details, serverMessage) {
    super("server", `beat v2: ${ERR[code] ?? code}: ${serverMessage}`,
      { code, executionState, retryable, details });
    this.name = "ServerErrorV2"; this.serverMessage = serverMessage;
  }
}
const localErr = (msg, code = 1) => new BeatV2Error("invalid", `beat v2: ${msg}`, { code });
const protoErr = (msg) => new BeatV2Error("protocol", `beat v2: protocol error: ${msg}`,
  { executionState: "MAYBE_COMMITTED" });

// ------------------------------------------------------------------- codec
export function toBytes(v, what = "value") {
  if (v == null) throw localErr(`${what} is required`);
  if (Buffer.isBuffer(v)) return v;
  if (v instanceof Uint8Array) return Buffer.from(v.buffer, v.byteOffset, v.byteLength);
  if (typeof v === "number" || typeof v === "bigint") return Buffer.from(String(v));
  if (typeof v === "string") return Buffer.from(v);
  throw localErr(`${what} must be string, Buffer or Uint8Array`);
}
function i64buf(v, what) {
  let b;
  try { b = typeof v === "bigint" ? v : BigInt(v); } catch { throw localErr(`${what} must be an i64 integer`); }
  if (typeof v === "number" && !Number.isSafeInteger(v)) throw localErr(`${what} outside safe integer range; pass BigInt`);
  if (b < -(2n ** 63n) || b > 2n ** 63n - 1n) throw localErr(`${what} outside i64 range`, 15);
  const buf = Buffer.allocUnsafe(8); buf.writeBigInt64LE(b); return buf;
}
const u16len = (b, what) => {
  if (b.length > 0xffff) throw localErr(`${what} too long (${b.length} > 65535)`, 10);
  const h = Buffer.allocUnsafe(2); h.writeUInt16LE(b.length); return Buffer.concat([h, b]);
};

/** Extension TLV block (spec 14). Returns null when empty. */
export function buildExt({ durability, deadlineMs, idempotencyKey, traceId } = {}) {
  const parts = [];
  if (durability !== undefined) {
    if (!Number.isInteger(durability) || durability < 0 || durability > 3)
      throw localErr("durability must be 0..3 (L0..L3)");
    parts.push(Buffer.from([0x01, 1, 0, durability]));
  }
  if (deadlineMs !== undefined) {
    if (!Number.isInteger(deadlineMs) || deadlineMs < 0 || deadlineMs > 600000)
      throw localErr("deadlineMs must be 0..600000");
    const b = Buffer.allocUnsafe(7); b[0] = 0x02; b.writeUInt16LE(4, 1); b.writeUInt32LE(deadlineMs, 3);
    parts.push(b);
  }
  for (const [type, v, what] of [[0x03, idempotencyKey, "idempotencyKey"], [0x04, traceId, "traceId"]]) {
    if (v === undefined) continue;
    const bytes = toBytes(v, what);
    if (bytes.length !== 16) throw localErr(`${what} must be exactly 16 bytes`);
    parts.push(Buffer.concat([Buffer.from([type, 16, 0]), bytes]));
  }
  if (!parts.length) return null;
  const body = Buffer.concat(parts);
  const head = Buffer.allocUnsafe(2); head.writeUInt16LE(body.length + 2);
  return Buffer.concat([head, body]);
}
export function parseExt(buf, off, extLen) {
  const ext = {}; let p = off + 2; const end = off + extLen;
  while (p < end) {
    if (p + 3 > end) throw protoErr("truncated extension TLV");
    const type = buf[p], len = buf.readUInt16LE(p + 1); p += 3;
    if (p + len > end) throw protoErr("extension TLV overruns block");
    const v = buf.subarray(p, p + len); p += len;
    if (type === 0x41 && len === 1) ext.durabilityAchieved = v[0];
    else if (type === 0x42 && len === 4) ext.appliedCount = v.readUInt32LE(0);
    else if (type === 0x43 && len === 1) ext.deduped = v[0] === 1;
    else if (type === 0x44 && len === 8) ext.serverEpoch = v.readBigUInt64LE(0);
    else if (type === 0x45) ext.outcomeBitmap = Buffer.from(v);
    else if (type < 0x80) (ext.unknown ??= []).push({ type, value: Buffer.from(v) });
    else throw protoErr(`critical unknown reply extension 0x${type.toString(16)}`);
  }
  if (p !== end) throw protoErr("extension block does not tile");
  return ext;
}

/** One request frame (spec 3.1). key/args/ext are Buffers (ext from buildExt). */
export function encodeFrame(opcode, key = null, args = null, { quiet = false, id = null, ext = null, batch = false } = {}) {
  const keyLen = key ? key.length : 0;
  const bodyLen = (ext ? ext.length : 0) + keyLen + (args ? args.length : 0);
  let flags = 0;
  if (quiet) flags |= FLAG.QUIET;
  if (id != null) flags |= FLAG.HAS_ID;
  if (batch) flags |= FLAG.BATCH;
  if (ext) flags |= FLAG.HAS_EXT;
  const headLen = 8 + (id != null ? 4 : 0);
  const buf = Buffer.allocUnsafe(headLen + bodyLen);
  buf[0] = opcode; buf[1] = flags;
  buf.writeUInt16LE(keyLen, 2); buf.writeUInt32LE(bodyLen, 4);
  let p = 8;
  if (id != null) { buf.writeUInt32LE(id >>> 0, p); p += 4; }
  if (ext) { ext.copy(buf, p); p += ext.length; }
  if (key) { key.copy(buf, p); p += keyLen; }
  if (args) args.copy(buf, p);
  return buf;
}

/** Parse one reply frame at buf[off..]. Returns null if incomplete. */
export function decodeFrame(buf, off = 0, maxBody = MAX_FRAME) {
  if (buf.length - off < 8) return null;
  const type = buf[off], flags = buf[off + 1];
  if (flags & ~0x16) throw protoErr(`reserved reply flag bits set (0x${flags.toString(16)})`);
  if ((flags & FLAG.MORE) && type !== REPLY.BATCH_REPLY) throw protoErr("MORE flag on non-BATCH_REPLY");
  const bodyLen = buf.readUInt32LE(off + 4);
  if (bodyLen > maxBody) throw protoErr(`reply body_len ${bodyLen} exceeds negotiated cap ${maxBody}`);
  const hasId = !!(flags & FLAG.HAS_ID);
  const total = 8 + (hasId ? 4 : 0) + bodyLen;
  if (buf.length - off < total) return null;
  let p = off + 8;
  const id = hasId ? buf.readUInt32LE(p) : null; if (hasId) p += 4;
  let ext = null, extLen = 0;
  if (flags & FLAG.HAS_EXT) {
    if (bodyLen < 2) throw protoErr("HAS_EXT with body_len < 2");
    extLen = buf.readUInt16LE(p);
    if (extLen < 2 || extLen > bodyLen) throw protoErr("ext_len out of range");
    ext = parseExt(buf, p, extLen);
  }
  return { type, flags, id, ext, body: buf.subarray(p + extLen, off + total), consumed: total };
}

function parseElement(buf, p, end, decode) {
  if (p + 5 > end) throw protoErr("truncated collection element");
  const tag = buf[p], len = buf.readUInt32LE(p + 1); p += 5;
  if (p + len > end) throw protoErr("collection element overruns body");
  const v = buf.subarray(p, p + len);
  let value;
  if (tag === 0) { if (len !== 0) throw protoErr("NULL element with len != 0"); value = null; }
  else if (tag === 1) value = decode ? v.toString() : Buffer.from(v);
  else if (tag === 2) { if (len !== 8) throw protoErr("INT element len != 8"); value = intValue(v); }
  else if (tag === 3) { if (len !== 1 || v[0] > 1) throw protoErr("bad BOOL element"); value = v[0] === 1; }
  else throw protoErr(`unknown element tag ${tag}`);
  return [value, p + len];
}
function intValue(b) {
  const v = b.readBigInt64LE(0);
  return v >= -9007199254740991n && v <= 9007199254740991n ? Number(v) : v;
}
export function parseArrayBody(body, decode = false, prefix = 0) {
  if (body.length < prefix + 4) throw protoErr("truncated ARRAY");
  const count = body.readUInt32LE(prefix);
  if (count > 40000) throw protoErr(`ARRAY count ${count} over cap`);
  const out = new Array(count); let p = prefix + 4;
  for (let i = 0; i < count; i++) { const [v, np] = parseElement(body, p, body.length, decode); out[i] = v; p = np; }
  if (p !== body.length) throw protoErr("ARRAY body does not tile");
  return out;
}
export function parseMapBody(body, decode = false) {
  if (body.length < 4) throw protoErr("truncated MAP");
  const count = body.readUInt32LE(0);
  if (count > 40000) throw protoErr(`MAP count ${count} over cap`);
  const out = new Map(); let p = 4;
  for (let i = 0; i < count; i++) {
    if (p + 2 > body.length) throw protoErr("truncated MAP key");
    const klen = body.readUInt16LE(p); p += 2;
    if (p + klen > body.length) throw protoErr("MAP key overruns body");
    const k = body.subarray(p, p + klen).toString(); p += klen;
    if (out.has(k)) throw protoErr("duplicate MAP key");
    const [v, np] = parseElement(body, p, body.length, decode); out.set(k, v); p = np;
  }
  if (p !== body.length) throw protoErr("MAP body does not tile");
  return out;
}
export function parseErrorBody(body, ext = null) {
  if (body.length < 6) throw protoErr("truncated ERROR body");
  const code = body.readUInt16LE(0);
  const state = EXEC_STATE[body[2]] ?? "MAYBE_COMMITTED";
  const retryable = body[3] === 1;
  const detailLen = body.readUInt16LE(4);
  if (6 + detailLen > body.length) throw protoErr("ERROR detail overruns body");
  const details = {};
  let p = 6; const end = 6 + detailLen;
  while (p < end) {
    if (p + 3 > end) throw protoErr("truncated ERROR detail TLV");
    const type = body[p], len = body.readUInt16LE(p + 1); p += 3;
    if (p + len > end) throw protoErr("ERROR detail TLV overruns");
    const v = body.subarray(p, p + len); p += len;
    if (type === 0x01 && len === 4) details.appliedCount = v.readUInt32LE(0);
    else if (type === 0x02 && len === 4) details.missingFeatures = v.readUInt32LE(0);
    else if (type === 0x03) details.limitName = v.toString();
    else if (type === 0x04 && len === 8) details.limitValue = v.readBigUInt64LE(0);
    else if (type === 0x05 && len === 4) details.targetId = v.readUInt32LE(0);
    else if (type === 0x06) details.outcomeBitmap = Buffer.from(v);
    else if (type === 0x07 && len === 16) details.traceId = Buffer.from(v);
    // unknown detail types skipped (spec 22)
  }
  if (ext?.appliedCount !== undefined && details.appliedCount === undefined)
    details.appliedCount = ext.appliedCount;
  if (ext?.outcomeBitmap && !details.outcomeBitmap) details.outcomeBitmap = ext.outcomeBitmap;
  const msg = body.subarray(end).toString();
  return new ServerErrorV2(code, state, retryable, details, msg);
}
export function parsePushBody(body, decode = false) {
  let p = 0;
  const readStr = () => {
    if (p + 2 > body.length) throw protoErr("truncated PUSH");
    const n = body.readUInt16LE(p); p += 2;
    if (p + n > body.length) throw protoErr("PUSH field overruns body");
    const s = body.subarray(p, p + n).toString(); p += n; return s;
  };
  const channel = readStr(); const pattern = readStr();
  if (p + 16 > body.length) throw protoErr("truncated PUSH seq/epoch");
  const seq = body.readBigUInt64LE(p); const epoch = body.readBigUInt64LE(p + 8); p += 16;
  const payload = body.subarray(p);
  return { channel, pattern: pattern || null, seq, epoch,
           message: decode ? payload.toString() : Buffer.from(payload) };
}

// ------------------------------------------------------------------- HELLO
export function encodeHelloRequest({ featuresSupported = ALL_FEATURES, featuresRequired = 0,
  maxFrameBodyRecv = MAX_FRAME, maxValueRecv = MAX_VALUE, maxPushPayloadRecv = MAX_PUSH,
  clientId = null, clientName = null, sdkName = "beat-js", sdkVersion = "0.2.0" } = {}) {
  const tlvs = [];
  for (const [type, v, max] of [[0x01, clientName, 64], [0x02, sdkName, 64], [0x03, sdkVersion, 32]]) {
    if (!v) continue;
    const b = Buffer.from(String(v)).subarray(0, max);
    tlvs.push(Buffer.concat([Buffer.from([type, b.length, 0]), b]));
  }
  const fixed = Buffer.alloc(40);
  fixed.writeUInt16LE(2, 0); fixed.writeUInt16LE(2, 2);
  fixed.writeUInt32LE(featuresSupported >>> 0, 4);
  fixed.writeUInt32LE(featuresRequired >>> 0, 8);
  fixed.writeUInt32LE(maxFrameBodyRecv >>> 0, 12);
  fixed.writeUInt32LE(maxValueRecv >>> 0, 16);
  fixed.writeUInt32LE(maxPushPayloadRecv >>> 0, 20);
  if (clientId) toBytes(clientId, "clientId").copy(fixed, 24, 0, 16);
  return encodeFrame(OP.HELLO, null, Buffer.concat([fixed, ...tlvs]));
}
export function decodeHelloReply(body) {
  if (body.length < 50) throw protoErr("HELLO reply fixed part < 50 bytes");
  const h = {
    proto: body.readUInt16LE(0), features: body.readUInt32LE(2),
    maxKey: body.readUInt32LE(6), maxValue: body.readUInt32LE(10),
    maxFrameBody: body.readUInt32LE(14), maxBatchOps: body.readUInt32LE(18),
    maxInflightFrames: body.readUInt32LE(22), maxInflightBytes: body.readUInt32LE(26),
    maxPushPayload: body.readUInt32LE(30), defaultDurability: body[34],
    maxDurability: body[35], authRequired: body[36] === 1,
    serverEpoch: body.readBigUInt64LE(38), idempotencyWindowMs: body.readUInt32LE(46),
    maxFrameBodyToServer: MAX_FRAME, maxValueToServer: MAX_VALUE,
    nodeId: null, serverVersion: null,
  };
  let p = 50;
  while (p < body.length) {
    if (p + 3 > body.length) throw protoErr("truncated HELLO TLV");
    const type = body[p], len = body.readUInt16LE(p + 1); p += 3;
    if (p + len > body.length) throw protoErr("HELLO TLV overruns body");
    const v = body.subarray(p, p + len); p += len;
    if (type === 0x41) h.nodeId = v.toString();
    else if (type === 0x42) h.serverVersion = v.toString();
    else if (type === 0x43 && len === 4) h.maxFrameBodyToServer = v.readUInt32LE(0);
    else if (type === 0x44 && len === 4) h.maxValueToServer = v.readUInt32LE(0);
    // unknown HELLO TLVs skipped (spec 15)
  }
  return h;
}

// ------------------------------------------------------- op descriptors
// {name, key, value, member, field, delta, ttlMs, cursor, count, channel,
//  message, pattern, keys, pairs, token, targetId, payload, opts}
const WRITE_OPS = new Set(["set","del","incr","incrby","decrby","setctr","addset","delset",
  "expire","setex","addsetex","hset","hdel","hincrby","mset"]);
const QUIET_OK = new Set([...WRITE_OPS, "publish"]);
const IDEM_OK = new Set([...WRITE_OPS].filter((n) => n !== "mset"));
const EXPECT = { ping: "any", get: "value", hget: "value", set: "ok", setex: "ok",
  addsetex: "ok", setctr: "ok", subscribe: "ok", psubscribe: "ok", unsubscribe: "ok",
  hset: "ok", auth: "ok", quit: "ok", del: "int", incr: "int", incrby: "int",
  decrby: "int", addset: "int", delset: "int", card: "int", ttl: "int",
  publish: "int", hdel: "int", hlen: "int", hincrby: "int", cancel: "int",
  mset: "int", hasset: "bool", expire: "bool", members: "members", scan: "scan",
  channels: "array", mget: "array", hgetall: "map", stats: "map" };
const OPCODE = { ping: OP.PING, get: OP.GET, set: OP.SET, del: OP.DEL, incr: OP.INCR,
  incrby: OP.INCRBY, decrby: OP.DECRBY, setctr: OP.SETCTR, addset: OP.ADDSET,
  delset: OP.DELSET, hasset: OP.HASSET, card: OP.CARD, members: OP.MEMBERS,
  expire: OP.EXPIRE, ttl: OP.TTL, setex: OP.SETEX, addsetex: OP.ADDSETEX,
  publish: OP.PUBLISH, subscribe: OP.SUBSCRIBE, psubscribe: OP.PSUBSCRIBE,
  unsubscribe: OP.UNSUBSCRIBE, channels: OP.CHANNELS, stats: OP.STATS,
  auth: OP.AUTH, quit: OP.QUIT, cancel: OP.CANCEL, hset: OP.HSET, hget: OP.HGET,
  hdel: OP.HDEL, hgetall: OP.HGETALL, hlen: OP.HLEN, hincrby: OP.HINCRBY,
  scan: OP.SCAN, mget: OP.MGET, mset: OP.MSET };

function encodeOp(d, lim) {
  const name = d.name, opts = d.opts ?? {};
  const opcode = OPCODE[name];
  if (opcode === undefined) throw localErr(`unknown op ${name}`, 2);
  if (opts.quiet && !QUIET_OK.has(name))
    throw localErr(`QUIET not legal on ${name} (spec 5)`);
  if (opts.idempotencyKey !== undefined && !IDEM_OK.has(name))
    throw localErr(`idempotencyKey not legal on ${name} (single-key writes only, spec 18)`);
  const keyOf = (v, what = "key", allowEmpty = false) => {
    const b = toBytes(v, what);
    if (!allowEmpty && b.length === 0) throw localErr(`${what} must not be empty`);
    if (b.length > lim.maxKey) throw localErr(`${what} ${b.length} > max_key ${lim.maxKey}`, 10);
    return b;
  };
  const valueOf = (v, what = "value") => {
    const b = toBytes(v, what);
    if (b.length > lim.maxValueToServer)
      throw localErr(`${what} ${b.length} > max_value ${lim.maxValueToServer}`, 10);
    return b;
  };
  const ttlOf = () => {
    const t = d.ttlMs;
    if (!Number.isInteger(t) || t < 1 || t > 2147483647)
      throw localErr("ttlMs must be 1..2147483647 (spec 23)");
    return i64buf(t, "ttlMs");
  };
  const pageOf = () => {
    const count = d.count ?? 1000;
    if (!Number.isInteger(count) || count < 1 || count > 10000)
      throw localErr("count must be 1..10000");
    const b = Buffer.allocUnsafe(12);
    b.writeBigUInt64LE(BigInt(d.cursor ?? 0)); b.writeUInt32LE(count, 8); return b;
  };
  let key = null, args = null;
  switch (name) {
    case "ping": args = d.payload != null ? toBytes(d.payload, "payload") : null; break;
    case "get": case "del": case "incr": case "card": case "ttl": case "hgetall": case "hlen":
      key = keyOf(d.key); break;
    case "set": key = keyOf(d.key); args = valueOf(d.value); break;
    case "incrby": case "decrby": case "setctr":
      key = keyOf(d.key); args = i64buf(d.delta ?? d.value, "delta"); break;
    case "addset": case "delset": case "hasset":
      key = keyOf(d.key); args = u16len(toBytes(d.member, "member"), "member"); break;
    case "members": key = keyOf(d.key); args = pageOf(); break;
    case "scan": key = keyOf(d.key ?? "", "prefix", true); args = pageOf(); break;
    case "expire": key = keyOf(d.key); args = ttlOf(); break;
    case "setex": key = keyOf(d.key); args = Buffer.concat([ttlOf(), valueOf(d.value)]); break;
    case "addsetex":
      key = keyOf(d.key);
      args = Buffer.concat([ttlOf(), u16len(toBytes(d.member, "member"), "member")]); break;
    case "publish": {
      key = keyOf(d.channel, "channel");
      const m = toBytes(d.message, "message");
      if (m.length > lim.maxPushPayload)
        throw localErr(`publish payload ${m.length} > max_push_payload ${lim.maxPushPayload}`, 10);
      args = m; break;
    }
    case "subscribe": key = keyOf(d.channel, "channel"); break;
    case "psubscribe": key = keyOf(d.pattern, "pattern"); break;
    case "unsubscribe":
      key = d.channel != null ? keyOf(d.channel, "channel") : null; break;
    case "channels": key = d.pattern != null ? keyOf(d.pattern, "pattern") : null; break;
    case "stats": case "quit": break;
    case "auth": {
      const t = toBytes(d.token, "token");
      if (t.length > 4096) throw localErr("auth token > 4096 bytes", 10);
      args = t; break;
    }
    case "cancel": {
      args = Buffer.allocUnsafe(4); args.writeUInt32LE((d.targetId ?? 0) >>> 0); break;
    }
    case "hset":
      key = keyOf(d.key);
      args = Buffer.concat([u16len(toBytes(d.field, "field"), "field"), valueOf(d.value)]); break;
    case "hget": case "hdel":
      key = keyOf(d.key); args = u16len(toBytes(d.field, "field"), "field"); break;
    case "hincrby":
      key = keyOf(d.key);
      args = Buffer.concat([u16len(toBytes(d.field, "field"), "field"), i64buf(d.delta, "delta")]); break;
    case "mget": {
      const keys = d.keys ?? [];
      if (!keys.length || keys.length > 10000) throw localErr("mget count must be 1..10000");
      const parts = [Buffer.allocUnsafe(4)]; parts[0].writeUInt32LE(keys.length);
      for (const k of keys) parts.push(u16len(keyOf(k), "key"));
      args = Buffer.concat(parts); break;
    }
    case "mset": {
      const pairs = d.pairs ?? [];
      if (!pairs.length || pairs.length > 10000) throw localErr("mset count must be 1..10000");
      const parts = [Buffer.allocUnsafe(4)]; parts[0].writeUInt32LE(pairs.length);
      for (const [k, v] of pairs) {
        const kb = keyOf(k), vb = valueOf(v);
        const vh = Buffer.allocUnsafe(4); vh.writeUInt32LE(vb.length);
        parts.push(u16len(kb, "key"), vh, vb);
      }
      args = Buffer.concat(parts); break;
    }
  }
  const ext = buildExt(opts);
  const frame = encodeFrame(opcode, key, args, { quiet: !!opts.quiet, id: opts.id ?? null, ext });
  if (frame.length - 8 - (opts.id != null ? 4 : 0) > lim.maxFrameBodyToServer)
    throw localErr(`frame body exceeds max_frame_body_to_server ${lim.maxFrameBodyToServer}`, 10);
  return frame;
}
function featureGate(d, features) {
  const opts = d.opts ?? {};
  if (!opts.quiet && opts.id == null && opts.deadlineMs === undefined &&
      opts.idempotencyKey === undefined && opts.durability === undefined &&
      !["hset","hget","hdel","hgetall","hlen","hincrby","mget","mset","auth"].includes(d.name))
    return;
  const need = [];
  if (opts.quiet) need.push(FEATURE.QUIET);
  if (opts.id != null) need.push(FEATURE.HAS_ID);
  if (opts.deadlineMs !== undefined) need.push(FEATURE.DEADLINE);
  if (opts.idempotencyKey !== undefined) need.push(FEATURE.IDEMPOTENCY);
  if (opts.durability !== undefined) need.push(FEATURE.DURABILITY_LEVELS);
  if (["hset","hget","hdel","hgetall","hlen","hincrby"].includes(d.name)) need.push(FEATURE.HASH_OPS);
  if (d.name === "mget" || d.name === "mset") need.push(FEATURE.MGET_MSET);
  if (d.name === "auth") need.push(FEATURE.AUTH);
  for (const f of need)
    if (!(features & f))
      throw new BeatV2Error("server", "beat v2: FEATURE not negotiated",
        { code: 5, executionState: "NOT_EXECUTED", details: { missingFeatures: f } });
}

/** Reusable batch/pipeline builder. BATCH is not a transaction (spec 9A). */
export class BatchV2 {
  constructor() { this.ops = []; this.version = 0; }
  add(d) { this.ops.push(d); this.version++; return this; }
  get length() { return this.ops.length; }
  reset() { this.ops.length = 0; this.version++; return this; }
  ping(payload) { return this.add({ name: "ping", payload }); }
  get(key, opts) { return this.add({ name: "get", key, opts }); }
  set(key, value, opts) { return this.add({ name: "set", key, value, opts }); }
  del(key, opts) { return this.add({ name: "del", key, opts }); }
  incr(key, opts) { return this.add({ name: "incr", key, opts }); }
  incrBy(key, delta, opts) { return this.add({ name: "incrby", key, delta, opts }); }
  decrBy(key, delta, opts) { return this.add({ name: "decrby", key, delta, opts }); }
  setCtr(key, value, opts) { return this.add({ name: "setctr", key, value, opts }); }
  addSet(key, member, opts) { return this.add({ name: "addset", key, member, opts }); }
  delSet(key, member, opts) { return this.add({ name: "delset", key, member, opts }); }
  hasSet(key, member, opts) { return this.add({ name: "hasset", key, member, opts }); }
  card(key, opts) { return this.add({ name: "card", key, opts }); }
  members(key, opts) { return this.add({ name: "members", key, ...(opts ?? {}) }); }
  expire(key, ttlMs, opts) { return this.add({ name: "expire", key, ttlMs, opts }); }
  ttl(key, opts) { return this.add({ name: "ttl", key, opts }); }
  setEx(key, ttlMs, value, opts) { return this.add({ name: "setex", key, ttlMs, value, opts }); }
  publish(channel, message, opts) { return this.add({ name: "publish", channel, message, opts }); }
  hSet(key, field, value, opts) { return this.add({ name: "hset", key, field, value, opts }); }
  hGet(key, field, opts) { return this.add({ name: "hget", key, field, opts }); }
  mGet(keys, opts) { return this.add({ name: "mget", keys, opts }); }
  mSet(pairs, opts) { return this.add({ name: "mset", pairs, opts }); }
}

// ------------------------------------------------------------------ client
function normalizeOpts(o = {}) {
  if (typeof o === "string") o = { addr: o };
  let host = o.host ?? "127.0.0.1", port = o.port ?? 5555;
  if (o.addr) { const i = o.addr.lastIndexOf(":"); host = o.addr.slice(0, i); port = Number(o.addr.slice(i + 1)); }
  return { host, port, timeoutMs: o.timeoutMs ?? 0, helloTimeoutMs: o.helloTimeoutMs ?? 1000,
    tls: o.tls ?? null, localAddress: o.localAddress, decode: o.decode ?? "buffer",
    featuresRequired: o.featuresRequired ?? 0, clientId: o.clientId ?? null,
    clientName: o.clientName ?? null, authToken: o.authToken ?? null,
    allowInsecureAuth: !!o.allowInsecureAuth, allowV1Fallback: !!o.allowV1Fallback,
    autoReconnect: !!o.autoReconnect, onPush: o.onPush ?? null, onGap: o.onGap ?? null,
    maxFrameBodyRecv: o.maxFrameBodyRecv ?? MAX_FRAME, maxValueRecv: o.maxValueRecv ?? MAX_VALUE,
    maxPushPayloadRecv: o.maxPushPayloadRecv ?? MAX_PUSH };
}

export class ClientV2 {
  #opts; #sock = null; #buf = null; #pending = []; #head = 0;
  #outbox = []; #flushQueued = false; #closed = true; #everConnected = false;
  #hot = { get: null, set: null, incr: null }; // {key, value, frame}
  // Single-flight fast path: sole in-flight op on an idle connection
  // uses fields, not an entry object (v1 SDK shape).
  #single = null; // {resolve, reject, expect, mutation, timer}
  #subs = new Map(); // channel -> Set<handler>; pattern subs keyed "p:"+pattern
  #seqSeen = new Map(); #nextId = 1;
  hello = null; protocolVersion = 2; lastMeta = null;

  constructor(opts) { this.#opts = normalizeOpts(opts); }
  get closed() { return this.#closed; }
  get addr() { return `${this.#opts.host}:${this.#opts.port}`; }
  get pendingCount() { return this.#pending.length - this.#head + this.#outbox.length + (this.#single ? 1 : 0); }
  get #lim() {
    const h = this.hello;
    return h ? { maxKey: h.maxKey, maxValueToServer: h.maxValueToServer,
        maxFrameBodyToServer: h.maxFrameBodyToServer, maxPushPayload: h.maxPushPayload }
      : { maxKey: 1024, maxValueToServer: MAX_VALUE, maxFrameBodyToServer: MAX_FRAME, maxPushPayload: MAX_PUSH };
  }
  get #decode() { return this.#opts.decode === "utf8"; }

  static async connect(opts) { const c = new ClientV2(opts); await c.#dial(); return c; }

  #dial() {
    const o = this.#opts;
    return new Promise((resolve, reject) => {
      const sock = o.tls
        ? tls.connect({ host: o.host, port: o.port, localAddress: o.localAddress, ...o.tls })
        : net.connect({ host: o.host, port: o.port, localAddress: o.localAddress });
      sock.setNoDelay(true);
      this.#sock = sock; this.#buf = null; this.#pending = []; this.#head = 0; this.#outbox = [];
      let settled = false;
      const fail = (e) => { if (!settled) { settled = true; sock.destroy(); reject(e); } };
      const dialTimer = o.timeoutMs ? setTimeout(() =>
        fail(new BeatV2Error("timeout", "beat v2: connect timeout")), o.timeoutMs) : null;
      sock.on("error", (e) => {
        if (this.#sock !== sock) return; // stale socket from before reconnect
        if (!settled) { clearTimeout(dialTimer); fail(new BeatV2Error("io", `beat v2: ${e.message}`, { cause: e })); }
        else this.#onDead(new BeatV2Error("io", `beat v2: ${e.message}`, { cause: e }));
      });
      sock.once(o.tls ? "secureConnect" : "connect", async () => {
        clearTimeout(dialTimer);
        try {
          await this.#hello(sock);
          this.#closed = false; this.#everConnected = true;
          sock.on("data", (d) => { if (this.#sock === sock) this.#onData(d); });
          sock.on("close", () => { if (this.#sock === sock && settled)
            this.#onDead(new BeatV2Error("closed", "beat v2: connection closed")); });
          if (o.authToken && (this.hello.authRequired || o.authAlways)) await this.#auth();
          // resubscribe after reconnect (never replay writes)
          for (const key of this.#subs.keys()) {
            if (key.startsWith("p:")) await this.#op({ name: "psubscribe", pattern: key.slice(2) });
            else await this.#op({ name: "subscribe", channel: key });
          }
          settled = true;
          resolve();
        } catch (e) { this.#closed = true; fail(e); }
      });
    });
  }

  #hello(sock) {
    const o = this.#opts;
    return new Promise((resolve, reject) => {
      let buf = Buffer.alloc(0);
      const timer = setTimeout(() => done(new BeatV2Error("timeout",
        "beat v2: HELLO timeout (server may be v1-only)", { code: 4 })), o.helloTimeoutMs);
      const onData = (d) => {
        buf = buf.length ? Buffer.concat([buf, d]) : d;
        // v1 server answering in text: "-ERR ..." — clean downgrade signal.
        if (buf[0] === 0x2d || buf[0] === 0x2b) // '-' or '+'
          return done(new BeatV2Error("version", "beat v2: server answered v1 text to HELLO", { code: 4 }));
        let frame;
        try { frame = decodeFrame(buf, 0, o.maxFrameBodyRecv); }
        catch (e) { return done(e); }
        if (!frame) return;
        if (frame.type === REPLY.ERROR) return done(parseErrorBody(frame.body, frame.ext));
        if (frame.type !== REPLY.OK) return done(protoErr(`HELLO reply type ${frame.type}`));
        try { this.hello = decodeHelloReply(frame.body); }
        catch (e) { return done(e); }
        if (this.hello.proto !== 2)
          return done(new BeatV2Error("version", `beat v2: server selected proto ${this.hello.proto}`, { code: 4 }));
        if (buf.length > frame.consumed) this.#buf = Buffer.from(buf.subarray(frame.consumed));
        done(null);
      };
      const onClose = () => done(new BeatV2Error("version",
        "beat v2: connection closed during HELLO (server may be v1-only)", { code: 4 }));
      const done = (e) => {
        clearTimeout(timer); sock.off("data", onData); sock.off("close", onClose);
        e ? reject(e) : resolve();
      };
      sock.on("data", onData); sock.once("close", onClose);
      sock.write(encodeHelloRequest({ featuresRequired: o.featuresRequired,
        maxFrameBodyRecv: o.maxFrameBodyRecv, maxValueRecv: o.maxValueRecv,
        maxPushPayloadRecv: o.maxPushPayloadRecv, clientId: o.clientId, clientName: o.clientName }));
    });
  }

  async #auth() {
    if (!this.#opts.tls && !this.#opts.allowInsecureAuth)
      throw new BeatV2Error("forbidden",
        "beat v2: refusing AUTH over plaintext (set tls or allowInsecureAuth for loopback dev)",
        { code: 9 });
    await this.#op({ name: "auth", token: this.#opts.authToken });
  }

  async reconnect() {
    const subs = this.#subs;
    this.#teardown(new BeatV2Error("closed", "beat v2: reconnecting"));
    this.#sock?.destroy(); this.#sock = null;
    this.#subs = subs; // #dial resubscribes
    await this.#dial();
    return this;
  }
  async close() {
    if (this.#closed) return;
    try { await this.#op({ name: "quit" }); } catch { /* already gone */ }
    this.#teardown(new BeatV2Error("closed", "beat v2: client closed"));
    this.#sock?.destroy();
  }
  #teardown(e) {
    this.#closed = true;
    if (this.#single) {
      const s = this.#single; this.#single = null;
      if (s.timer) clearTimeout(s.timer);
      const state = s.mutation ? "MAYBE_COMMITTED" : "NOT_EXECUTED";
      s.reject(new BeatV2Error(e.kind, e.message,
        { code: e.code, executionState: state, cause: e.cause }));
    }
    for (let i = this.#head; i < this.#pending.length; i++) this.#failEntry(this.#pending[i], e);
    for (const en of this.#outbox) this.#failEntry(en, e, false);
    this.#pending = []; this.#head = 0; this.#outbox = [];
  }
  #onDead(e) {
    if (this.#closed) return;
    this.#teardown(e);
    this.#sock?.destroy();
  }
  #failEntry(en, e, written = en.written) {
    if (en.timer) clearTimeout(en.timer);
    if (en.settled) return; en.settled = true;
    const state = written && en.mutation ? "MAYBE_COMMITTED" : "NOT_EXECUTED";
    if (en.bulk) { // pipeline: per-op results, never a bare rejection
      const err = e instanceof BeatV2Error
        ? new BeatV2Error(e.kind, e.message, { code: e.code, executionState: state, retryable: e.retryable, details: e.details, cause: e.cause }) : e;
      for (const slot of en.bulk.slots)
        if (!en.bulk.results[slot.i]) en.bulk.results[slot.i] = { ok: false, error: err };
      en.resolve(en.bulk.results);
      return;
    }
    en.reject(e instanceof BeatV2Error
      ? new BeatV2Error(e.kind, e.message, { code: e.code, executionState: state, retryable: e.retryable, details: e.details, cause: e.cause })
      : e);
  }

  // ------------------------------------------------------------ execution
  async #ensure() {
    if (!this.#closed) return;
    if (this.#opts.autoReconnect && this.#everConnected) { await this.reconnect(); return; }
    throw new BeatV2Error("closed", "beat v2: client is closed");
  }
  #op(d) {
    if (!this.#closed) {
      try { return this.#enqueue(d); } catch (e) { return Promise.reject(e); }
    }
    return this.#ensure().then(() => this.#enqueue(d));
  }
  #enqueue(d) {
    const opts = d.opts ?? {};
    featureGate(d, this.hello?.features ?? ALL_FEATURES);
    let frame = null;
    if (!d.opts && (d.name === "get" || d.name === "incr" || d.name === "set")) {
      const h = this.#hot[d.name];
      if (h && h.key === d.key && h.value === d.value) frame = h.frame;
      else { frame = encodeOp(d, this.#lim); this.#hot[d.name] = { key: d.key, value: d.value, frame }; }
    } else frame = encodeOp(d, this.#lim);
    if (!d.opts && !this.#single && this.#outbox.length === 0 &&
        this.#pending.length === this.#head && !this.#closed) {
      return new Promise((resolve, reject) => {
        const single = { resolve, reject, expect: EXPECT[d.name] ?? "any",
          mutation: WRITE_OPS.has(d.name) || d.name === "publish", timer: null };
        const t = this.#opts.timeoutMs;
        if (t) single.timer = setTimeout(() => {
          const e = new BeatV2Error("timeout", `beat v2: ${d.name} timed out after ${t}ms`);
          if (this.#single === single) this.#single = null;
          single.reject(new BeatV2Error("timeout", e.message,
            { executionState: single.mutation ? "MAYBE_COMMITTED" : "NOT_EXECUTED" }));
          this.#onDead(e);
        }, t);
        this.#single = single;
        this.#sock.write(frame, (err) => {
          if (err) this.#onDead(new BeatV2Error("io",
            `beat v2: write failed: ${err.message}`, { cause: err }));
        });
      });
    }
    if (opts.quiet) { // no reply slot; resolve once flushed to the socket
      return new Promise((resolve, reject) => {
        this.#pushOut({ frame, resolve, reject, quiet: true, mutation: true,
          expect: "ok", name: d.name, written: false, settled: false, timer: null });
      });
    }
    return new Promise((resolve, reject) => {
      const en = { frame, resolve, reject, quiet: false, mutation: WRITE_OPS.has(d.name) || d.name === "publish",
        expect: EXPECT[d.name] ?? "any", name: d.name, written: false, settled: false,
        timer: null, meta: !!opts.meta, batch: null, bulk: null, id: opts.id ?? null };
      const t = opts.timeoutMs ?? this.#opts.timeoutMs;
      if (t) en.timer = setTimeout(() => {
        const e = new BeatV2Error("timeout", `beat v2: ${d.name} timed out after ${t}ms`);
        this.#failEntry(en, e);
        this.#onDead(e); // stream desync: connection unusable
      }, t);
      if (opts.signal) {
        if (opts.signal.aborted) { clearTimeout(en.timer); throw new BeatV2Error("canceled", "beat v2: aborted before send"); }
        opts.signal.addEventListener("abort", () => {
          const e = new BeatV2Error("canceled", "beat v2: aborted");
          this.#failEntry(en, e); this.#onDead(e);
        }, { once: true });
      }
      this.#pushOut(en);
    });
  }
  #pushOut(en) {
    if (this.#closed) { this.#failEntry(en, new BeatV2Error("closed", "beat v2: client is closed"), false); return; }
    const idle = !this.#single && this.#outbox.length === 0 && this.#pending.length === this.#head;
    this.#outbox.push(en);
    if (idle) this.#flush(); // sequential fast path: write now, no tick delay
    else if (!this.#flushQueued) {
      this.#flushQueued = true;
      queueMicrotask(() => { this.#flushQueued = false; this.#flush(); });
    }
  }
  #flush() {
    if (!this.#outbox.length || this.#closed) return;
    const entries = this.#outbox; this.#outbox = [];
    let payload;
    if (entries.length === 1) payload = entries[0].frame;
    else {
      let total = 0; for (const e of entries) total += e.frame.length;
      payload = Buffer.allocUnsafe(total);
      let p = 0; for (const e of entries) { e.frame.copy(payload, p); p += e.frame.length; }
    }
    for (const e of entries) {
      e.written = true;
      if (!e.quiet) this.#pending.push(e);
    }
    this.#sock.write(payload, (err) => {
      if (err) this.#onDead(new BeatV2Error("io", `beat v2: write failed: ${err.message}`, { cause: err }));
      else for (const e of entries) if (e.quiet && !e.settled) { e.settled = true; e.resolve(undefined); }
    });
  }

  #onData(chunk) {
    let buf = this.#buf ? Buffer.concat([this.#buf, chunk]) : chunk;
    this.#buf = null;
    let off = 0;
    try {
      while (off < buf.length) {
        // fast path: plain reply (no id/ext), simple type, FIFO head waiting
        if (buf.length - off >= 8 && buf[off + 1] === 0 && buf[off] <= 4) {
          const bodyLen = buf.readUInt32LE(off + 4);
          if (buf.length - off >= 8 + bodyLen) {
            const en0 = this.#pending[this.#head];
            if (this.#single) { // single was written first, always
              const single = this.#single; this.#single = null;
              if (single.timer) clearTimeout(single.timer);
              const type = buf[off];
              const body = buf.subarray(off + 8, off + 8 + bodyLen);
              off += 8 + bodyLen;
              this.lastMeta = null;
              try {
                single.resolve(this.#convert(single.expect,
                  { type, flags: 0, id: null, ext: null, body }));
              } catch (e) { single.reject(e); this.#onDead(e); }
              continue;
            }
            if (en0 && !en0.batch) {
              const type = buf[off];
              const body = buf.subarray(off + 8, off + 8 + bodyLen);
              off += 8 + bodyLen;
              const frame = { type, flags: 0, id: null, ext: null, body };
              if (en0.bulk) {
                const slot = en0.bulk.slots[en0.bulk.next++];
                if (slot.expect === "value" && (type === 1 || type === 4))
                  en0.bulk.results[slot.i] = { ok: true, value: type === 4 ? null
                    : this.#decode ? body.toString() : Buffer.from(body) };
                else if (slot.expect === "int" && type === 2 && bodyLen === 8)
                  en0.bulk.results[slot.i] = { ok: true, value: intValue(body) };
                else if (slot.expect === "ok" && type === 0)
                  en0.bulk.results[slot.i] = { ok: true, value: undefined };
                else {
                  try { en0.bulk.results[slot.i] = { ok: true, value: this.#convert(slot.expect, frame) }; }
                  catch (e) { en0.bulk.results[slot.i] = { ok: false, error: e }; }
                }
                if (en0.bulk.next === en0.bulk.slots.length) {
                  this.#head++;
                  if (en0.timer) clearTimeout(en0.timer);
                  if (!en0.settled) { en0.settled = true; en0.resolve(en0.bulk.results); }
                }
              } else { this.#head++; this.#settle(en0, frame); }
              continue;
            }
          } else break;
        }
        const frame = decodeFrame(buf, off, this.hello?.maxFrameBody ?? MAX_FRAME);
        if (!frame) break;
        off += frame.consumed;
        if (frame.type === REPLY.PUSH) { this.#onPush(frame); continue; }
        let en = this.#pending[this.#head];
        if (this.#single && frame.type !== REPLY.PUSH) {
          const single = this.#single; this.#single = null;
          if (single.timer) clearTimeout(single.timer);
          this.lastMeta = frame.ext;
          if (frame.type === REPLY.ERROR)
            single.reject(parseErrorBody(frame.body, frame.ext));
          else {
            try { single.resolve(this.#convert(single.expect, frame)); }
            catch (e) { single.reject(e); this.#onDead(e); }
          }
          continue;
        }
        if (!en) throw protoErr("reply with no pending request");
        if (frame.id != null && en.id !== frame.id && !en.bulk && !en.batch) {
          // HAS_ID replies may arrive out of order (spec 9B): match by id.
          const idx = this.#pending.findIndex(
            (e, i) => i >= this.#head && e.id === frame.id);
          if (idx < 0) throw protoErr(`reply id ${frame.id} matches no pending request`);
          en = this.#pending.splice(idx, 1)[0];
          this.#settle(en, frame);
          continue;
        }
        if (en.bulk) {
          const slot = en.bulk.slots[en.bulk.next++];
          if (!slot) throw protoErr("more pipeline replies than requests");
          if (frame.type === REPLY.ERROR)
            en.bulk.results[slot.i] = { ok: false, error: parseErrorBody(frame.body, frame.ext) };
          else {
            try { en.bulk.results[slot.i] = { ok: true, value: this.#convert(slot.expect, frame) }; }
            catch (e) { en.bulk.results[slot.i] = { ok: false, error: e }; }
          }
          if (en.bulk.next === en.bulk.slots.length) {
            this.#head++;
            if (en.timer) clearTimeout(en.timer);
            if (!en.settled) { en.settled = true; en.resolve(en.bulk.results); }
          }
          continue;
        }
        if (frame.type === REPLY.BATCH_REPLY) {
          if (!en.batch) throw protoErr("BATCH_REPLY for non-batch request");
          this.#collectBatch(en, frame);
          if (!(frame.flags & FLAG.MORE)) { this.#head++; this.#settleBatch(en); }
          continue;
        }
        this.#head++;
        this.#settle(en, frame);
      }
    } catch (e) {
      this.#onDead(e instanceof BeatV2Error ? e : protoErr(e.message));
      return;
    }
    if (off < buf.length) this.#buf = Buffer.from(buf.subarray(off));
    if (this.#head > 1024 && this.#head * 2 >= this.#pending.length) {
      this.#pending = this.#pending.slice(this.#head); this.#head = 0;
    }
  }
  #settle(en, frame) {
    if (en.timer) clearTimeout(en.timer);
    if (en.settled) return; en.settled = true;
    this.lastMeta = frame.ext;
    if (frame.type === REPLY.ERROR) { en.reject(parseErrorBody(frame.body, frame.ext)); return; }
    try {
      const v = this.#convert(en.expect, frame);
      en.resolve(en.meta ? { value: v, ext: frame.ext, id: frame.id } : v);
    } catch (e) { en.reject(e); this.#onDead(e); }
  }
  #convert(expect, frame) {
    const { type, body } = frame, dec = this.#decode;
    switch (expect) {
      case "ok":
        if (type !== REPLY.OK) throw protoErr(`expected OK, got type ${type}`);
        return undefined;
      case "value":
        if (type === REPLY.NULL) return null;
        if (type !== REPLY.VALUE) throw protoErr(`expected VALUE/NULL, got type ${type}`);
        return dec ? body.toString() : Buffer.from(body);
      case "int":
        if (type !== REPLY.INT || body.length !== 8) throw protoErr(`expected INT(8), got type ${type} len ${body.length}`);
        return intValue(body);
      case "bool":
        if (type !== REPLY.BOOL || body.length !== 1 || body[0] > 1) throw protoErr("expected BOOL(1)");
        return body[0] === 1;
      case "array":
        if (type !== REPLY.ARRAY) throw protoErr(`expected ARRAY, got type ${type}`);
        return parseArrayBody(body, dec);
      case "map":
        if (type !== REPLY.MAP) throw protoErr(`expected MAP, got type ${type}`);
        return parseMapBody(body, dec);
      case "members": case "scan": {
        if (type !== REPLY.ARRAY || body.length < 8) throw protoErr("expected ARRAY with cursor prefix");
        const nextCursor = body.readBigUInt64LE(0);
        return { items: parseArrayBody(body, dec, 8), nextCursor };
      }
      default: // any (ping)
        if (type === REPLY.OK) return undefined;
        if (type === REPLY.VALUE) return dec ? body.toString() : Buffer.from(body);
        if (type === REPLY.NULL) return null;
        if (type === REPLY.INT) return intValue(body);
        if (type === REPLY.BOOL) return body[0] === 1;
        if (type === REPLY.ARRAY) return parseArrayBody(body, dec);
        if (type === REPLY.MAP) return parseMapBody(body, dec);
        throw protoErr(`unexpected reply type ${type}`);
    }
  }
  #collectBatch(en, frame) {
    let off = 0; const body = frame.body;
    while (off < body.length) {
      const sub = decodeFrame(body, off, this.hello?.maxFrameBody ?? MAX_FRAME);
      if (!sub || sub.consumed === 0) throw protoErr("BATCH_REPLY sub-frames do not tile body");
      if (sub.type === REPLY.BATCH_REPLY || sub.type === REPLY.PUSH)
        throw protoErr("nested BATCH_REPLY/PUSH inside batch");
      off += sub.consumed;
      const slot = en.batch.slots[en.batch.next++];
      if (!slot) throw protoErr("more batch reply slots than sub-ops");
      if (sub.type === REPLY.ERROR) slot.result = { ok: false, error: parseErrorBody(sub.body, sub.ext) };
      else {
        try { slot.result = { ok: true, value: this.#convert(slot.expect, sub) }; }
        catch (e) { slot.result = { ok: false, error: e }; }
      }
    }
    if (off !== body.length) throw protoErr("BATCH_REPLY body does not tile");
    en.batch.ext = frame.ext;
  }
  #settleBatch(en) {
    if (en.timer) clearTimeout(en.timer);
    if (en.settled) return; en.settled = true;
    this.lastMeta = en.batch.ext;
    if (en.batch.next !== en.batch.slots.length) {
      en.reject(protoErr(`batch reply slots ${en.batch.next} != sub-ops ${en.batch.slots.length}`));
      this.#onDead(protoErr("batch slot count mismatch")); return;
    }
    const results = en.batch.all.map((s) => s.quiet ? { ok: true, value: undefined, quiet: true } : s.result);
    en.resolve(en.meta ? { value: results, ext: en.batch.ext } : results);
  }
  #onPush(frame) {
    let msg;
    try { msg = parsePushBody(frame.body, this.#decode); }
    catch (e) { this.#onDead(e); return; }
    const seenKey = `${msg.epoch}:${msg.channel}`;
    const prev = this.#seqSeen.get(seenKey);
    msg.gap = prev !== undefined && msg.seq !== prev + 1n;
    this.#seqSeen.set(seenKey, msg.seq);
    if (msg.gap) this.#opts.onGap?.(msg);
    let delivered = false;
    for (const h of this.#subs.get(msg.channel) ?? []) { h(msg); delivered = true; }
    if (msg.pattern) for (const h of this.#subs.get("p:" + msg.pattern) ?? []) { h(msg); delivered = true; }
    if (!delivered) this.#opts.onPush?.(msg);
  }

  // -------------------------------------------------------------- public ops
  ping(payload, opts) { return this.#op({ name: "ping", payload, opts }); }
  get(key, opts) { return this.#op({ name: "get", key, opts }); }
  async getString(key, opts) { const v = await this.get(key, opts); return v == null ? null : v.toString(); }
  set(key, value, opts) { return this.#op({ name: "set", key, value, opts }); }
  del(key, opts) { return this.#op({ name: "del", key, opts }); }
  incr(key, opts) { return this.#op({ name: "incr", key, opts }); }
  incrBy(key, delta, opts) { return this.#op({ name: "incrby", key, delta, opts }); }
  decrBy(key, delta, opts) { return this.#op({ name: "decrby", key, delta, opts }); }
  setCtr(key, value, opts) { return this.#op({ name: "setctr", key, value, opts }); }
  addSet(key, member, opts) { return this.#op({ name: "addset", key, member, opts }); }
  delSet(key, member, opts) { return this.#op({ name: "delset", key, member, opts }); }
  hasSet(key, member, opts) { return this.#op({ name: "hasset", key, member, opts }); }
  card(key, opts) { return this.#op({ name: "card", key, opts }); }
  membersPage(key, cursor = 0n, count = 1000, opts) {
    return this.#op({ name: "members", key, cursor, count, opts });
  }
  async members(key, opts) {
    const out = []; let cursor = 0n;
    do { const page = await this.membersPage(key, cursor, 1000, opts);
      out.push(...page.items); cursor = page.nextCursor; } while (cursor !== 0n);
    return out;
  }
  expire(key, ttlMs, opts) { return this.#op({ name: "expire", key, ttlMs, opts }); }
  ttl(key, opts) { return this.#op({ name: "ttl", key, opts }); }
  setEx(key, ttlMs, value, opts) { return this.#op({ name: "setex", key, ttlMs, value, opts }); }
  addSetEx(key, ttlMs, member, opts) { return this.#op({ name: "addsetex", key, ttlMs, member, opts }); }
  publish(channel, message, opts) { return this.#op({ name: "publish", channel, message, opts }); }
  channels(pattern, opts) { return this.#op({ name: "channels", pattern, opts }); }
  stats(opts) { return this.#op({ name: "stats", opts }); }
  auth(token, opts) {
    if (!this.#opts.tls && !this.#opts.allowInsecureAuth)
      return Promise.reject(new BeatV2Error("forbidden",
        "beat v2: refusing AUTH over plaintext (spec 23)", { code: 9 }));
    return this.#op({ name: "auth", token, opts });
  }
  cancel(targetId, opts) { return this.#op({ name: "cancel", targetId, opts }); }
  hSet(key, field, value, opts) { return this.#op({ name: "hset", key, field, value, opts }); }
  hGet(key, field, opts) { return this.#op({ name: "hget", key, field, opts }); }
  hDel(key, field, opts) { return this.#op({ name: "hdel", key, field, opts }); }
  hGetAll(key, opts) { return this.#op({ name: "hgetall", key, opts }); }
  hLen(key, opts) { return this.#op({ name: "hlen", key, opts }); }
  hIncrBy(key, field, delta, opts) { return this.#op({ name: "hincrby", key, field, delta, opts }); }
  scanPage(prefix = "", cursor = 0n, count = 1000, opts) {
    return this.#op({ name: "scan", key: prefix, cursor, count, opts });
  }
  mGet(keys, opts) { return this.#op({ name: "mget", keys, opts }); }
  mSet(pairs, opts) { return this.#op({ name: "mset", pairs, opts }); }
  /** Fresh 128-bit idempotency key for safe mutation retry (spec 18). */
  static idempotencyKey() { return randomBytes(16); }
  nextCorrelationId() { this.#nextId = (this.#nextId + 1) >>> 0 || 1; return this.#nextId; }

  /** Pipeline: N frames, one write, per-op results. Nothing sent if any op invalid. */
  async pipeline(ops, opts) {
    const isBatch = ops instanceof BatchV2;
    const list = isBatch ? ops.ops : ops;
    if (this.#closed) await this.#ensure();
    let payload, slots, results;
    if (isBatch && ops._cache?.version === ops.version) {
      ({ payload, slots, results } = ops._cache);
      results = results.slice();
    } else {
      const frames = list.map((d) => { featureGate(d, this.hello.features); return encodeOp(d, this.#lim); });
      payload = frames.length === 1 ? frames[0] : Buffer.concat(frames);
      slots = []; results = new Array(list.length);
      list.forEach((d, i) => {
        if (d.opts?.quiet) results[i] = { ok: true, value: undefined, quiet: true };
        else slots.push({ i, expect: EXPECT[d.name] ?? "any" });
      });
      if (isBatch) ops._cache = { version: ops.version, payload, slots, results };
      results = results.slice();
    }
    if (!slots.length) { // all quiet: flush and resolve
      return new Promise((resolve, reject) => this.#pushOut({
        frame: payload, resolve: () => resolve(results), reject, quiet: true,
        mutation: true, expect: "ok", name: "pipeline", written: false,
        settled: false, timer: null, batch: null, bulk: null }));
    }
    return new Promise((resolve, reject) => {
      const en = { frame: payload, resolve, reject, quiet: false,
        mutation: list.some((d) => WRITE_OPS.has(d.name)), expect: "bulk",
        name: "pipeline", written: false, settled: false, timer: null,
        batch: null, meta: false, bulk: { slots, results, next: 0 } };
      const t = opts?.timeoutMs ?? this.#opts.timeoutMs;
      if (t) en.timer = setTimeout(() => {
        const e = new BeatV2Error("timeout", `beat v2: pipeline timed out after ${t}ms`);
        this.#failEntry(en, e); this.#onDead(e);
      }, t);
      this.#pushOut(en);
    });
  }

  /** BATCH envelope (spec 9A): one frame, one WAL barrier, NOT atomic. */
  async batch(ops, opts = {}) {
    const list = ops instanceof BatchV2 ? ops.ops : ops;
    await this.#ensure();
    if (!(this.hello.features & FEATURE.BATCH))
      throw new BeatV2Error("server", "beat v2: BATCH not negotiated", { code: 5 });
    if (list.length > (this.hello.maxBatchOps || 10000))
      throw localErr(`batch ${list.length} > max_batch_ops ${this.hello.maxBatchOps}`, 10);
    if (opts.idempotencyKey !== undefined)
      throw localErr("idempotencyKey on outer BATCH invalid (per-sub-op only, spec 14)");
    for (const d of list)
      if (["hello","quit","subscribe","psubscribe","unsubscribe","auth","batch"].includes(d.name))
        throw localErr(`${d.name} illegal inside BATCH (spec 9A)`);
    let frame, slots, all;
    const cacheable = ops instanceof BatchV2 && !opts.id && !opts.durability &&
      !opts.deadlineMs && !opts.idempotencyKey && !opts.traceId;
    if (cacheable && ops._batchCache?.version === ops.version) {
      ({ frame, slots, all } = ops._batchCache);
      all = all.map((x) => ({ ...x, result: null }));
      slots = all.filter((x) => !x.quiet);
    } else {
      const frames = list.map((d) => { featureGate(d, this.hello.features); return encodeOp(d, this.#lim); });
      const ext = buildExt(opts);
      frame = encodeFrame(OP.BATCH, null, Buffer.concat(frames),
        { id: opts.id ?? null, ext, batch: true });
      slots = []; all = list.map((d) => {
        const s = { expect: EXPECT[d.name] ?? "any", quiet: !!d.opts?.quiet, result: null };
        if (!s.quiet) slots.push(s);
        return s;
      });
      if (cacheable) ops._batchCache = { version: ops.version, frame, slots, all };
    }
    return new Promise((resolve, reject) => {
      const en = { frame, resolve, reject, quiet: false, mutation: list.some((d) => WRITE_OPS.has(d.name)),
        expect: "batch", name: "batch", written: false, settled: false, timer: null,
        meta: !!opts.meta, batch: { slots, all, next: 0, ext: null } };
      const t = opts.timeoutMs ?? this.#opts.timeoutMs;
      if (t) en.timer = setTimeout(() => {
        const e = new BeatV2Error("timeout", `beat v2: batch timed out after ${t}ms`);
        this.#failEntry(en, e); this.#onDead(e);
      }, t);
      this.#pushOut(en);
    });
  }

  /**
   * Subscribe on this connection (PUSH_SAME_CONN) or a dedicated one when
   * the server did not negotiate it. Handler gets {channel, pattern, seq,
   * epoch, message, gap}. Returns {close(), async iterator}.
   */
  async subscribe(channel, onMessage, { pattern = false } = {}) {
    await this.#ensure();
    if (!(this.hello.features & FEATURE.PUSH_SAME_CONN)) {
      const dedicated = await ClientV2.connect({ ...this.#opts, allowV1Fallback: false });
      const sub = await dedicated.subscribe(channel, onMessage, { pattern });
      const innerClose = sub.close.bind(sub);
      sub.close = async () => { await innerClose(); await dedicated.close(); };
      return sub;
    }
    const key = pattern ? "p:" + channel : channel;
    const queue = []; let waiter = null, done = false;
    const handler = (msg) => {
      onMessage?.(msg);
      if (waiter) { const w = waiter; waiter = null; w({ value: msg, done: false }); }
      else queue.push(msg);
    };
    if (!this.#subs.has(key)) this.#subs.set(key, new Set());
    this.#subs.get(key).add(handler);
    try {
      await this.#op(pattern ? { name: "psubscribe", pattern: channel } : { name: "subscribe", channel });
    } catch (e) { this.#subs.get(key)?.delete(handler); throw e; }
    const self = this;
    return {
      channel, pattern,
      async close() {
        done = true; waiter?.({ value: undefined, done: true }); waiter = null;
        self.#subs.get(key)?.delete(handler);
        if (self.#subs.get(key)?.size === 0) {
          self.#subs.delete(key);
          if (!self.closed) await self.#op({ name: "unsubscribe", channel: pattern ? undefined : channel }).catch(() => {});
        }
      },
      [Symbol.asyncIterator]() {
        return { next: () => queue.length
          ? Promise.resolve({ value: queue.shift(), done: false })
          : done ? Promise.resolve({ value: undefined, done: true })
          : new Promise((r) => { waiter = r; }) };
      },
    };
  }
  pSubscribe(pattern, onMessage) { return this.subscribe(pattern, onMessage, { pattern: true }); }
  async unsubscribe(channel) {
    if (channel) this.#subs.delete(channel); else this.#subs.clear();
    return this.#op({ name: "unsubscribe", channel });
  }
}

export class PoolV2 {
  #opts; #size; #clients = []; #waiters = []; #closed = false;
  constructor(opts = {}) {
    this.#opts = opts; this.#size = opts.size ?? 8;
  }
  static async create(opts = {}) {
    const p = new PoolV2(opts);
    if (opts.prewarm !== false)
      p.#clients = await Promise.all(Array.from({ length: p.#size }, () => ClientV2.connect(opts)));
    return p;
  }
  get size() { return this.#size; }
  get idle() { return this.#clients.filter((c) => !c.closed && c.pendingCount === 0).length; }
  async #least() {
    let best = null;
    for (const c of this.#clients) if (!c.closed && (!best || c.pendingCount < best.pendingCount)) best = c;
    if (!best || (best.pendingCount > 0 && this.#clients.length < this.#size)) {
      const c = await ClientV2.connect(this.#opts);
      this.#clients.push(c); return c;
    }
    return best;
  }
  /** Run fn with the least-loaded connection (concurrent-safe). */
  async do(fn) { const c = await this.#least(); return fn(c); }
  async acquire() { return this.#least(); }
  release() { /* connections are shared FIFO; release is a no-op */ }
  async close() {
    this.#closed = true;
    await Promise.all(this.#clients.map((c) => c.close().catch(() => {})));
    this.#clients = [];
  }
}
// Pool direct ops delegate to least-loaded connection.
for (const m of ["ping","get","getString","set","del","incr","incrBy","decrBy","setCtr",
  "addSet","delSet","hasSet","card","members","expire","ttl","setEx","addSetEx","publish",
  "channels","stats","hSet","hGet","hDel","hGetAll","hLen","hIncrBy","mGet","mSet",
  "pipeline","batch"]) {
  PoolV2.prototype[m] = function (...args) { return this.do((c) => c[m](...args)); };
}

export function connectV2(opts) { return ClientV2.connect(opts); }

/**
 * Try v2; on VERSION/HELLO-timeout/close-during-HELLO fall back to v1 only
 * if allowV1Fallback and no binary/auth requirement was declared.
 * Returns ClientV2 (protocolVersion 2) or v1 Client (protocolVersion 1).
 */
export async function connectAuto(opts = {}) {
  const o = normalizeOpts(opts);
  try { return await ClientV2.connect(opts); }
  catch (e) {
    const downgrade = e.code === 4 || e.kind === "version" ||
      (e.kind === "timeout" && /HELLO/.test(e.message));
    if (!downgrade || !o.allowV1Fallback) throw e;
    if (o.authToken) throw e; // never silent downgrade with auth (spec 6/23)
    const c = await ClientV1.connect({ host: o.host, port: o.port,
      timeoutMs: o.timeoutMs, tls: o.tls, localAddress: o.localAddress });
    c.protocolVersion = 1;
    return c;
  }
}
export default { ClientV2, PoolV2, BatchV2, connectV2, connectAuto, BeatV2Error, ServerErrorV2, OP, REPLY, FLAG, FEATURE, ERR };
