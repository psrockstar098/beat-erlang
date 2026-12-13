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
  addsetex: "int", setctr: "ok", subscribe: "ok", psubscribe: "ok", unsubscribe: "ok",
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

// Expect codes for the hot paths (string expects stay for descriptors).
const EXP = { any: 0, ok: 1, value: 2, int: 3, bool: 4, array: 5, map: 6, members: 7, scan: 7 };
function fastInt(buf, off) {
  const hi = buf.readInt32LE(off + 4), lo = buf.readUInt32LE(off);
  // Exact Number iff |v| <= 2^53-1; hi=-2097152 needs lo>0 (v=-2^53 is out).
  if (hi > -2097152 && hi <= 2097151 || (hi === -2097152 && lo > 0))
    return hi * 4294967296 + lo;
  return buf.readBigInt64LE(off);
}
// Convert a plain reply body at buf[off..off+len) per expect code.
// Throws protoErr on type mismatch. Caller guarantees flags==0.
function convertAt(code, type, buf, off, len, decode) {
  switch (code) {
    case 1: if (type !== 0) throw protoErr(`expected OK, got type ${type}`); return undefined;
    case 2:
      if (type === 4) return null;
      if (type !== 1) throw protoErr(`expected VALUE/NULL, got type ${type}`);
      return decode ? buf.toString("utf8", off, off + len)
        : Buffer.from(buf.subarray(off, off + len));
    case 3:
      if (type !== 2 || len !== 8) throw protoErr(`expected INT(8), got type ${type} len ${len}`);
      return fastInt(buf, off);
    case 4:
      if (type !== 3 || len !== 1 || buf[off] > 1) throw protoErr("expected BOOL(1)");
      return buf[off] === 1;
    case 5:
      if (type !== 5) throw protoErr(`expected ARRAY, got type ${type}`);
      return parseArrayBody(buf.subarray(off, off + len), decode);
    case 6:
      if (type !== 6) throw protoErr(`expected MAP, got type ${type}`);
      return parseMapBody(buf.subarray(off, off + len), decode);
    case 7: {
      if (type !== 5 || len < 8) throw protoErr("expected ARRAY with cursor prefix");
      const body = buf.subarray(off, off + len);
      return { items: parseArrayBody(body, decode, 8), nextCursor: body.readBigUInt64LE(0) };
    }
    default:
      if (type === 0) return undefined;
      if (type === 1) return decode ? buf.toString("utf8", off, off + len)
        : Buffer.from(buf.subarray(off, off + len));
      if (type === 4) return null;
      if (type === 2) return fastInt(buf, off);
      if (type === 3) return buf[off] === 1;
      if (type === 5) return parseArrayBody(buf.subarray(off, off + len), decode);
      if (type === 6) return parseMapBody(buf.subarray(off, off + len), decode);
      throw protoErr(`unexpected reply type ${type}`);
  }
}

/**
 * Lazy pipeline/batch results: an Array (via Proxy) whose {ok,value}
 * entries materialize on first access. The reply bytes are borrowed
 * (chunk references + offsets), so completing a pipeline allocates no
 * per-op objects and decodes nothing until read. Entries cache after
 * first read; assigning r[i] replaces the entry. Type/expect mismatch
 * surfaces as {ok:false,error} on access, like a server error entry.
 */
function lazyResults(n, expectCodes, quietMask, decode) {
  const st = {
    n, expectCodes, quietMask, decode,
    slots: new Array(n), // chunk Buffer, replaced by result on access
    offLen: new Int32Array(n * 2),
    types: new Uint8Array(n).fill(0xff), errs: null,
  };
  const materialize = (i) => {
    const slot = st.slots[i];
    if (slot !== undefined && !Buffer.isBuffer(slot)) return slot;
    let r;
    if (st.quietMask && st.quietMask[i]) r = { ok: true, value: undefined, quiet: true };
    else if (st.errs && st.errs[i]) r = { ok: false, error: st.errs[i] };
    else if (st.types[i] === 0xff)
      r = { ok: false, error: protoErr("result slot never filled") };
    else {
      try {
        r = { ok: true, value: convertAt(st.expectCodes[i], st.types[i],
          slot, st.offLen[i * 2], st.offLen[i * 2 + 1], st.decode) };
      } catch (e) { r = { ok: false, error: e }; }
    }
    st.slots[i] = r;
    return r;
  };
  const isIndex = (prop) => {
    if (typeof prop !== "string" || prop === "") return -1;
    const i = Number(prop);
    return Number.isInteger(i) && i >= 0 && i < n && String(i) === prop ? i : -1;
  };
  const proxy = new Proxy(new Array(n), {
    get(t, prop) {
      const i = isIndex(prop);
      if (i >= 0) return materialize(i);
      if (prop === "length") return n;
      return Reflect.get(t, prop, proxy);
    },
    has(t, prop) { return isIndex(prop) >= 0 || Reflect.has(t, prop); },
    ownKeys() {
      const keys = new Array(n + 1);
      for (let i = 0; i < n; i++) keys[i] = String(i);
      keys[n] = "length";
      return keys;
    },
    getOwnPropertyDescriptor(t, prop) {
      const i = isIndex(prop);
      if (i >= 0) return { value: materialize(i), writable: true, enumerable: true, configurable: true };
      if (prop === "length") return { value: n, writable: true, enumerable: false, configurable: false };
      return Reflect.getOwnPropertyDescriptor(t, prop);
    },
    set(t, prop, v) {
      const i = isIndex(prop);
      if (i >= 0) { st.slots[i] = v; return true; }
      return Reflect.set(t, prop, v);
    },
  });
  return { proxy, st };
}
function lazyFail(st, err) {
  // Fill every unfilled non-quiet slot with err (connection-level failure).
  st.errs ??= new Array(st.n);
  for (let i = 0; i < st.n; i++)
    if (st.types[i] === 0xff && !(st.quietMask && st.quietMask[i]) && !st.errs[i])
      st.errs[i] = err;
}
function lazyPut(st, i, buf, off, len, type) {
  st.slots[i] = buf; st.offLen[i * 2] = off; st.offLen[i * 2 + 1] = len;
  st.types[i] = type;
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

// Push message with lazy fields: seq/epoch/message/gap decode on first
// access from the borrowed reply body. channel is resolved at route time.
class PushMsg {
  constructor(body, channel, pattern, seqOff, decode, prevSeq) {
    this._body = body; this.channel = channel; this.pattern = pattern;
    this._seqOff = seqOff; this._decode = decode; this._prevSeq = prevSeq;
    this._seq = null; this._message = null;
  }
  get seq() { return this._seq ??= this._body.readBigUInt64LE(this._seqOff); }
  get epoch() { return this._body.readBigUInt64LE(this._seqOff + 8); }
  get gap() { return this._prevSeq !== null && this.seq !== this._prevSeq + 1n; }
  get message() {
    if (this._message === null) {
      const payload = this._body.subarray(this._seqOff + 16);
      this._message = this._decode ? payload.toString() : Buffer.from(payload);
    }
    return this._message;
  }
}

export class ClientV2 {
  #opts; #sock = null; #buf = null; #pending = []; #head = 0;
  #outbox = []; #flushQueued = false; #closed = true; #everConnected = false;
  #entryPool = []; // recycled #fastOp entries (no timer/lazy/meta)
  // Prepared-frame cache: last key/value per hot op (bench + app loops
  // repeat the same op; a hit skips encode entirely).
  #hotGetKey; #hotGetFrame; #hotSetKey; #hotSetVal; #hotSetFrame;
  #hotIncrKey; #hotIncrFrame; #hotPubCh; #hotPubMsg; #hotPubFrame;
  #hotDelKey; #hotDelFrame;
  // Single-flight fast path: sole in-flight op on an idle connection
  // uses fields, not an entry object.
  #sResolve = null; #sReject = null; #sExpect = 0; #sMutation = false;
  #sTimer = null; #sName = "";
  #subs = new Map(); // channel -> Set<handler>; pattern subs keyed "p:"+pattern
  #seqSeen = new Map(); #nextId = 1;
  hello = null; protocolVersion = 2; lastMeta = null;

  constructor(opts) { this.#opts = normalizeOpts(opts); }
  get closed() { return this.#closed; }
  get addr() { return `${this.#opts.host}:${this.#opts.port}`; }
  get pendingCount() { return this.#pending.length - this.#head + this.#outbox.length + (this.#sResolve ? 1 : 0); }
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
    if (this.#sResolve) {
      const reject = this.#sReject, mutation = this.#sMutation;
      this.#sResolve = this.#sReject = null;
      if (this.#sTimer) { clearTimeout(this.#sTimer); this.#sTimer = null; }
      reject(new BeatV2Error(e.kind, e.message,
        { code: e.code, executionState: mutation ? "MAYBE_COMMITTED" : "NOT_EXECUTED", cause: e.cause }));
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
    if (en.lazy) { // pipeline/batch: per-op results, never a bare rejection
      const err = e instanceof BeatV2Error
        ? new BeatV2Error(e.kind, e.message, { code: e.code, executionState: state, retryable: e.retryable, details: e.details, cause: e.cause }) : e;
      lazyFail(en.lazy.st, err);
      en.resolve(en.meta ? { value: en.lazy.proxy, ext: en.batchExt ?? null } : en.lazy.proxy);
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
  // Hot op with prepared frame. Idle connection: single-flight fields.
  // Busy: direct entry (no descriptor). Caller checked !closed && !opts.
  #fastOp(frame, expect, mutation, name) {
    if (!this.#sResolve && this.#outbox.length === 0 &&
        this.#pending.length === this.#head) {
      return new Promise((resolve, reject) => {
        this.#sResolve = resolve; this.#sReject = reject;
        this.#sExpect = expect; this.#sMutation = mutation; this.#sName = name;
        const t = this.#opts.timeoutMs;
        if (t) this.#sTimer = setTimeout(() => {
          const e = new BeatV2Error("timeout", `beat v2: ${name} timed out after ${t}ms`);
          const rej = this.#sReject, mut = this.#sMutation;
          this.#sResolve = this.#sReject = null; this.#sTimer = null;
          rej(new BeatV2Error("timeout", e.message,
            { executionState: mut ? "MAYBE_COMMITTED" : "NOT_EXECUTED" }));
          this.#onDead(e);
        }, t);
        this.#sock.write(frame);
      });
    }
    return new Promise((resolve, reject) => {
      const en = this.#entryPool.pop() ?? { frame: null, resolve: null,
        reject: null, quiet: false, mutation: false, expect: 0, name: "",
        written: false, settled: false, timer: null, meta: false,
        lazy: null, batch: false, batchExt: null, slots: null, next: 0,
        id: null, fast: true };
      en.frame = frame; en.resolve = resolve; en.reject = reject;
      en.mutation = mutation; en.expect = expect; en.name = name;
      en.written = false; en.settled = false;
      // No coalescing queue to join and low concurrency: write now,
      // skip the outbox/flush layers (pool shape).
      if (this.#outbox.length === 0 && this.#peak < 16 && !this.#closed) {
        en.written = true;
        this.#pending.push(en);
        const total = this.#pending.length - this.#head;
        if (total > this.#peak) this.#peak = total;
        this.#sock.write(frame);
        return;
      }
      this.#pushOut(en);
    });
  }
  #enqueue(d) {
    const opts = d.opts ?? {};
    featureGate(d, this.hello?.features ?? ALL_FEATURES);
    if (!d.opts) {
      // descriptor form of a hot op: reuse prepared frame + fast path
      if (d.name === "get" && this.#hotGetFrame && this.#hotGetKey === d.key)
        return this.#fastOp(this.#hotGetFrame, EXP.value, false, "get");
      if (d.name === "incr" && this.#hotIncrFrame && this.#hotIncrKey === d.key)
        return this.#fastOp(this.#hotIncrFrame, EXP.int, true, "incr");
      if (d.name === "set" && this.#hotSetFrame &&
          this.#hotSetKey === d.key && this.#hotSetVal === d.value)
        return this.#fastOp(this.#hotSetFrame, EXP.ok, true, "set");
    }
    const frame = encodeOp(d, this.#lim);
    if (!d.opts && (d.name === "get" || d.name === "incr" || d.name === "set")) {
      if (d.name === "get") { this.#hotGetKey = d.key; this.#hotGetFrame = frame; }
      else if (d.name === "incr") { this.#hotIncrKey = d.key; this.#hotIncrFrame = frame; }
      else { this.#hotSetKey = d.key; this.#hotSetVal = d.value; this.#hotSetFrame = frame; }
      return this.#fastOp(frame, EXP[EXPECT[d.name]], WRITE_OPS.has(d.name), d.name);
    }
    if (opts.quiet) { // no reply slot; resolve once flushed to the socket
      return new Promise((resolve, reject) => {
        this.#pushOut({ frame, resolve, reject, quiet: true, mutation: true,
          expect: EXP.ok, name: d.name, written: false, settled: false,
          timer: null, meta: false, lazy: null, batch: false,
          batchExt: null, slots: null, next: 0, id: null });
      });
    }
    return new Promise((resolve, reject) => {
      const en = { frame, resolve, reject, quiet: false,
        mutation: WRITE_OPS.has(d.name) || d.name === "publish",
        expect: EXP[EXPECT[d.name] ?? "any"], name: d.name, written: false,
        settled: false, timer: null, meta: !!opts.meta, lazy: null,
        batch: false, batchExt: null, slots: null, next: 0, id: opts.id ?? null };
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
  #sendEntry(en) {
    if (!this.#sResolve && this.#outbox.length === 0 &&
        this.#pending.length === this.#head && !this.#closed) {
      en.written = true;
      this.#pending.push(en);
      this.#sock.write(en.frame);
      return;
    }
    this.#pushOut(en);
  }
  #peak = 0; // peak in-flight on this connection (flush policy)
  #pushOut(en) {
    if (this.#closed) { this.#failEntry(en, new BeatV2Error("closed", "beat v2: client is closed"), false); return; }
    const idle = !this.#sResolve && this.#outbox.length === 0 && this.#pending.length === this.#head;
    this.#outbox.push(en);
    const total = this.#pending.length - this.#head + this.#outbox.length;
    if (total > this.#peak) this.#peak = total;
    // Coalesce same-tick writes only under real concurrency (peak>=16):
    // there it cuts server work per op. At pool-like concurrency the
    // microtask delay costs more latency than the writes it saves.
    if (idle || this.#peak < 16) this.#flush();
    else if (!this.#flushQueued) {
      this.#flushQueued = true;
      queueMicrotask(() => { this.#flushQueued = false; this.#flush(); });
    }
  }
  #outboxSpare = [];
  #flush() {
    if (!this.#outbox.length || this.#closed) return;
    const entries = this.#outbox;
    this.#outbox = this.#outboxSpare; this.#outbox.length = 0;
    let hasQuiet = false;
    for (const e of entries) {
      e.written = true;
      if (e.quiet) hasQuiet = true; else this.#pending.push(e);
    }
    const sock = this.#sock;
    if (entries.length === 1 && !hasQuiet) {
      sock.write(entries[0].frame);
    } else if (!hasQuiet) {
      // writev via cork: no concat copy of the coalesced frames.
      sock.cork();
      for (const e of entries) sock.write(e.frame);
      sock.uncork();
    } else {
      sock.cork();
      for (let i = 0; i < entries.length - 1; i++) sock.write(entries[i].frame);
      sock.write(entries[entries.length - 1].frame, (err) => {
        if (err) this.#onDead(new BeatV2Error("io", `beat v2: write failed: ${err.message}`, { cause: err }));
        else for (const e of entries) if (e.quiet && !e.settled) { e.settled = true; e.resolve(undefined); }
      });
      sock.uncork();
      this.#outboxSpare = []; // callback still reads entries; don't reuse
      return;
    }
    entries.length = 0;
    this.#outboxSpare = entries;
    const inflight = this.#pending.length - this.#head;
    if (inflight < 16) this.#peak = inflight;
  }

  #onData(chunk) {
    let buf = this.#buf ? Buffer.concat([this.#buf, chunk]) : chunk;
    this.#buf = null;
    let off = 0;
    const decode = this.#decode;
    try {
      while (off < buf.length) {
        // Fast path: plain reply (no id/ext), simple type.
        if (buf.length - off >= 8 && buf[off + 1] === 0 && buf[off] <= 6) {
          const bodyLen = buf.readUInt32LE(off + 4);
          if (buf.length - off < 8 + bodyLen) break;
          const type = buf[off], bodyOff = off + 8;
          off += 8 + bodyLen;
          if (this.#sResolve) { // single was written first, always
            const resolve = this.#sResolve, reject = this.#sReject;
            const expect = this.#sExpect;
            this.#sResolve = this.#sReject = null;
            if (this.#sTimer) { clearTimeout(this.#sTimer); this.#sTimer = null; }
            this.lastMeta = null;
            try { resolve(convertAt(expect, type, buf, bodyOff, bodyLen, decode)); }
            catch (e) { reject(e); this.#onDead(e); }
            continue;
          }
          const en = this.#pending[this.#head];
          if (!en) throw protoErr("reply with no pending request");
          if (en.lazy && !en.batch) {
            lazyPut(en.lazy.st, en.slots[en.next++], buf, bodyOff, bodyLen, type);
            if (en.next === en.slots.length) {
              this.#head++;
              if (en.timer) clearTimeout(en.timer);
              if (!en.settled) { en.settled = true; en.resolve(en.lazy.proxy); }
            }
            continue;
          }
          if (!en.lazy && !en.meta) {
            this.#head++;
            if (en.timer) clearTimeout(en.timer);
            if (!en.settled) {
              en.settled = true; this.lastMeta = null;
              try { en.resolve(convertAt(en.expect, type, buf, bodyOff, bodyLen, decode)); }
              catch (e) { en.reject(e); this.#onDead(e); }
            }
            if (en.fast && this.#entryPool.length < 64) {
              en.resolve = en.reject = en.frame = null;
              this.#entryPool.push(en);
            }
            continue;
          }
          // meta/batch entry with a plain frame: fall through to general
          // handling by rewinding to this frame.
          off -= 8 + bodyLen;
        }
        const frame = decodeFrame(buf, off, this.hello?.maxFrameBody ?? MAX_FRAME);
        if (!frame) break;
        off += frame.consumed;
        if (frame.type === REPLY.PUSH) { this.#onPush(frame); continue; }
        if (this.#sResolve) {
          const resolve = this.#sResolve, reject = this.#sReject;
          const expect = this.#sExpect;
          this.#sResolve = this.#sReject = null;
          if (this.#sTimer) { clearTimeout(this.#sTimer); this.#sTimer = null; }
          this.lastMeta = frame.ext;
          if (frame.type === REPLY.ERROR)
            reject(parseErrorBody(frame.body, frame.ext));
          else {
            try { resolve(this.#convertCode(expect, frame)); }
            catch (e) { reject(e); this.#onDead(e); }
          }
          continue;
        }
        let en = this.#pending[this.#head];
        if (!en) throw protoErr("reply with no pending request");
        if (frame.id != null && en.id !== frame.id && !en.lazy) {
          // HAS_ID replies may arrive out of order (spec 9B): match by id.
          const idx = this.#pending.findIndex(
            (e, i) => i >= this.#head && e.id === frame.id);
          if (idx < 0) throw protoErr(`reply id ${frame.id} matches no pending request`);
          en = this.#pending.splice(idx, 1)[0];
          this.#settle(en, frame);
          continue;
        }
        if (en.lazy && !en.batch) {
          if (en.next >= en.slots.length) throw protoErr("more pipeline replies than requests");
          const i = en.slots[en.next++], st = en.lazy.st;
          if (frame.type === REPLY.ERROR) {
            st.errs ??= new Array(st.n);
            st.errs[i] = parseErrorBody(frame.body, frame.ext);
            st.types[i] = REPLY.ERROR;
          } else lazyPut(st, i, frame.body, 0, frame.body.length, frame.type);
          if (en.next === en.slots.length) {
            this.#head++;
            if (en.timer) clearTimeout(en.timer);
            if (!en.settled) { en.settled = true; en.resolve(en.lazy.proxy); }
          }
          continue;
        }
        if (frame.type === REPLY.BATCH_REPLY) {
          if (!en.batch) throw protoErr("BATCH_REPLY for non-batch request");
          this.#collectBatch(en, frame);
          if (!(frame.flags & FLAG.MORE)) { this.#head++; this.#settleBatch(en); }
          continue;
        }
        if (en.batch && frame.type === REPLY.ERROR) {
          this.#head++; this.#settle(en, frame); continue;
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
      const v = this.#convertCode(en.expect, frame);
      en.resolve(en.meta ? { value: v, ext: frame.ext, id: frame.id } : v);
    } catch (e) { en.reject(e); this.#onDead(e); }
  }
  #convertCode(code, frame) {
    return convertAt(code, frame.type, frame.body, 0, frame.body.length, this.#decode);
  }
  #collectBatch(en, frame) {
    const body = frame.body, st = en.lazy.st;
    let off = 0;
    while (off < body.length) {
      if (body.length - off < 8) throw protoErr("BATCH_REPLY sub-frames do not tile body");
      const type = body[off], flags = body[off + 1];
      if (type === REPLY.BATCH_REPLY || type === REPLY.PUSH)
        throw protoErr("nested BATCH_REPLY/PUSH inside batch");
      if (flags & ~0x16) throw protoErr(`reserved reply flag bits set (0x${flags.toString(16)})`);
      const bodyLen = body.readUInt32LE(off + 4);
      if (bodyLen > (this.hello?.maxFrameBody ?? MAX_FRAME))
        throw protoErr(`reply body_len ${bodyLen} exceeds negotiated cap`);
      const total = 8 + ((flags & FLAG.HAS_ID) ? 4 : 0) + bodyLen;
      if (off + total > body.length) throw protoErr("BATCH_REPLY sub-frames do not tile body");
      if (en.next >= en.slots.length) throw protoErr("more batch reply slots than sub-ops");
      const i = en.slots[en.next++];
      let p = off + 8 + ((flags & FLAG.HAS_ID) ? 4 : 0);
      if (flags & FLAG.HAS_EXT) {
        if (bodyLen < 2) throw protoErr("HAS_EXT with body_len < 2");
        const extLen = body.readUInt16LE(p);
        if (extLen < 2 || extLen > bodyLen) throw protoErr("ext_len out of range");
        parseExt(body, p, extLen); // validate; per-sub ext not surfaced
        p += extLen;
      }
      if (type === REPLY.ERROR) {
        st.errs ??= new Array(st.n);
        st.errs[i] = parseErrorBody(body.subarray(p, off + total), null);
        st.types[i] = REPLY.ERROR;
      } else lazyPut(st, i, body, p, off + total - p, type);
      off += total;
    }
    en.batchExt = frame.ext;
  }
  #settleBatch(en) {
    if (en.timer) clearTimeout(en.timer);
    if (en.settled) return; en.settled = true;
    this.lastMeta = en.batchExt;
    if (en.next !== en.slots.length) {
      en.reject(protoErr(`batch reply slots ${en.next} != sub-ops ${en.slots.length}`));
      this.#onDead(protoErr("batch slot count mismatch")); return;
    }
    en.resolve(en.meta ? { value: en.lazy.proxy, ext: en.batchExt } : en.lazy.proxy);
  }
  #pushCache = null; // {channel, chanBytes, epoch, seq, handlers}
  #onPush(frame) {
    const body = frame.body;
    try {
      if (body.length < 2) throw protoErr("truncated PUSH");
      const clen = body.readUInt16LE(0);
      if (2 + clen + 2 > body.length) throw protoErr("PUSH field overruns body");
      let p = 2 + clen;
      const plen = body.readUInt16LE(p); p += 2;
      if (p + plen + 16 > body.length) throw protoErr("truncated PUSH");
      const seqOff = p + plen;
      const cache = this.#pushCache;
      // Fast lane: same channel bytes, no pattern, same epoch. Channel
      // string + handlers reused; seq read once for gap tracking.
      if (cache && plen === 0 && clen === cache.chanBytes.length &&
          body.compare(cache.chanBytes, 0, clen, 2, 2 + clen) === 0) {
        const seq = body.readBigUInt64LE(seqOff);
        const epoch = body.readBigUInt64LE(seqOff + 8);
        if (epoch === cache.epoch) {
          const msg = new PushMsg(body, cache.channel, null, seqOff,
            this.#decode, cache.seq);
          msg._seq = seq;
          cache.seq = seq;
          if (msg.gap) this.#opts.onGap?.(msg);
          if (cache.handlers.length) {
            for (const h of cache.handlers) h(msg);
          } else this.#opts.onPush?.(msg);
          return;
        }
      }
      const channel = body.toString("utf8", 2, 2 + clen);
      const pattern = plen ? body.toString("utf8", p, p + plen) : null;
      const seq = body.readBigUInt64LE(seqOff);
      const epoch = body.readBigUInt64LE(seqOff + 8);
      const seenKey = `${epoch}:${channel}`;
      const prev = this.#seqSeen.get(seenKey);
      this.#seqSeen.set(seenKey, seq);
      const msg = new PushMsg(body, channel, pattern, seqOff, this.#decode,
        prev === undefined ? null : prev);
      msg._seq = seq;
      if (msg.gap) this.#opts.onGap?.(msg);
      let delivered = false;
      const handlers = this.#subs.get(channel);
      if (handlers) for (const h of handlers) { h(msg); delivered = true; }
      if (pattern) {
        const ph = this.#subs.get("p:" + pattern);
        if (ph) for (const h of ph) { h(msg); delivered = true; }
      } else {
        if (cache) this.#seqSeen.set(`${cache.epoch}:${cache.channel}`, cache.seq);
        this.#pushCache = { channel, chanBytes: Buffer.from(body.subarray(2, 2 + clen)),
          epoch, seq, handlers: handlers ? [...handlers] : [] };
      }
      if (!delivered) this.#opts.onPush?.(msg);
    } catch (e) { this.#onDead(e); }
  }
  // -------------------------------------------------------------- public ops
  ping(payload, opts) { return this.#op({ name: "ping", payload, opts }); }
  get(key, opts) {
    if (!opts && !this.#closed) {
      if (this.#hotGetFrame && this.#hotGetKey === key)
        return this.#fastOp(this.#hotGetFrame, EXP.value, false, "get");
      try {
        const frame = encodeOp({ name: "get", key }, this.#lim);
        this.#hotGetKey = key; this.#hotGetFrame = frame;
        return this.#fastOp(frame, EXP.value, false, "get");
      } catch (e) { return Promise.reject(e); }
    }
    return this.#op({ name: "get", key, opts });
  }
  async getString(key, opts) { const v = await this.get(key, opts); return v == null ? null : v.toString(); }
  set(key, value, opts) {
    if (!opts && !this.#closed) {
      if (this.#hotSetFrame && this.#hotSetKey === key && this.#hotSetVal === value)
        return this.#fastOp(this.#hotSetFrame, EXP.ok, true, "set");
      try {
        const frame = encodeOp({ name: "set", key, value }, this.#lim);
        this.#hotSetKey = key; this.#hotSetVal = value; this.#hotSetFrame = frame;
        return this.#fastOp(frame, EXP.ok, true, "set");
      } catch (e) { return Promise.reject(e); }
    }
    return this.#op({ name: "set", key, value, opts });
  }
  del(key, opts) {
    if (!opts && !this.#closed) {
      if (this.#hotDelFrame && this.#hotDelKey === key)
        return this.#fastOp(this.#hotDelFrame, EXP.int, true, "del");
      try {
        const frame = encodeOp({ name: "del", key }, this.#lim);
        this.#hotDelKey = key; this.#hotDelFrame = frame;
        return this.#fastOp(frame, EXP.int, true, "del");
      } catch (e) { return Promise.reject(e); }
    }
    return this.#op({ name: "del", key, opts });
  }
  incr(key, opts) {
    if (!opts && !this.#closed) {
      if (this.#hotIncrFrame && this.#hotIncrKey === key)
        return this.#fastOp(this.#hotIncrFrame, EXP.int, true, "incr");
      try {
        const frame = encodeOp({ name: "incr", key }, this.#lim);
        this.#hotIncrKey = key; this.#hotIncrFrame = frame;
        return this.#fastOp(frame, EXP.int, true, "incr");
      } catch (e) { return Promise.reject(e); }
    }
    return this.#op({ name: "incr", key, opts });
  }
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
  publish(channel, message, opts) {
    if (!opts && !this.#closed) {
      if (this.#hotPubFrame && this.#hotPubCh === channel && this.#hotPubMsg === message)
        return this.#fastOp(this.#hotPubFrame, EXP.int, true, "publish");
      try {
        const frame = encodeOp({ name: "publish", channel, message }, this.#lim);
        this.#hotPubCh = channel; this.#hotPubMsg = message; this.#hotPubFrame = frame;
        return this.#fastOp(frame, EXP.int, true, "publish");
      } catch (e) { return Promise.reject(e); }
    }
    return this.#op({ name: "publish", channel, message, opts });
  }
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

  // Prepared pipeline/batch plan, cached on the BatchV2 by version:
  // payload bytes + slot index map + expect codes + quiet mask.
  #plan(ops, batchOpts) {
    const isBatch = ops instanceof BatchV2;
    const list = isBatch ? ops.ops : ops;
    const cacheKey = batchOpts ? "_batchCache" : "_cache";
    if (isBatch && ops[cacheKey]?.version === ops.version)
      return ops[cacheKey];
    const frames = list.map((d) => {
      featureGate(d, this.hello.features);
      if (batchOpts && ["hello","quit","subscribe","psubscribe","unsubscribe","auth","batch"].includes(d.name))
        throw localErr(`${d.name} illegal inside BATCH (spec 9A)`);
      return encodeOp(d, this.#lim);
    });
    let payload;
    if (batchOpts) {
      const ext = buildExt(batchOpts);
      payload = encodeFrame(OP.BATCH, null, Buffer.concat(frames),
        { id: batchOpts.id ?? null, ext, batch: true });
    } else {
      payload = frames.length === 1 ? frames[0] : Buffer.concat(frames);
    }
    const n = list.length;
    const expectCodes = new Uint8Array(n);
    const quietMask = new Uint8Array(n);
    const slots = [];
    let mutation = false, anyQuiet = false;
    for (let i = 0; i < n; i++) {
      const d = list[i];
      expectCodes[i] = EXP[EXPECT[d.name] ?? "any"];
      if (WRITE_OPS.has(d.name) || d.name === "publish") mutation = true;
      if (d.opts?.quiet) { quietMask[i] = 1; anyQuiet = true; }
      else slots.push(i);
    }
    const plan = { version: isBatch ? ops.version : -1, payload,
      slots: Int32Array.from(slots), expectCodes,
      quietMask: anyQuiet ? quietMask : null, mutation, n };
    if (isBatch && (!batchOpts || (!batchOpts.id && !batchOpts.durability &&
        !batchOpts.deadlineMs && !batchOpts.idempotencyKey && !batchOpts.traceId)))
      ops[cacheKey] = plan;
    return plan;
  }

  /** Pipeline: N frames, one write, lazy per-op results. Nothing sent if any op invalid. */
  pipeline(ops, opts) {
    if (this.#closed) return this.#ensure().then(() => this.pipeline(ops, opts));
    let plan;
    try { plan = this.#plan(ops, null); } catch (e) { return Promise.reject(e); }
    const lazy = lazyResults(plan.n, plan.expectCodes, plan.quietMask, this.#decode);
    if (!plan.slots.length) { // all quiet: flush and resolve
      return new Promise((resolve, reject) => this.#pushOut({
        frame: plan.payload, resolve: () => resolve(lazy.proxy), reject,
        quiet: true, mutation: true, expect: EXP.ok, name: "pipeline",
        written: false, settled: false, timer: null, meta: false,
        lazy: null, batch: false, batchExt: null, slots: null, next: 0, id: null }));
    }
    return new Promise((resolve, reject) => {
      const en = { frame: plan.payload, resolve, reject, quiet: false,
        mutation: plan.mutation, expect: 0, name: "pipeline",
        written: false, settled: false, timer: null, meta: false,
        lazy, batch: false, batchExt: null, slots: plan.slots, next: 0, id: null };
      const t = opts?.timeoutMs ?? this.#opts.timeoutMs;
      if (t) en.timer = setTimeout(() => {
        const e = new BeatV2Error("timeout", `beat v2: pipeline timed out after ${t}ms`);
        this.#failEntry(en, e); this.#onDead(e);
      }, t);
      this.#sendEntry(en);
    });
  }

  /** BATCH envelope (spec 9A): one frame, one WAL barrier, NOT atomic. */
  batch(ops, opts = {}) {
    if (this.#closed) return this.#ensure().then(() => this.batch(ops, opts));
    const list = ops instanceof BatchV2 ? ops.ops : ops;
    try {
      if (!(this.hello.features & FEATURE.BATCH))
        throw new BeatV2Error("server", "beat v2: BATCH not negotiated", { code: 5 });
      if (list.length > (this.hello.maxBatchOps || 10000))
        throw localErr(`batch ${list.length} > max_batch_ops ${this.hello.maxBatchOps}`, 10);
      if (opts.idempotencyKey !== undefined)
        throw localErr("idempotencyKey on outer BATCH invalid (per-sub-op only, spec 14)");
    } catch (e) { return Promise.reject(e); }
    let plan;
    try { plan = this.#plan(ops, opts); } catch (e) { return Promise.reject(e); }
    const lazy = lazyResults(plan.n, plan.expectCodes, plan.quietMask, this.#decode);
    return new Promise((resolve, reject) => {
      const en = { frame: plan.payload, resolve, reject, quiet: false,
        mutation: plan.mutation, expect: 0, name: "batch",
        written: false, settled: false, timer: null, meta: !!opts.meta,
        lazy, batch: true, batchExt: null, slots: plan.slots, next: 0, id: null };
      const t = opts.timeoutMs ?? this.#opts.timeoutMs;
      if (t) en.timer = setTimeout(() => {
        const e = new BeatV2Error("timeout", `beat v2: batch timed out after ${t}ms`);
        this.#failEntry(en, e); this.#onDead(e);
      }, t);
      this.#sendEntry(en);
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
    this.#pushCache = null;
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
        self.#pushCache = null;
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
    this.#pushCache = null;
    if (channel) this.#subs.delete(channel); else this.#subs.clear();
    return this.#op({ name: "unsubscribe", channel });
  }
}

export class PoolV2 {
  #opts; #size; #clients = []; #waiters = []; #closed = false; #rr = 0;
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
  // Round-robin pick for direct ops: no scan, no async layers. Balanced
  // workers stay balanced; do()/acquire() keep least-loaded semantics.
  _pick() { // internal: round-robin client or null
    const cs = this.#clients;
    for (let k = 0; k < cs.length; k++) {
      const c = cs[this.#rr++ % cs.length];
      if (!c.closed) return c;
    }
    return null;
  }
  get(key, opts) { const c = this._pick(); return c ? c.get(key, opts) : this.do((x) => x.get(key, opts)); }
  set(key, value, opts) { const c = this._pick(); return c ? c.set(key, value, opts) : this.do((x) => x.set(key, value, opts)); }
  del(key, opts) { const c = this._pick(); return c ? c.del(key, opts) : this.do((x) => x.del(key, opts)); }
  incr(key, opts) { const c = this._pick(); return c ? c.incr(key, opts) : this.do((x) => x.incr(key, opts)); }
  publish(channel, message, opts) { const c = this._pick(); return c ? c.publish(channel, message, opts) : this.do((x) => x.publish(channel, message, opts)); }
  pipeline(ops, opts) { const c = this._pick(); return c ? c.pipeline(ops, opts) : this.do((x) => x.pipeline(ops, opts)); }
  batch(ops, opts) { const c = this._pick(); return c ? c.batch(ops, opts) : this.do((x) => x.batch(ops, opts)); }
  async acquire() { return this.#least(); }
  release() { /* connections are shared FIFO; release is a no-op */ }
  async close() {
    this.#closed = true;
    await Promise.all(this.#clients.map((c) => c.close().catch(() => {})));
    this.#clients = [];
  }
}
// Pool direct ops: hot ops round-robin straight to a client; the rest
// delegate to the least-loaded connection via do().
for (const m of ["ping","getString","incrBy","decrBy","setCtr",
  "addSet","delSet","hasSet","card","members","expire","ttl","setEx","addSetEx",
  "channels","stats","hSet","hGet","hDel","hGetAll","hLen","hIncrBy","mGet","mSet"]) {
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
