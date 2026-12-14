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

// Runtime-adaptive word reads/writes (measured): Node's Buffer
// readUInt32LE/writeUInt32LE are JS with bounds checks — manual
// bytes are faster there; Bun's are native — manual bytes lose.
// DataView was slower than both on both runtimes; not used. The
// >>> 0 keeps u32 results unsigned (JS bitwise is signed 32-bit).
const IS_BUN = !!process.versions?.bun;
const readU32 = IS_BUN
  ? (buf, off) => buf.readUInt32LE(off)
  : (buf, off) => (buf[off] | buf[off + 1] << 8 | buf[off + 2] << 16 | buf[off + 3] << 24) >>> 0;
const readI32 = IS_BUN
  ? (buf, off) => buf.readInt32LE(off)
  : (buf, off) => buf[off] | buf[off + 1] << 8 | buf[off + 2] << 16 | buf[off + 3] << 24;
const readU16 = IS_BUN
  ? (buf, off) => buf.readUInt16LE(off)
  : (buf, off) => buf[off] | buf[off + 1] << 8;
const writeU32 = IS_BUN
  ? (buf, off, v) => buf.writeUInt32LE(v >>> 0, off)
  : (buf, off, v) => { buf[off] = v; buf[off + 1] = v >> 8; buf[off + 2] = v >> 16; buf[off + 3] = v >> 24; };
const writeU16 = IS_BUN
  ? (buf, off, v) => buf.writeUInt16LE(v, off)
  : (buf, off, v) => { buf[off] = v; buf[off + 1] = v >> 8; };
function fastInt(buf, off) {
  const hi = readI32(buf, off + 4), lo = readU32(buf, off);
  // Exact Number iff |v| <= 2^53-1; hi=-2097152 needs lo>0 (v=-2^53 is out).
  if (hi > -2097152 && hi <= 2097151 || (hi === -2097152 && lo > 0))
    return hi * 4294967296 + lo;
  return buf.readBigInt64LE(off);
}
// Exact-size copy of buf[off..off+len): the result never retains
// the (possibly 64KB+) receive chunk it was carved from, unlike a
// subarray view. allocUnsafe+copy measured faster than
// Buffer.from(subarray) on Node and Bun.
function copyRange(buf, off, len) {
  const out = Buffer.allocUnsafe(len);
  if (len) buf.copy(out, 0, off, off + len);
  return out;
}
// Join two buffers in one allocation. Buffer.concat's array walk
// measured ~3x this on Node for many-part joins; Bun's concat is
// native and wins there, so part joins stay adaptive (joinParts).
function join2(a, b) {
  const out = Buffer.allocUnsafe(a.length + b.length);
  a.copy(out, 0); b.copy(out, a.length);
  return out;
}
function joinParts(parts, total) {
  if (IS_BUN) return Buffer.concat(parts, total);
  const out = Buffer.allocUnsafe(total);
  let o = 0;
  for (const part of parts) { part.copy(out, o); o += part.length; }
  return out;
}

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
  const out = Buffer.allocUnsafe(2 + b.length);
  writeU16(out, 0, b.length); b.copy(out, 2);
  return out;
};
// Write a u16-length-prefixed field at buf[off..]; returns next offset.
const putU16Len = (buf, off, b, what) => {
  if (b.length > 0xffff) throw localErr(`${what} too long (${b.length} > 65535)`, 10);
  writeU16(buf, off, b.length); b.copy(buf, off + 2);
  return off + 2 + b.length;
};

/** Extension TLV block (spec 14). Returns null when empty. */
export function buildExt({ durability, deadlineMs, idempotencyKey, traceId } = {}) {
  // Validate and size first, then write TLVs into one allocation:
  // no parts array, no concat copy on the per-op ext path.
  let len = 2;
  if (durability !== undefined) {
    if (!Number.isInteger(durability) || durability < 0 || durability > 3)
      throw localErr("durability must be 0..3 (L0..L3)");
    len += 4;
  }
  if (deadlineMs !== undefined) {
    if (!Number.isInteger(deadlineMs) || deadlineMs < 0 || deadlineMs > 600000)
      throw localErr("deadlineMs must be 0..600000");
    len += 7;
  }
  const idem = idempotencyKey !== undefined ? toBytes(idempotencyKey, "idempotencyKey") : null;
  const trace = traceId !== undefined ? toBytes(traceId, "traceId") : null;
  if (idem && idem.length !== 16) throw localErr("idempotencyKey must be exactly 16 bytes");
  if (trace && trace.length !== 16) throw localErr("traceId must be exactly 16 bytes");
  if (idem) len += 19;
  if (trace) len += 19;
  if (len === 2) return null;
  const buf = Buffer.allocUnsafe(len);
  writeU16(buf, 0, len);
  let p = 2;
  if (durability !== undefined) { buf[p] = 0x01; writeU16(buf, p + 1, 1); buf[p + 3] = durability; p += 4; }
  if (deadlineMs !== undefined) {
    buf[p] = 0x02; writeU16(buf, p + 1, 4); writeU32(buf, p + 3, deadlineMs); p += 7;
  }
  if (idem) { buf[p] = 0x03; writeU16(buf, p + 1, 16); idem.copy(buf, p + 3); p += 19; }
  if (trace) { buf[p] = 0x04; writeU16(buf, p + 1, 16); trace.copy(buf, p + 3); }
  return buf;
}
export function parseExt(buf, off, extLen) {
  const ext = {}; let p = off + 2; const end = off + extLen;
  while (p < end) {
    if (p + 3 > end) throw protoErr("truncated extension TLV");
    const type = buf[p], len = readU16(buf, p + 1); p += 3;
    if (p + len > end) throw protoErr("extension TLV overruns block");
    const v = buf.subarray(p, p + len); p += len;
    if (type === 0x41 && len === 1) ext.durabilityAchieved = v[0];
    else if (type === 0x42 && len === 4) ext.appliedCount = readU32(buf, p - len);
    else if (type === 0x43 && len === 1) ext.deduped = v[0] === 1;
    else if (type === 0x44 && len === 8) ext.serverEpoch = v.readBigUInt64LE(0);
    else if (type === 0x45) ext.outcomeBitmap = copyRange(buf, p - len, len);
    else if (type < 0x80) (ext.unknown ??= []).push({ type, value: copyRange(buf, p - len, len) });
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
  writeU16(buf, 2, keyLen); writeU32(buf, 4, bodyLen);
  let p = 8;
  if (id != null) { writeU32(buf, p, id); p += 4; }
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
  const bodyLen = readU32(buf, off + 4);
  if (bodyLen > maxBody) throw protoErr(`reply body_len ${bodyLen} exceeds negotiated cap ${maxBody}`);
  const hasId = !!(flags & FLAG.HAS_ID);
  const total = 8 + (hasId ? 4 : 0) + bodyLen;
  if (buf.length - off < total) return null;
  let p = off + 8;
  const id = hasId ? readU32(buf, p) : null; if (hasId) p += 4;
  let ext = null, extLen = 0;
  if (flags & FLAG.HAS_EXT) {
    if (bodyLen < 2) throw protoErr("HAS_EXT with body_len < 2");
    extLen = readU16(buf, p);
    if (extLen < 2 || extLen > bodyLen) throw protoErr("ext_len out of range");
    ext = parseExt(buf, p, extLen);
  }
  return { type, flags, id, ext, body: buf.subarray(p + extLen, off + total), consumed: total };
}

function parseElement(buf, p, end, decode) {
  if (p + 5 > end) throw protoErr("truncated collection element");
  const tag = buf[p], len = readU32(buf, p + 1); p += 5;
  if (p + len > end) throw protoErr("collection element overruns body");
  let value;
  if (tag === 0) { if (len !== 0) throw protoErr("NULL element with len != 0"); value = null; }
  else if (tag === 1) value = decode ? buf.toString("utf8", p, p + len) : copyRange(buf, p, len);
  else if (tag === 2) { if (len !== 8) throw protoErr("INT element len != 8"); value = fastInt(buf, p); }
  else if (tag === 3) { if (len !== 1 || buf[p] > 1) throw protoErr("bad BOOL element"); value = buf[p] === 1; }
  else throw protoErr(`unknown element tag ${tag}`);
  return [value, p + len];
}
export function parseArrayBody(body, decode = false, prefix = 0) {
  if (body.length < prefix + 4) throw protoErr("truncated ARRAY");
  const count = readU32(body, prefix);
  if (count > 40000) throw protoErr(`ARRAY count ${count} over cap`);
  const out = new Array(count); let p = prefix + 4;
  for (let i = 0; i < count; i++) { const [v, np] = parseElement(body, p, body.length, decode); out[i] = v; p = np; }
  if (p !== body.length) throw protoErr("ARRAY body does not tile");
  return out;
}
export function parseMapBody(body, decode = false) {
  if (body.length < 4) throw protoErr("truncated MAP");
  const count = readU32(body, 0);
  if (count > 40000) throw protoErr(`MAP count ${count} over cap`);
  const out = new Map(); let p = 4;
  for (let i = 0; i < count; i++) {
    if (p + 2 > body.length) throw protoErr("truncated MAP key");
    const klen = readU16(body, p); p += 2;
    if (p + klen > body.length) throw protoErr("MAP key overruns body");
    const k = body.toString("utf8", p, p + klen); p += klen;
    if (out.has(k)) throw protoErr("duplicate MAP key");
    const [v, np] = parseElement(body, p, body.length, decode); out.set(k, v); p = np;
  }
  if (p !== body.length) throw protoErr("MAP body does not tile");
  return out;
}
export function parseErrorBody(body, ext = null) {
  if (body.length < 6) throw protoErr("truncated ERROR body");
  const code = readU16(body, 0);
  const state = EXEC_STATE[body[2]] ?? "MAYBE_COMMITTED";
  const retryable = body[3] === 1;
  const detailLen = readU16(body, 4);
  if (6 + detailLen > body.length) throw protoErr("ERROR detail overruns body");
  const details = {};
  let p = 6; const end = 6 + detailLen;
  while (p < end) {
    if (p + 3 > end) throw protoErr("truncated ERROR detail TLV");
    const type = body[p], len = readU16(body, p + 1); p += 3;
    if (p + len > end) throw protoErr("ERROR detail TLV overruns");
    const v = body.subarray(p, p + len); p += len;
    if (type === 0x01 && len === 4) details.appliedCount = readU32(body, p - len);
    else if (type === 0x02 && len === 4) details.missingFeatures = readU32(body, p - len);
    else if (type === 0x03) details.limitName = body.toString("utf8", p - len, p);
    else if (type === 0x04 && len === 8) details.limitValue = v.readBigUInt64LE(0);
    else if (type === 0x05 && len === 4) details.targetId = readU32(body, p - len);
    else if (type === 0x06) details.outcomeBitmap = copyRange(body, p - len, len);
    else if (type === 0x07 && len === 16) details.traceId = copyRange(body, p - len, len);
    // unknown detail types skipped (spec 22)
  }
  if (ext?.appliedCount !== undefined && details.appliedCount === undefined)
    details.appliedCount = ext.appliedCount;
  if (ext?.outcomeBitmap && !details.outcomeBitmap) details.outcomeBitmap = ext.outcomeBitmap;
  const msg = body.toString("utf8", end);
  return new ServerErrorV2(code, state, retryable, details, msg);
}
export function parsePushBody(body, decode = false) {
  let p = 0;
  const readStr = () => {
    if (p + 2 > body.length) throw protoErr("truncated PUSH");
    const n = readU16(body, p); p += 2;
    if (p + n > body.length) throw protoErr("PUSH field overruns body");
    const s = body.toString("utf8", p, p + n); p += n; return s;
  };
  const channel = readStr(); const pattern = readStr();
  if (p + 16 > body.length) throw protoErr("truncated PUSH seq/epoch");
  const seq = body.readBigUInt64LE(p); const epoch = body.readBigUInt64LE(p + 8); p += 16;
  return { channel, pattern: pattern || null, seq, epoch,
           message: decode ? body.toString("utf8", p) : copyRange(body, p, body.length - p) };
}

// ------------------------------------------------------------------- HELLO
export function encodeHelloRequest({ featuresSupported = ALL_FEATURES, featuresRequired = 0,
  maxFrameBodyRecv = MAX_FRAME, maxValueRecv = MAX_VALUE, maxPushPayloadRecv = MAX_PUSH,
  clientId = null, clientName = null, sdkName = "beat-js", sdkVersion = "0.2.0" } = {}) {
  const tlvs = [];
  let tlvLen = 0;
  for (const [type, v, max] of [[0x01, clientName, 64], [0x02, sdkName, 64], [0x03, sdkVersion, 32]]) {
    if (!v) continue;
    const b = Buffer.from(String(v));
    const n = Math.min(b.length, max);
    tlvs.push(type, b, n);
    tlvLen += 3 + n;
  }
  const args = Buffer.alloc(40 + tlvLen);
  writeU16(args, 0, 2); writeU16(args, 2, 2);
  writeU32(args, 4, featuresSupported);
  writeU32(args, 8, featuresRequired);
  writeU32(args, 12, maxFrameBodyRecv);
  writeU32(args, 16, maxValueRecv);
  writeU32(args, 20, maxPushPayloadRecv);
  if (clientId) toBytes(clientId, "clientId").copy(args, 24, 0, 16);
  let p = 40;
  for (let i = 0; i < tlvs.length; i += 3) {
    args[p] = tlvs[i]; writeU16(args, p + 1, tlvs[i + 2]);
    tlvs[i + 1].copy(args, p + 3, 0, tlvs[i + 2]);
    p += 3 + tlvs[i + 2];
  }
  return encodeFrame(OP.HELLO, null, args);
}
export function decodeHelloReply(body) {
  if (body.length < 50) throw protoErr("HELLO reply fixed part < 50 bytes");
  const h = {
    proto: readU16(body, 0), features: readU32(body, 2),
    maxKey: readU32(body, 6), maxValue: readU32(body, 10),
    maxFrameBody: readU32(body, 14), maxBatchOps: readU32(body, 18),
    maxInflightFrames: readU32(body, 22), maxInflightBytes: readU32(body, 26),
    maxPushPayload: readU32(body, 30), defaultDurability: body[34],
    maxDurability: body[35], authRequired: body[36] === 1,
    serverEpoch: body.readBigUInt64LE(38), idempotencyWindowMs: readU32(body, 46),
    maxFrameBodyToServer: MAX_FRAME, maxValueToServer: MAX_VALUE,
    nodeId: null, serverVersion: null,
  };
  let p = 50;
  while (p < body.length) {
    if (p + 3 > body.length) throw protoErr("truncated HELLO TLV");
    const type = body[p], len = readU16(body, p + 1); p += 3;
    if (p + len > body.length) throw protoErr("HELLO TLV overruns body");
    const v = body.subarray(p, p + len); p += len;
    if (type === 0x41) h.nodeId = body.toString("utf8", p - len, p);
    else if (type === 0x42) h.serverVersion = body.toString("utf8", p - len, p);
    else if (type === 0x43 && len === 4) h.maxFrameBodyToServer = readU32(body, p - len);
    else if (type === 0x44 && len === 4) h.maxValueToServer = readU32(body, p - len);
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

// Module-level validators: encodeOp runs per non-hot op, and
// per-call closures for these measured as pure allocation churn.
function keyOf(lim, v, what = "key", allowEmpty = false) {
  const b = toBytes(v, what);
  if (!allowEmpty && b.length === 0) throw localErr(`${what} must not be empty`);
  if (b.length > lim.maxKey) throw localErr(`${what} ${b.length} > max_key ${lim.maxKey}`, 10);
  return b;
}
function valueOf(lim, v, what = "value") {
  const b = toBytes(v, what);
  if (b.length > lim.maxValueToServer)
    throw localErr(`${what} ${b.length} > max_value ${lim.maxValueToServer}`, 10);
  return b;
}
function ttlVal(d) {
  const t = d.ttlMs;
  if (!Number.isInteger(t) || t < 1 || t > 2147483647)
    throw localErr("ttlMs must be 1..2147483647 (spec 23)");
  return t;
}
function pageOf(d) {
  const count = d.count ?? 1000;
  if (!Number.isInteger(count) || count < 1 || count > 10000)
    throw localErr("count must be 1..10000");
  const b = Buffer.allocUnsafe(12);
  b.writeBigUInt64LE(BigInt(d.cursor ?? 0)); writeU32(b, 8, count); return b;
}
function encodeOp(d, lim) {
  const name = d.name, opts = d.opts ?? {};
  const opcode = OPCODE[name];
  if (opcode === undefined) throw localErr(`unknown op ${name}`, 2);
  if (opts.quiet && !QUIET_OK.has(name))
    throw localErr(`QUIET not legal on ${name} (spec 5)`);
  if (opts.idempotencyKey !== undefined && !IDEM_OK.has(name))
    throw localErr(`idempotencyKey not legal on ${name} (single-key writes only, spec 18)`);
  let key = null, args = null;
  switch (name) {
    case "ping": args = d.payload != null ? toBytes(d.payload, "payload") : null; break;
    case "get": case "del": case "incr": case "card": case "ttl": case "hgetall": case "hlen":
      key = keyOf(lim, d.key); break;
    case "set": key = keyOf(lim, d.key); args = valueOf(lim, d.value); break;
    case "incrby": case "decrby": case "setctr":
      key = keyOf(lim, d.key); args = i64buf(d.delta ?? d.value, "delta"); break;
    case "addset": case "delset": case "hasset":
      key = keyOf(lim, d.key); args = u16len(toBytes(d.member, "member"), "member"); break;
    case "members": key = keyOf(lim, d.key); args = pageOf(d); break;
    case "scan": key = keyOf(lim, d.key ?? "", "prefix", true); args = pageOf(d); break;
    case "expire": key = keyOf(lim, d.key); args = i64buf(ttlVal(d), "ttlMs"); break;
    case "setex": {
      key = keyOf(lim, d.key);
      const v = valueOf(lim, d.value);
      args = Buffer.allocUnsafe(8 + v.length);
      args.writeBigInt64LE(BigInt(ttlVal(d))); v.copy(args, 8);
      break;
    }
    case "addsetex": {
      key = keyOf(lim, d.key);
      const m = toBytes(d.member, "member");
      args = Buffer.allocUnsafe(10 + m.length);
      args.writeBigInt64LE(BigInt(ttlVal(d)));
      putU16Len(args, 8, m, "member");
      break;
    }
    case "publish": {
      key = keyOf(lim, d.channel, "channel");
      const m = toBytes(d.message, "message");
      if (m.length > lim.maxPushPayload)
        throw localErr(`publish payload ${m.length} > max_push_payload ${lim.maxPushPayload}`, 10);
      args = m; break;
    }
    case "subscribe": key = keyOf(lim, d.channel, "channel"); break;
    case "psubscribe": key = keyOf(lim, d.pattern, "pattern"); break;
    case "unsubscribe":
      key = d.channel != null ? keyOf(lim, d.channel, "channel") : null; break;
    case "channels": key = d.pattern != null ? keyOf(lim, d.pattern, "pattern") : null; break;
    case "stats": case "quit": break;
    case "auth": {
      const t = toBytes(d.token, "token");
      if (t.length > 4096) throw localErr("auth token > 4096 bytes", 10);
      args = t; break;
    }
    case "cancel": {
      args = Buffer.allocUnsafe(4); writeU32(args, 0, d.targetId ?? 0); break;
    }
    case "hset": {
      key = keyOf(lim, d.key);
      const f = toBytes(d.field, "field"), v = valueOf(lim, d.value);
      args = Buffer.allocUnsafe(2 + f.length + v.length);
      v.copy(args, putU16Len(args, 0, f, "field"));
      break;
    }
    case "hget": case "hdel":
      key = keyOf(lim, d.key); args = u16len(toBytes(d.field, "field"), "field"); break;
    case "hincrby": {
      key = keyOf(lim, d.key);
      const f = toBytes(d.field, "field"), delta = i64buf(d.delta, "delta");
      args = Buffer.allocUnsafe(2 + f.length + 8);
      delta.copy(args, putU16Len(args, 0, f, "field"));
      break;
    }
    case "mget": {
      const keys = d.keys ?? [];
      if (!keys.length || keys.length > 10000) throw localErr("mget count must be 1..10000");
      // Validate every key before allocating: a bad key late in the
      // list must not leave a half-written frame behind (it is
      // discarded either way, but sizing needs the byte lengths).
      const kbs = new Array(keys.length);
      let total = 4;
      for (let i = 0; i < keys.length; i++) {
        kbs[i] = keyOf(lim, keys[i]);
        if (kbs[i].length > 0xffff) throw localErr(`key too long (${kbs[i].length} > 65535)`, 10);
        total += 2 + kbs[i].length;
      }
      args = Buffer.allocUnsafe(total);
      writeU32(args, 0, keys.length);
      let p = 4;
      for (const kb of kbs) p = putU16Len(args, p, kb, "key");
      break;
    }
    case "mset": {
      const pairs = d.pairs ?? [];
      if (!pairs.length || pairs.length > 10000) throw localErr("mset count must be 1..10000");
      const flat = new Array(pairs.length * 2);
      let total = 4;
      for (let i = 0; i < pairs.length; i++) {
        const kb = keyOf(lim, pairs[i][0]), vb = valueOf(lim, pairs[i][1]);
        if (kb.length > 0xffff) throw localErr(`key too long (${kb.length} > 65535)`, 10);
        flat[i * 2] = kb; flat[i * 2 + 1] = vb;
        total += 2 + kb.length + 4 + vb.length;
      }
      args = Buffer.allocUnsafe(total);
      writeU32(args, 0, pairs.length);
      let p = 4;
      for (let i = 0; i < flat.length; i += 2) {
        p = putU16Len(args, p, flat[i], "key");
        writeU32(args, p, flat[i + 1].length); p += 4;
        flat[i + 1].copy(args, p); p += flat[i + 1].length;
      }
      break;
    }
  }
  const ext = buildExt(opts);
  const frame = encodeFrame(opcode, key, args, { quiet: !!opts.quiet, id: opts.id ?? null, ext });
  if (frame.length - 8 - (opts.id != null ? 4 : 0) > lim.maxFrameBodyToServer)
    throw localErr(`frame body exceeds max_frame_body_to_server ${lim.maxFrameBodyToServer}`, 10);
  return frame;
}
const HASH_OPS = new Set(["hset", "hget", "hdel", "hgetall", "hlen", "hincrby"]);
function featureGate(d, features) {
  // Plain hot ops are the common case: one Set probe, no array
  // literal or need-list allocation per op.
  const opts = d.opts;
  if (!opts) {
    if (!HASH_OPS.has(d.name) && d.name !== "mget" && d.name !== "mset" && d.name !== "auth")
      return;
  }
  const o = opts ?? {};
  let need = 0;
  if (o.quiet) need |= FEATURE.QUIET;
  if (o.id != null) need |= FEATURE.HAS_ID;
  if (o.deadlineMs !== undefined) need |= FEATURE.DEADLINE;
  if (o.idempotencyKey !== undefined) need |= FEATURE.IDEMPOTENCY;
  if (o.durability !== undefined) need |= FEATURE.DURABILITY_LEVELS;
  if (HASH_OPS.has(d.name)) need |= FEATURE.HASH_OPS;
  if (d.name === "mget" || d.name === "mset") need |= FEATURE.MGET_MSET;
  if (d.name === "auth") need |= FEATURE.AUTH;
  const missing = need & ~features;
  if (missing)
    throw new BeatV2Error("server", "beat v2: FEATURE not negotiated",
      { code: 5, executionState: "NOT_EXECUTED", details: { missingFeatures: missing & -missing } });
}

// Expect codes for the hot paths (string expects stay for descriptors).
const EXP = { any: 0, ok: 1, value: 2, int: 3, bool: 4, array: 5, map: 6, members: 7, scan: 7 };

// Circular FIFO for pending entries (measured ~2.4x the head-index
// array with slice compaction under concurrent drain/refill; also
// drops settled-entry references immediately instead of retaining
// them until compaction). Lazily allocated: a sequential client
// never pays for it.
class Ring {
  constructor() { this.buf = new Array(16); this.mask = 15; this.head = 0; this.tail = 0; this.count = 0; }
  push(x) {
    if (this.count === this.buf.length) {
      const old = this.buf, buf = new Array(old.length * 2);
      for (let i = 0; i < this.count; i++) buf[i] = old[(this.head + i) & this.mask];
      this.buf = buf; this.mask = buf.length - 1; this.head = 0; this.tail = this.count;
    }
    this.buf[this.tail] = x;
    this.tail = (this.tail + 1) & this.mask;
    this.count++;
  }
  peek() { return this.count ? this.buf[this.head] : undefined; }
  pop() {
    const x = this.buf[this.head];
    this.buf[this.head] = undefined;
    this.head = (this.head + 1) & this.mask;
    // A drained ring releases burst capacity: retaining a
    // 2048-slot array per idle client is 16KB x connection count.
    // Regrowth is a few doublings per burst round, measured noise
    // against the retained bytes at many-connection scale.
    if (--this.count === 0 && this.buf.length > 256) {
      this.buf = new Array(64); this.mask = 63; this.head = this.tail = 0;
    }
    return x;
  }
  at(i) { return this.buf[(this.head + i) & this.mask]; }
  removeAt(i) {
    const x = this.at(i);
    for (let j = i; j < this.count - 1; j++)
      this.buf[(this.head + j) & this.mask] = this.buf[(this.head + j + 1) & this.mask];
    this.tail = (this.tail - 1) & this.mask;
    this.buf[this.tail] = undefined;
    this.count--;
    return x;
  }
  clear() { this.buf.fill(undefined); this.head = this.tail = this.count = 0; }
}

// One entry shape for every pending thing (single op, pipeline,
// batch, auto-batch collector) so V8/JSC keep one hidden class.
// Allocating the literal measured cheaper than pooling/recycling.
function makeEntry(frame, resolve, reject, expect, name, mutation) {
  return { frame, resolve, reject, quiet: false, mutation, expect, name,
    written: false, settled: false, timer: null, meta: false,
    batch: false, batchExt: null, results: null, slots: null,
    expectCodes: null, next: 0, id: null, fast: false, auto: null };
}
// Slim sub-entry for hot ops (auto-batch/burst members): no
// timer/meta/id/results state exists to preserve. Readers treat
// the absent fields as falsy; `written` is present from birth so
// flush marking it causes no hidden-class transition.
function slimEntry(frame, resolve, reject, expect, name, mutation) {
  return { frame, resolve, reject, expect, name, mutation,
    written: false, settled: false, fast: true };
}
// Convert a plain reply body at buf[off..off+len) per expect code.
// Throws protoErr on type mismatch. Caller guarantees flags==0.
function convertAt(code, type, buf, off, len, decode) {
  switch (code) {
    case 1: if (type !== 0) throw protoErr(`expected OK, got type ${type}`); return undefined;
    case 2:
      if (type === 4) return null;
      if (type !== 1) throw protoErr(`expected VALUE/NULL, got type ${type}`);
      return decode ? buf.toString("utf8", off, off + len) : copyRange(buf, off, len);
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
      if (type === 1) return decode ? buf.toString("utf8", off, off + len) : copyRange(buf, off, len);
      if (type === 4) return null;
      if (type === 2) return fastInt(buf, off);
      if (type === 3) return buf[off] === 1;
      if (type === 5) return parseArrayBody(buf.subarray(off, off + len), decode);
      if (type === 6) return parseMapBody(buf.subarray(off, off + len), decode);
      throw protoErr(`unexpected reply type ${type}`);
  }
}

/**
 * Pipeline/batch results are a plain Array of plain {ok,value} /
 * {ok:false,error} entries, converted as replies arrive. A Proxy
 * lazy variant measured far slower for real readers (trap + index
 * parse per access: read-all ~3-5x eager on Node) and a getter-
 * object variant deopts to dictionary mode on Node; eager decode
 * costs the same string work a raw client pays collecting values.
 * Quiet slots are prefilled; unfilled slots (connection failure)
 * are filled with the failure error before resolving.
 */
// Hot convert: the three reply shapes auto-batch/pipeline/batch
// actually carry, inlined ahead of the general switch. Anything
// else (mismatch, collections, bool) takes convertAt and its
// protocol errors.
function convertFast(code, type, buf, off, len, decode) {
  if (code === 2 && type === 1)
    return decode ? buf.toString("utf8", off, off + len) : copyRange(buf, off, len);
  if (code === 3 && type === 2 && len === 8) return fastInt(buf, off);
  if (code === 1 && type === 0) return undefined;
  if (code === 2 && type === 4) return null;
  return convertAt(code, type, buf, off, len, decode);
}
function makeResults(plan) {
  const results = new Array(plan.n);
  if (plan.quietMask)
    for (let i = 0; i < plan.n; i++)
      if (plan.quietMask[i]) results[i] = { ok: true, value: undefined, quiet: true };
  return results;
}
function resultsFail(results, err) {
  for (let i = 0; i < results.length; i++)
    if (results[i] === undefined) results[i] = { ok: false, error: err };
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
    autoReconnect: !!o.autoReconnect, autoBatch: o.autoBatch !== false,
    onPush: o.onPush ?? null, onGap: o.onGap ?? null,
    maxFrameBodyRecv: o.maxFrameBodyRecv ?? MAX_FRAME, maxValueRecv: o.maxValueRecv ?? MAX_VALUE,
    maxPushPayloadRecv: o.maxPushPayloadRecv ?? MAX_PUSH };
}

// Push message with lazy fields: seq/epoch/message decode on first
// access from the borrowed chunk (buf + offsets, no subarray copy).
// channel/pattern/gap are resolved at route time; gap is computed
// from hi/lo words there so the hot path allocates no BigInts
// (readBigUInt64LE measured ~3x the hi/lo word reads on Node).
class PushMsg {
  constructor(buf, seqOff, end, channel, pattern, decode, gap) {
    this._buf = buf; this.channel = channel; this.pattern = pattern;
    this._seqOff = seqOff; this._end = end; this._decode = decode;
    this.gap = gap; this._seq = null; this._epoch = null; this._message = null;
  }
  // The borrowed chunk is dropped once every lazy field has
  // materialized, so a retained message cannot pin a whole
  // receive chunk through this object.
  #materialized() {
    if (this._seq !== null && this._epoch !== null && this._message !== null)
      this._buf = null;
  }
  get seq() {
    if (this._seq === null) { this._seq = this._buf.readBigUInt64LE(this._seqOff); this.#materialized(); }
    return this._seq;
  }
  get epoch() {
    if (this._epoch === null) { this._epoch = this._buf.readBigUInt64LE(this._seqOff + 8); this.#materialized(); }
    return this._epoch;
  }
  get message() {
    if (this._message === null) {
      const a = this._seqOff + 16;
      this._message = this._decode ? this._buf.toString("utf8", a, this._end)
        : copyRange(this._buf, a, this._end - a);
      this.#materialized();
    }
    return this._message;
  }
}

// Shared prepared frames across clients (many-connection clients
// repeating one op share one frame Buffer; socket.write never
// mutates it). Reuse is gated on the receiving client's negotiated
// limits via the stored key/value byte lengths. String args only:
// identity compare is the hit test, byte lengths are precomputed.
const sharedHot = {
  getKey: undefined, getFrame: null, getKeyBytes: 0,
  setKey: undefined, setVal: undefined, setFrame: null, setKeyBytes: 0, setValBytes: 0,
  incrKey: undefined, incrFrame: null, incrKeyBytes: 0,
  delKey: undefined, delFrame: null, delKeyBytes: 0,
  pubCh: undefined, pubMsg: undefined, pubFrame: null, pubChBytes: 0, pubMsgBytes: 0,
};
const byteLen = (v) => typeof v === "string" ? Buffer.byteLength(v) : -1;

// Ops eligible for auto-batch coalescing: plain frames, no per-op
// timer/meta/id/quiet/signal state to preserve, legal inside BATCH.
const AUTO_BATCH_MIN = 16; // below this BATCH envelope overhead loses to frames
// Envelope cap: larger envelopes cut per-op wire/server work at
// high concurrency (concurrent-1024); the negotiated
// maxBatchOps/maxFrameBody still gate every envelope, and a
// 512-op reply stays a few tens of KB for hot-op frames.
const AUTO_BATCH_MAX = 512;
const NO_AUTO = new Set(["hello", "quit", "subscribe", "psubscribe",
  "unsubscribe", "auth", "batch", "cancel"]);

export class ClientV2 {
  #opts; #sock = null; #buf = null; #pending = null; // Ring, lazy
  #outbox = null; #flushQueued = false; #closed = true; #everConnected = false;
  // Prepared-frame cache: last key/value per hot op (bench + app loops
  // repeat the same op; a hit skips encode entirely).
  #hotGetKey; #hotGetFrame; #hotSetKey; #hotSetVal; #hotSetFrame;
  #hotIncrKey; #hotIncrFrame; #hotPubCh; #hotPubMsg; #hotPubFrame;
  #hotDelKey; #hotDelFrame;
  // Single-flight fast path: sole in-flight op on an idle connection
  // uses fields, not an entry object.
  #sResolve = null; #sReject = null; #sExpect = 0; #sMutation = false;
  #sTimer = null; #sName = "";
  #subs = null; // Map channel -> Set<handler>, lazy; pattern keyed "p:"+pattern
  #seqSeen = null; #nextId = 1;
  hello = null; protocolVersion = 2; lastMeta = null;

  constructor(opts) { this.#opts = normalizeOpts(opts); }
  get closed() { return this.#closed; }
  get addr() { return `${this.#opts.host}:${this.#opts.port}`; }
  get pendingCount() { return (this.#pending?.count ?? 0) + (this.#outbox?.length ?? 0) + (this.#sResolve ? 1 : 0); }
  get #idle() { return !this.#sResolve && !this.#outbox?.length && !this.#pending?.count; }
  #ring() { return this.#pending ??= new Ring(); }
  // One limits object per client, refreshed when HELLO lands:
  // encode paths read it per op and must not allocate it per op.
  #limCache = { maxKey: 1024, maxValueToServer: MAX_VALUE,
    maxFrameBodyToServer: MAX_FRAME, maxPushPayload: MAX_PUSH };
  get #lim() {
    const h = this.hello, c = this.#limCache;
    if (h && c.hello !== h) {
      c.hello = h;
      c.maxKey = h.maxKey; c.maxValueToServer = h.maxValueToServer;
      c.maxFrameBodyToServer = h.maxFrameBodyToServer; c.maxPushPayload = h.maxPushPayload;
    }
    return c;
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
      this.#sock = sock; this.#buf = null; this.#pending?.clear(); this.#outbox = null;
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
          for (const key of this.#subs?.keys() ?? []) {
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
        buf = buf.length ? join2(buf, d) : d;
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
        if (buf.length > frame.consumed) this.#buf = copyRange(buf, frame.consumed, buf.length - frame.consumed);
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
    if (this.#pending) {
      for (let i = 0; i < this.#pending.count; i++) this.#failEntry(this.#pending.at(i), e);
      this.#pending.clear();
    }
    if (this.#outbox) for (const en of this.#outbox) this.#failEntry(en, e, false);
    this.#outbox = null; this.#peak = 0;
  }
  #onDead(e) {
    if (this.#closed) return;
    this.#teardown(e);
    this.#sock?.destroy();
  }
  #failEntry(en, e, written = en.written) {
    if (en.timer) clearTimeout(en.timer);
    if (en.settled) return; en.settled = true;
    const wrap = (mutation) => e instanceof BeatV2Error
      ? new BeatV2Error(e.kind, e.message, { code: e.code,
          executionState: written && mutation ? "MAYBE_COMMITTED" : "NOT_EXECUTED",
          retryable: e.retryable, details: e.details, cause: e.cause }) : e;
    if (en.auto) { // auto-batch collector: fail each sub-op on its own mutation flag
      for (let i = en.next; i < en.autoTo; i++) {
        const sub = en.auto[i];
        if (!sub.settled) { sub.settled = true; sub.reject(wrap(sub.mutation)); }
      }
      return;
    }
    if (en.results) { // pipeline/batch: per-op results, never a bare rejection
      resultsFail(en.results, wrap(en.mutation));
      en.resolve(en.meta ? { value: en.results, ext: en.batchExt ?? null } : en.results);
      return;
    }
    en.reject(wrap(en.mutation));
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
  // Hot op with prepared frame. Idle connection (in-flight 0):
  // single-flight fields + eager write, no queue/entry allocation —
  // sequential RTT is the floor here and nothing may add to it.
  // Busy: entry, direct write at low concurrency, coalescing
  // outbox under real concurrency. Caller checked !closed && !opts.
  #fastOp(frame, expect, mutation, name) {
    // A burst teaches peak>=8 and coalescing stays on for the
    // next burst round (its first op is the only idle-issued
    // one, so the streak never builds). A sequential caller
    // issues every op idle: after a short streak the peak
    // decays and single-flight resumes instead of paying an
    // entry allocation plus a microtask on every op forever.
    if (this.#idle) {
      if (++this.#idleStreak >= 4) this.#peak = 0;
    } else this.#idleStreak = 0;
    if (this.#peak < 8 && this.#idle) {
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
      const en = slimEntry(frame, resolve, reject, expect, name, mutation);
      // No coalescing queue to join and low concurrency: write now,
      // skip the outbox/flush layers (pool-like shape).
      if (this.#peak < 8 && !this.#outbox?.length && !this.#closed) {
        en.written = true;
        this.#ring().push(en);
        if (this.#pending.count > this.#peak) this.#peak = this.#pending.count;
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
        const en = makeEntry(frame, resolve, reject, EXP.ok, d.name, true);
        en.quiet = true;
        this.#pushOut(en);
      });
    }
    return new Promise((resolve, reject) => {
      const en = makeEntry(frame, resolve, reject, EXP[EXPECT[d.name] ?? "any"],
        d.name, WRITE_OPS.has(d.name) || d.name === "publish");
      en.meta = !!opts.meta; en.id = opts.id ?? null;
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
    if (this.#idle && !this.#closed) {
      en.written = true;
      this.#ring().push(en);
      this.#writeEntry(en);
      return;
    }
    this.#pushOut(en);
  }
  #peak = 0; // peak in-flight on this connection (flush policy)
  #idleStreak = 0; // consecutive ops issued on an idle connection
  #pushOut(en) {
    if (this.#closed) { this.#failEntry(en, new BeatV2Error("closed", "beat v2: client is closed"), false); return; }
    const wasIdle = !this.#sResolve && !this.#pending?.count && !this.#outbox?.length;
    if (wasIdle) { if (++this.#idleStreak >= 4) this.#peak = 0; }
    else this.#idleStreak = 0;
    (this.#outbox ??= []).push(en);
    const total = (this.#pending?.count ?? 0) + this.#outbox.length;
    if (total > this.#peak) this.#peak = total;
    // Coalesce same-tick writes only under real concurrency
    // (peak>=8, learned from the first burst): there one combined
    // write — auto-batched into a BATCH envelope at >=16 — cuts
    // server work per op several-fold vs per-op writes. Below
    // that the microtask delay costs more latency than it saves,
    // so flush eagerly. Cork is used only for the combined write.
    if (this.#peak < 8) this.#flush();
    else if (!this.#flushQueued) {
      this.#flushQueued = true;
      queueMicrotask(() => { this.#flushQueued = false; this.#flush(); });
    }
  }
  #eligible(en) {
    if (en.fast) return true;
    return !en.quiet && !en.results && !en.auto && !en.timer && !en.meta &&
      en.id == null && !NO_AUTO.has(en.name);
  }
  #canBatch() {
    return this.#opts.autoBatch && this.hello && (this.hello.features & FEATURE.BATCH);
  }
  // Wrap entries[from..to) in one collector — offsets into the
  // caller's array, no slice copy; the array is read-only for the
  // collector's lifetime and must not be recycled while it lives.
  // batch=true: one BATCH envelope. batch=false: frames as-is,
  // replies settle sub-entries in order (bursts below the floor).
  #collector(entries, batch, from, to, mutation) {
    return { frame: null, resolve: null, reject: null, quiet: false,
      mutation, expect: 0, name: batch ? "auto-batch" : "burst",
      written: false, settled: false, timer: null, meta: false,
      batch, batchExt: null, results: null, id: null, fast: false,
      auto: entries, autoFrom: from, autoTo: to, next: from };
  }
  // TX slab ring: reusable envelope buffers, recycled ONLY from
  // the socket.write callback (the point Node/Bun guarantee the
  // bytes are flushed). Reusing a slab before its callback would
  // overwrite queued bytes — that is the invariant that makes
  // the ring safe. All slabs busy or oversize: fresh allocation.
  #txSlabs = null; // [{buf, busy}] lazy, 4 slots
  // Returns [view, slot|null]: slot null = fresh allocation, no
  // callback needed. Caller fills view, then #txCommit writes it.
  #txAcquire(len) {
    if (len >= 4096) {
      const slabs = this.#txSlabs ??= [{ buf: null, busy: false }, { buf: null, busy: false },
        { buf: null, busy: false }, { buf: null, busy: false }];
      for (const slot of slabs) {
        if (slot.busy) continue;
        if (!slot.buf || slot.buf.length < len)
          slot.buf = Buffer.allocUnsafe(Math.max(len, 8192));
        slot.busy = true;
        return [slot.buf.subarray(0, len), slot];
      }
    }
    return [Buffer.allocUnsafe(len), null];
  }
  #txCommit(view, slot) {
    if (slot) this.#sock.write(view, () => {
      slot.busy = false;
      // Do not retain a huge envelope slab per idle client; the
      // next large burst reallocates once.
      if (slot.buf.length > 65536) slot.buf = null;
    });
    else this.#sock.write(view);
  }
  #writeEntry(en) {
    const sock = this.#sock;
    if (!en.auto) { sock.write(en.frame); return; }
    const subs = en.auto, from = en.autoFrom, to = en.autoTo;
    if (to - from === 1 && !en.batch) { sock.write(subs[from].frame); return; }
    let bodyLen = 0;
    for (let i = from; i < to; i++) bodyLen += subs[i].frame.length;
    if (bodyLen <= 65536) {
      // One combined write beats per-frame corked write() calls
      // for small frames (per-call JS->native cost dominates the
      // copy), into a callback-recycled TX slab when one is free.
      const headLen = en.batch ? 8 : 0;
      const [buf, slot] = this.#txAcquire(headLen + bodyLen);
      if (en.batch) {
        buf[0] = OP.BATCH; buf[1] = FLAG.BATCH;
        writeU16(buf, 2, 0); writeU32(buf, 4, bodyLen);
      }
      let o = headLen;
      for (let i = from; i < to; i++) {
        const f = subs[i].frame;
        f.copy(buf, o); o += f.length;
      }
      this.#txCommit(buf, slot);
      return;
    }
    // Large frames: cork/writev, no copy.
    sock.cork();
    if (en.batch) {
      const hdr = Buffer.allocUnsafe(8);
      hdr[0] = OP.BATCH; hdr[1] = FLAG.BATCH;
      writeU16(hdr, 2, 0); writeU32(hdr, 4, bodyLen);
      sock.write(hdr);
    }
    for (let i = from; i < to; i++) sock.write(subs[i].frame);
    sock.uncork();
  }
  #outboxSpare = null;
  #flush() {
    const entries = this.#outbox;
    if (!entries?.length || this.#closed) return;
    this.#outbox = this.#outboxSpare; this.#outboxSpare = null;
    if (this.#outbox) this.#outbox.length = 0;
    const ring = this.#ring();
    let hasQuiet = false;
    for (const e of entries) if (e.quiet) { hasQuiet = true; break; }
    if (hasQuiet) {
      // Quiet entries resolve on flush; keep the simple path (no
      // auto-batch grouping) so the write callback owns them all.
      for (const e of entries) { e.written = true; if (!e.quiet) ring.push(e); }
      const sock = this.#sock;
      sock.cork();
      for (let i = 0; i < entries.length - 1; i++) this.#writeEntry(entries[i]);
      const last = entries[entries.length - 1];
      if (last.auto || last.results) {
        this.#writeEntry(last);
        sock.write("", (err) => {
          if (err) this.#onDead(new BeatV2Error("io", `beat v2: write failed: ${err.message}`, { cause: err }));
          else for (const e of entries) if (e.quiet && !e.settled) { e.settled = true; e.resolve(undefined); }
        });
      } else {
        sock.write(last.frame, (err) => {
          if (err) this.#onDead(new BeatV2Error("io", `beat v2: write failed: ${err.message}`, { cause: err }));
          else for (const e of entries) if (e.quiet && !e.settled) { e.settled = true; e.resolve(undefined); }
        });
      }
      sock.uncork();
      return; // callback still reads entries; don't recycle the array
    }
    const canBatch = this.#canBatch();
    const maxOps = Math.min(AUTO_BATCH_MAX, this.hello?.maxBatchOps || AUTO_BATCH_MAX);
    const maxBody = (this.hello?.maxFrameBodyToServer ?? MAX_FRAME) - 8;
    const sock = this.#sock;
    // Fast path: every entry eligible (the concurrent-burst shape).
    // One scan computes mutation + eligibility; collectors take
    // offsets into `entries`, which they own until settled, so
    // there is no plan array, no slice, and the array is not
    // recycled as the outbox spare.
    if (canBatch && entries.length >= AUTO_BATCH_MIN) {
      let mutation = false, allEligible = true;
      for (const e of entries) {
        if (e.mutation) mutation = true;
        if (!e.fast && !this.#eligible(e)) { allEligible = false; break; }
      }
      if (allEligible) {
        const collectors = [];
        let i = 0;
        while (i < entries.length) {
          let j = i, bytes = 0;
          while (j < entries.length && j - i < maxOps &&
                 bytes + entries[j].frame.length <= maxBody) {
            entries[j].written = true;
            bytes += entries[j].frame.length; j++;
          }
          if (j === i) j = i + 1; // single frame over maxBody: send alone, server judges
          if (j - i >= AUTO_BATCH_MIN || collectors.length === 0 && j === entries.length)
            collectors.push(this.#collector(entries, j - i >= AUTO_BATCH_MIN, i, j, mutation));
          else
            for (let k = i; k < j; k++) collectors.push(entries[k]);
          i = j;
        }
        for (const en of collectors) { en.written = true; ring.push(en); }
        if (collectors.length === 1) this.#writeEntry(collectors[0]);
        else {
          sock.cork();
          for (const en of collectors) this.#writeEntry(en);
          sock.uncork();
        }
        return;
      }
    }
    // General path: group consecutive eligible entries; a run
    // at/over the floor becomes one BATCH envelope. Barriers
    // (pipeline/batch/meta/timer/id entries) keep their own
    // pending slot and wire order.
    let i = 0, ownsEntries = false;
    const plan = []; // pending entries in wire order
    while (i < entries.length) {
      if (canBatch && this.#eligible(entries[i])) {
        let j = i, bytes = 0, mutation = false;
        while (j < entries.length && j - i < maxOps && this.#eligible(entries[j]) &&
               bytes + entries[j].frame.length <= maxBody) {
          if (entries[j].mutation) mutation = true;
          entries[j].written = true;
          bytes += entries[j].frame.length; j++;
        }
        if (j - i >= AUTO_BATCH_MIN) {
          plan.push(this.#collector(entries, true, i, j, mutation));
          ownsEntries = true;
          i = j;
          continue;
        }
      }
      plan.push(entries[i++]);
    }
    for (const en of plan) { en.written = true; ring.push(en); }
    if (plan.length === 1) this.#writeEntry(plan[0]);
    else {
      sock.cork();
      for (const en of plan) this.#writeEntry(en);
      sock.uncork();
    }
    if (!ownsEntries && entries.length <= 512) {
      entries.length = 0;
      this.#outboxSpare = entries;
    }
    // Peak is sticky (reset on teardown/dial only): concurrent
    // rounds pass through an idle instant between reply and the
    // workers' next ops, and resetting there would make every
    // round re-learn concurrency with direct writes. A client
    // that once burst keeps coalescing; sequential ops take the
    // idle single-flight path and never pay the microtask.
  }

  /**
   * Pool burst entry point (internal): a same-tick burst of hot ops
   * dispatched to this one connection as a single collector —
   * BATCH envelope at/over the floor, coalesced frames below it.
   * This is the multiplex win: 64 concurrent pool ops become one
   * server batch instead of 64 writes spread over 8 connections.
   * flat[from..to): stride-6 [name,key,value,message,resolve,reject]
   */
  _burst(flat, from, to) {
    if (this.#closed) {
      const e = new BeatV2Error("closed", "beat v2: client is closed");
      for (let i = from; i < to; i += 6) flat[i + 5](e);
      return;
    }
    const entries = [];
    let mutation = false;
    for (let i = from; i < to; i += 6) {
      const name = flat[i];
      try {
        const frame = this.#hotFrame(name, flat[i + 1], flat[i + 2], flat[i + 3]);
        const mut = WRITE_OPS.has(name) || name === "publish";
        if (mut) mutation = true;
        entries.push(slimEntry(frame, flat[i + 4], flat[i + 5],
          EXP[EXPECT[name]], name, mut));
      } catch (e) { flat[i + 5](e); } // invalid op rejects alone; rest proceed
    }
    if (!entries.length) return;
    if (entries.length === 1) { this.#sendEntry(entries[0]); return; }
    const batch = entries.length >= AUTO_BATCH_MIN && this.#canBatch();
    const en = this.#collector(entries, batch, 0, entries.length, mutation);
    const total = (this.#pending?.count ?? 0) + entries.length;
    if (total > this.#peak) this.#peak = total;
    this.#sendEntry(en);
  }
  // Prepared frame for a hot op: per-client cache, then the shared
  // cross-client cache (limit-gated), then encode + populate both.
  #hotFrame(name, key, value, message) {
    if (name === "get" && this.#hotGetFrame && this.#hotGetKey === key) return this.#hotGetFrame;
    if (name === "set" && this.#hotSetFrame && this.#hotSetKey === key && this.#hotSetVal === value) return this.#hotSetFrame;
    if (name === "incr" && this.#hotIncrFrame && this.#hotIncrKey === key) return this.#hotIncrFrame;
    if (name === "del" && this.#hotDelFrame && this.#hotDelKey === key) return this.#hotDelFrame;
    if (name === "publish" && this.#hotPubFrame && this.#hotPubCh === key && this.#hotPubMsg === message) return this.#hotPubFrame;
    const lim = this.#lim;
    if (name === "get" && sharedHot.getFrame && sharedHot.getKey === key && sharedHot.getKeyBytes <= lim.maxKey) {
      this.#hotGetKey = key; this.#hotGetFrame = sharedHot.getFrame;
      return sharedHot.getFrame;
    }
    if (name === "set" && sharedHot.setFrame && sharedHot.setKey === key && sharedHot.setVal === value &&
        sharedHot.setKeyBytes <= lim.maxKey && sharedHot.setValBytes <= lim.maxValueToServer) {
      this.#hotSetKey = key; this.#hotSetVal = value; this.#hotSetFrame = sharedHot.setFrame;
      return sharedHot.setFrame;
    }
    if ((name === "incr" || name === "del")) {
      const sf = name === "incr" ? sharedHot.incrFrame : sharedHot.delFrame;
      const sk = name === "incr" ? sharedHot.incrKey : sharedHot.delKey;
      const sb = name === "incr" ? sharedHot.incrKeyBytes : sharedHot.delKeyBytes;
      if (sf && sk === key && sb <= lim.maxKey) {
        if (name === "incr") { this.#hotIncrKey = key; this.#hotIncrFrame = sf; }
        else { this.#hotDelKey = key; this.#hotDelFrame = sf; }
        return sf;
      }
    }
    if (name === "publish" && sharedHot.pubFrame && sharedHot.pubCh === key && sharedHot.pubMsg === message &&
        sharedHot.pubChBytes <= lim.maxKey && sharedHot.pubMsgBytes <= lim.maxPushPayload) {
      this.#hotPubCh = key; this.#hotPubMsg = message; this.#hotPubFrame = sharedHot.pubFrame;
      return sharedHot.pubFrame;
    }
    // Cache miss. String args encode straight into the frame
    // buffer: one allocation, no intermediate key/value Buffers
    // and no second copy (the varying-key workload pays this on
    // every op). Non-string args take the general encoder.
    const direct = this.#encodeHot(name, key, value, message, lim);
    const frame = direct ? direct.frame
      : encodeOp(name === "publish" ? { name, channel: key, message }
          : name === "set" ? { name, key, value } : { name, key }, lim);
    const kb = direct ? direct.kb : byteLen(key);
    if (name === "get") {
      this.#hotGetKey = key; this.#hotGetFrame = frame;
      if (kb >= 0) { sharedHot.getKey = key; sharedHot.getFrame = frame; sharedHot.getKeyBytes = kb; }
    } else if (name === "set") {
      this.#hotSetKey = key; this.#hotSetVal = value; this.#hotSetFrame = frame;
      const vb = direct ? direct.vb : byteLen(value);
      if (kb >= 0 && vb >= 0) {
        sharedHot.setKey = key; sharedHot.setVal = value; sharedHot.setFrame = frame;
        sharedHot.setKeyBytes = kb; sharedHot.setValBytes = vb;
      }
    } else if (name === "incr" || name === "del") {
      if (name === "incr") { this.#hotIncrKey = key; this.#hotIncrFrame = frame; }
      else { this.#hotDelKey = key; this.#hotDelFrame = frame; }
      if (kb >= 0) {
        if (name === "incr") { sharedHot.incrKey = key; sharedHot.incrFrame = frame; sharedHot.incrKeyBytes = kb; }
        else { sharedHot.delKey = key; sharedHot.delFrame = frame; sharedHot.delKeyBytes = kb; }
      }
    } else { // publish
      this.#hotPubCh = key; this.#hotPubMsg = message; this.#hotPubFrame = frame;
      const mb = direct ? direct.vb : byteLen(message);
      if (kb >= 0 && mb >= 0) {
        sharedHot.pubCh = key; sharedHot.pubMsg = message; sharedHot.pubFrame = frame;
        sharedHot.pubChBytes = kb; sharedHot.pubMsgBytes = mb;
      }
    }
    return frame;
  }
  // One-allocation hot frame for string args; null when any arg
  // is not a string (Buffer/number args keep encodeOp semantics).
  // Limit checks mirror encodeOp exactly, including error codes.
  #encodeHot(name, key, value, message, lim) {
    if (typeof key !== "string") return null;
    const isSet = name === "set", isPub = name === "publish";
    const tail = isSet ? value : isPub ? message : null;
    if (tail !== null && typeof tail !== "string") return null;
    const kb = Buffer.byteLength(key);
    if (kb === 0) throw localErr(`${isPub ? "channel" : "key"} must not be empty`);
    if (kb > lim.maxKey || kb > 0xffff)
      throw localErr(`${isPub ? "channel" : "key"} ${kb} > max_key ${lim.maxKey}`, 10);
    const vb = tail === null ? 0 : Buffer.byteLength(tail);
    if (isSet && vb > lim.maxValueToServer)
      throw localErr(`value ${vb} > max_value ${lim.maxValueToServer}`, 10);
    if (isPub && vb > lim.maxPushPayload)
      throw localErr(`publish payload ${vb} > max_push_payload ${lim.maxPushPayload}`, 10);
    const bodyLen = kb + vb;
    if (bodyLen > lim.maxFrameBodyToServer)
      throw localErr(`frame body exceeds max_frame_body_to_server ${lim.maxFrameBodyToServer}`, 10);
    const frame = Buffer.allocUnsafe(8 + bodyLen);
    frame[0] = name === "get" ? OP.GET : isSet ? OP.SET : name === "incr" ? OP.INCR
      : name === "del" ? OP.DEL : OP.PUBLISH;
    frame[1] = 0;
    writeU16(frame, 2, kb); writeU32(frame, 4, bodyLen);
    frame.write(key, 8);
    if (tail !== null && vb) frame.write(tail, 8 + kb);
    return { frame, kb, vb };
  }

  #onData(chunk) {
    let buf = this.#buf ? join2(this.#buf, chunk) : chunk;
    this.#buf = null;
    let off = 0;
    const decode = this.#decode;
    const maxBody = this.hello?.maxFrameBody ?? MAX_FRAME;
    const ring = this.#pending;
    try {
      while (off < buf.length) {
        const avail = buf.length - off;
        // Fast path: plain reply (no id/ext), simple type, or PUSH.
        if (avail >= 8 && buf[off + 1] === 0 && buf[off] <= 8 && buf[off] !== 7) {
          const bodyLen = readU32(buf, off + 4);
          if (bodyLen > maxBody) throw protoErr(`reply body_len ${bodyLen} exceeds negotiated cap ${maxBody}`);
          if (avail < 8 + bodyLen) break;
          const type = buf[off], bodyOff = off + 8;
          off += 8 + bodyLen;
          if (type === 8) { this.#onPush(buf, bodyOff, bodyLen); continue; }
          if (this.#sResolve) { // single was written first, always
            const resolve = this.#sResolve, reject = this.#sReject;
            const expect = this.#sExpect;
            this.#sResolve = this.#sReject = null;
            if (this.#sTimer) { clearTimeout(this.#sTimer); this.#sTimer = null; }
            this.lastMeta = null;
            try { resolve(convertFast(expect, type, buf, bodyOff, bodyLen, decode)); }
            catch (e) { reject(e); this.#onDead(e); }
            continue;
          }
          const en = ring?.peek();
          if (!en) throw protoErr("reply with no pending request");
          if (en.auto) {
            if (en.batch) throw protoErr("plain reply for auto-batch envelope");
            const sub = en.auto[en.next++];
            if (!sub.settled) {
              sub.settled = true;
              try { sub.resolve(convertFast(sub.expect, type, buf, bodyOff, bodyLen, decode)); }
              catch (e) { sub.reject(e); this.#onDead(e); }
            }
            if (en.next === en.autoTo) ring.pop();
            continue;
          }
          if (en.results && !en.batch) { // pipeline collector
            // slots is null when reply order is result order
            // (no quiet ops): the reply index is the slot.
            const i = en.slots ? en.slots[en.next++] : en.next++;
            try {
              en.results[i] = { ok: true, value: convertFast(en.expectCodes[i], type, buf, bodyOff, bodyLen, decode) };
            } catch (e) { en.results[i] = { ok: false, error: e }; }
            if (en.next === (en.slots ? en.slots.length : en.results.length)) {
              ring.pop();
              if (en.timer) clearTimeout(en.timer);
              if (!en.settled) { en.settled = true; en.resolve(en.results); }
            }
            continue;
          }
          if (!en.results && !en.meta) {
            ring.pop();
            if (en.timer) clearTimeout(en.timer);
            if (!en.settled) {
              en.settled = true; this.lastMeta = null;
              try { en.resolve(convertFast(en.expect, type, buf, bodyOff, bodyLen, decode)); }
              catch (e) { en.reject(e); this.#onDead(e); }
            }
            continue;
          }
          // meta/batch entry with a plain frame: fall through to
          // general handling by rewinding to this frame.
          off -= 8 + bodyLen;
        }
        const frame = decodeFrame(buf, off, maxBody);
        if (!frame) break;
        const frameOff = off;
        off += frame.consumed;
        if (frame.type === REPLY.PUSH) {
          // body may carry ext; route via parsed offsets
          this.#onPush(buf, frameOff + frame.consumed - frame.body.length, frame.body.length);
          continue;
        }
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
        let en = ring?.peek();
        if (!en) throw protoErr("reply with no pending request");
        if (frame.id != null && en.id !== frame.id && !en.results && !en.auto) {
          // HAS_ID replies may arrive out of order (spec 9B): match by id.
          let idx = -1;
          for (let i = 0; i < ring.count; i++)
            if (ring.at(i).id === frame.id) { idx = i; break; }
          if (idx < 0) throw protoErr(`reply id ${frame.id} matches no pending request`);
          en = ring.removeAt(idx);
          this.#settle(en, frame);
          continue;
        }
        if (en.auto && !en.batch) {
          const sub = en.auto[en.next++];
          if (!sub.settled) {
            sub.settled = true;
            if (frame.type === REPLY.ERROR) sub.reject(parseErrorBody(frame.body, frame.ext));
            else {
              try { sub.resolve(this.#convertCode(sub.expect, frame)); }
              catch (e) { sub.reject(e); this.#onDead(e); }
            }
          }
          if (en.next === en.autoTo) ring.pop();
          continue;
        }
        if (en.results && !en.batch) {
          const slotCount = en.slots ? en.slots.length : en.results.length;
          if (en.next >= slotCount) throw protoErr("more pipeline replies than requests");
          const i = en.slots ? en.slots[en.next++] : en.next++;
          if (frame.type === REPLY.ERROR)
            en.results[i] = { ok: false, error: parseErrorBody(frame.body, frame.ext) };
          else {
            try { en.results[i] = { ok: true, value: this.#convertCode(en.expectCodes[i], frame) }; }
            catch (e) { en.results[i] = { ok: false, error: e }; }
          }
          if (en.next === slotCount) {
            ring.pop();
            if (en.timer) clearTimeout(en.timer);
            if (!en.settled) { en.settled = true; en.resolve(en.results); }
          }
          continue;
        }
        if (frame.type === REPLY.BATCH_REPLY) {
          if (!en.batch) throw protoErr("BATCH_REPLY for non-batch request");
          this.#collectBatch(en, frame);
          if (!(frame.flags & FLAG.MORE)) { ring.pop(); this.#settleBatch(en); }
          continue;
        }
        if (en.batch && frame.type === REPLY.ERROR) {
          ring.pop();
          if (en.auto) { // whole-envelope error: reject every sub-op
            const err = parseErrorBody(frame.body, frame.ext);
            en.settled = true;
            for (let i = en.next; i < en.autoTo; i++) {
              const sub = en.auto[i];
              if (!sub.settled) { sub.settled = true; sub.reject(err); }
            }
          } else this.#settle(en, frame);
          continue;
        }
        ring.pop();
        this.#settle(en, frame);
      }
    } catch (e) {
      this.#onDead(e instanceof BeatV2Error ? e : protoErr(e.message));
      return;
    }
    // Leftover is an exact-size copy: a subarray would pin the
    // whole chunk for the sake of a partial frame tail.
    if (off < buf.length) this.#buf = copyRange(buf, off, buf.length - off);
  }
  #settle(en, frame) {
    if (en.timer) clearTimeout(en.timer);
    if (en.settled) return; en.settled = true;
    this.lastMeta = frame.ext;
    if (frame.type === REPLY.ERROR) {
      const err = parseErrorBody(frame.body, frame.ext);
      if (en.results) { // batch envelope error: per-op results
        resultsFail(en.results, err);
        en.resolve(en.meta ? { value: en.results, ext: frame.ext } : en.results);
      } else en.reject(err);
      return;
    }
    try {
      const v = this.#convertCode(en.expect, frame);
      en.resolve(en.meta ? { value: v, ext: frame.ext, id: frame.id } : v);
    } catch (e) { en.reject(e); this.#onDead(e); }
  }
  #convertCode(code, frame) {
    return convertAt(code, frame.type, frame.body, 0, frame.body.length, this.#decode);
  }
  #collectBatch(en, frame) {
    const body = frame.body, decode = this.#decode;
    const maxBody = this.hello?.maxFrameBody ?? MAX_FRAME;
    const subs = en.auto, results = en.results, slots = en.slots;
    const totalSlots = subs ? en.autoTo : (slots ? slots.length : results.length);
    // Local cursor, written back at the end: on a protocol error
    // the teardown path re-walks from the stale cursor, where the
    // per-sub settled checks skip everything already resolved.
    let next = en.next, off = 0;
    while (off < body.length) {
      if (body.length - off < 8) throw protoErr("BATCH_REPLY sub-frames do not tile body");
      const type = body[off], flags = body[off + 1];
      const bodyLen = readU32(body, off + 4);
      if (bodyLen > maxBody)
        throw protoErr(`reply body_len ${bodyLen} exceeds negotiated cap`);
      let p, total;
      if (flags === 0) { // plain sub-reply: the hot shape
        p = off + 8; total = 8 + bodyLen;
      } else {
        if (type === REPLY.BATCH_REPLY || type === REPLY.PUSH)
          throw protoErr("nested BATCH_REPLY/PUSH inside batch");
        if (flags & ~0x16) throw protoErr(`reserved reply flag bits set (0x${flags.toString(16)})`);
        total = 8 + ((flags & FLAG.HAS_ID) ? 4 : 0) + bodyLen;
        p = off + 8 + ((flags & FLAG.HAS_ID) ? 4 : 0);
        if (flags & FLAG.HAS_EXT) {
          if (bodyLen < 2) throw protoErr("HAS_EXT with body_len < 2");
          const extLen = readU16(body, p);
          if (extLen < 2 || extLen > bodyLen) throw protoErr("ext_len out of range");
          if (off + total > body.length) throw protoErr("BATCH_REPLY sub-frames do not tile body");
          parseExt(body, p, extLen); // validate; per-sub ext not surfaced
          p += extLen;
        }
      }
      if (type === REPLY.BATCH_REPLY || type === REPLY.PUSH)
        throw protoErr("nested BATCH_REPLY/PUSH inside batch");
      if (off + total > body.length) throw protoErr("BATCH_REPLY sub-frames do not tile body");
      if (next >= totalSlots) throw protoErr("more batch reply slots than sub-ops");
      const len = off + total - p;
      if (subs) {
        const sub = subs[next++];
        if (!sub.settled) {
          sub.settled = true;
          if (type === REPLY.ERROR)
            sub.reject(parseErrorBody(copyRange(body, p, len), null));
          else {
            try { sub.resolve(convertFast(sub.expect, type, body, p, len, decode)); }
            catch (e) { sub.reject(e); this.#onDead(e); }
          }
        }
      } else {
        const i = slots ? slots[next++] : next++;
        if (type === REPLY.ERROR)
          results[i] = { ok: false, error: parseErrorBody(copyRange(body, p, len), null) };
        else {
          try { results[i] = { ok: true, value: convertFast(en.expectCodes[i], type, body, p, len, decode) }; }
          catch (e) { results[i] = { ok: false, error: e }; }
        }
      }
      off += total;
    }
    en.next = next;
    en.batchExt = frame.ext;
  }
  #settleBatch(en) {
    if (en.timer) clearTimeout(en.timer);
    if (en.settled) return; en.settled = true;
    this.lastMeta = en.batchExt;
    const totalSlots = en.auto ? en.autoTo : (en.slots ? en.slots.length : en.results.length);
    if (en.next !== totalSlots) {
      const e = protoErr(`batch reply slots ${en.next - (en.autoFrom ?? 0)} != sub-ops ${totalSlots - (en.autoFrom ?? 0)}`);
      if (en.auto) {
        for (let i = en.next; i < en.autoTo; i++)
          if (!en.auto[i].settled) { en.auto[i].settled = true; en.auto[i].reject(e); }
      } else en.reject(e);
      this.#onDead(protoErr("batch slot count mismatch"));
      return;
    }
    if (!en.auto)
      en.resolve(en.meta ? { value: en.results, ext: en.batchExt } : en.results);
  }
  #pushCache = null; // {channel, chanBytes, epochLo/Hi, seqLo/Hi, handlers}
  #onPush(buf, bodyOff, bodyLen) {
    try {
      const end = bodyOff + bodyLen;
      if (bodyLen < 2) throw protoErr("truncated PUSH");
      const clen = buf[bodyOff] | buf[bodyOff + 1] << 8;
      if (2 + clen + 2 > bodyLen) throw protoErr("PUSH field overruns body");
      let p = bodyOff + 2 + clen;
      const plen = buf[p] | buf[p + 1] << 8; p += 2;
      if (p + plen + 16 > end) throw protoErr("truncated PUSH");
      const seqOff = p + plen;
      const seqLo = readU32(buf, seqOff), seqHi = readU32(buf, seqOff + 4);
      const epochLo = readU32(buf, seqOff + 8), epochHi = readU32(buf, seqOff + 12);
      const cache = this.#pushCache;
      // Fast lane: same channel bytes, no pattern, same epoch.
      // Manual byte compare: Buffer.compare measured ~17x slower
      // than the loop on Node for short channel names.
      if (cache && plen === 0 && clen === cache.chanBytes.length &&
          epochLo === cache.epochLo && epochHi === cache.epochHi) {
        let same = true;
        const cb = cache.chanBytes, a = bodyOff + 2;
        for (let i = 0; i < clen; i++) if (buf[a + i] !== cb[i]) { same = false; break; }
        if (same) {
          const prevLo = cache.seqLo, prevHi = cache.seqHi;
          const gap = !(seqLo === ((prevLo + 1) >>> 0) &&
            seqHi === (prevHi + (prevLo === 0xffffffff ? 1 : 0)) >>> 0);
          cache.seqLo = seqLo; cache.seqHi = seqHi;
          const msg = new PushMsg(buf, seqOff, end, cache.channel, null, this.#decode, gap);
          if (gap) this.#opts.onGap?.(msg);
          if (cache.handlers.length) for (let i = 0; i < cache.handlers.length; i++) cache.handlers[i](msg);
          else this.#opts.onPush?.(msg);
          return;
        }
      }
      const channel = buf.toString("utf8", bodyOff + 2, bodyOff + 2 + clen);
      const pattern = plen ? buf.toString("utf8", p, p + plen) : null;
      const seenKey = `${epochHi}:${epochLo}:${channel}`;
      this.#seqSeen ??= new Map();
      const prev = this.#seqSeen.get(seenKey); // seq as Number (exact < 2^53)
      const seqNum = seqHi * 4294967296 + seqLo;
      this.#seqSeen.set(seenKey, seqNum);
      const gap = prev !== undefined && seqNum !== prev + 1;
      const msg = new PushMsg(buf, seqOff, end, channel, pattern, this.#decode, gap);
      if (gap) this.#opts.onGap?.(msg);
      let delivered = false;
      const handlers = this.#subs?.get(channel);
      if (handlers) for (const h of handlers) { h(msg); delivered = true; }
      if (pattern) {
        const ph = this.#subs?.get("p:" + pattern);
        if (ph) for (const h of ph) { h(msg); delivered = true; }
      } else {
        if (cache) this.#seqSeen.set(`${cache.epochHi}:${cache.epochLo}:${cache.channel}`,
          cache.seqHi * 4294967296 + cache.seqLo);
        this.#pushCache = { channel,
          chanBytes: copyRange(buf, bodyOff + 2, clen),
          epochLo, epochHi, seqLo, seqHi,
          handlers: handlers ? [...handlers] : [] };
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
      try { return this.#fastOp(this.#hotFrame("get", key), EXP.value, false, "get"); }
      catch (e) { return Promise.reject(e); }
    }
    return this.#op({ name: "get", key, opts });
  }
  async getString(key, opts) { const v = await this.get(key, opts); return v == null ? null : v.toString(); }
  set(key, value, opts) {
    if (!opts && !this.#closed) {
      if (this.#hotSetFrame && this.#hotSetKey === key && this.#hotSetVal === value)
        return this.#fastOp(this.#hotSetFrame, EXP.ok, true, "set");
      try { return this.#fastOp(this.#hotFrame("set", key, value), EXP.ok, true, "set"); }
      catch (e) { return Promise.reject(e); }
    }
    return this.#op({ name: "set", key, value, opts });
  }
  del(key, opts) {
    if (!opts && !this.#closed) {
      if (this.#hotDelFrame && this.#hotDelKey === key)
        return this.#fastOp(this.#hotDelFrame, EXP.int, true, "del");
      try { return this.#fastOp(this.#hotFrame("del", key), EXP.int, true, "del"); }
      catch (e) { return Promise.reject(e); }
    }
    return this.#op({ name: "del", key, opts });
  }
  incr(key, opts) {
    if (!opts && !this.#closed) {
      if (this.#hotIncrFrame && this.#hotIncrKey === key)
        return this.#fastOp(this.#hotIncrFrame, EXP.int, true, "incr");
      try { return this.#fastOp(this.#hotFrame("incr", key), EXP.int, true, "incr"); }
      catch (e) { return Promise.reject(e); }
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
      for (const item of page.items) out.push(item);
      cursor = page.nextCursor; } while (cursor !== 0n);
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
      try { return this.#fastOp(this.#hotFrame("publish", channel, undefined, message), EXP.int, true, "publish"); }
      catch (e) { return Promise.reject(e); }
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
    const n = list.length;
    const frames = new Array(n);
    const expectCodes = new Uint8Array(n);
    let framesLen = 0, mutation = false, quietCount = 0;
    for (let i = 0; i < n; i++) {
      const d = list[i];
      expectCodes[i] = EXP[EXPECT[d.name] ?? "any"];
      if (WRITE_OPS.has(d.name) || d.name === "publish") mutation = true;
      if (d.opts?.quiet) quietCount++;
      // Plain hot descriptors reuse the prepared-frame cache:
      // an array-form pipeline repeated per call otherwise
      // re-encodes every frame on every call (BatchV2 plans are
      // version-cached, array plans cannot be).
      if (!d.opts && (d.name === "get" || d.name === "set" || d.name === "del" ||
          d.name === "incr" || d.name === "publish")) {
        frames[i] = this.#hotFrame(d.name, d.name === "publish" ? d.channel : d.key,
          d.value, d.message);
      } else {
        featureGate(d, this.hello.features);
        if (batchOpts && NO_AUTO.has(d.name) && d.name !== "cancel")
          throw localErr(`${d.name} illegal inside BATCH (spec 9A)`);
        frames[i] = encodeOp(d, this.#lim);
      }
      framesLen += frames[i].length;
    }
    let payload;
    if (batchOpts) {
      const ext = buildExt(batchOpts);
      const headLen = 8 + (batchOpts.id != null ? 4 : 0);
      payload = Buffer.allocUnsafe(headLen + (ext ? ext.length : 0) + framesLen);
      payload[0] = OP.BATCH;
      payload[1] = FLAG.BATCH | (batchOpts.id != null ? FLAG.HAS_ID : 0) | (ext ? FLAG.HAS_EXT : 0);
      writeU16(payload, 2, 0);
      writeU32(payload, 4, (ext ? ext.length : 0) + framesLen);
      let p = 8;
      if (batchOpts.id != null) { writeU32(payload, p, batchOpts.id); p += 4; }
      if (ext) { ext.copy(payload, p); p += ext.length; }
      for (const f of frames) { f.copy(payload, p); p += f.length; }
    } else {
      payload = n === 1 ? frames[0] : joinParts(frames, framesLen);
    }
    // Slot map and quiet mask exist only when quiet ops do:
    // building both unconditionally allocated two arrays per
    // plan that the no-quiet common case threw away.
    let slots = null, quietMask = null;
    if (quietCount) {
      slots = new Int32Array(n - quietCount);
      quietMask = new Uint8Array(n);
      let si = 0;
      for (let i = 0; i < n; i++) {
        if (list[i].opts?.quiet) quietMask[i] = 1;
        else slots[si++] = i;
      }
    }
    const plan = { version: isBatch ? ops.version : -1, payload,
      slots, replyCount: n - quietCount, expectCodes,
      quietMask, mutation, n };
    if (isBatch && (!batchOpts || (!batchOpts.id && !batchOpts.durability &&
        !batchOpts.deadlineMs && !batchOpts.idempotencyKey && !batchOpts.traceId)))
      ops[cacheKey] = plan;
    return plan;
  }

  /** Pipeline: N frames, one write, per-op results. Nothing sent if any op invalid. */
  pipeline(ops, opts) {
    if (this.#closed) return this.#ensure().then(() => this.pipeline(ops, opts));
    let plan;
    try { plan = this.#plan(ops, null); } catch (e) { return Promise.reject(e); }
    const results = makeResults(plan);
    if (!plan.replyCount) { // all quiet: flush and resolve
      return new Promise((resolve, reject) => {
        const en = makeEntry(plan.payload, () => resolve(results), reject, EXP.ok, "pipeline", true);
        en.quiet = true;
        this.#pushOut(en);
      });
    }
    return new Promise((resolve, reject) => {
      const en = makeEntry(plan.payload, resolve, reject, 0, "pipeline", plan.mutation);
      en.results = results; en.slots = plan.slots; en.expectCodes = plan.expectCodes;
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
    const results = makeResults(plan);
    return new Promise((resolve, reject) => {
      const en = makeEntry(plan.payload, resolve, reject, 0, "batch", plan.mutation);
      en.meta = !!opts.meta; en.batch = true;
      en.results = results; en.slots = plan.slots; en.expectCodes = plan.expectCodes;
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
    // Queue only once an async iterator exists (or when there is no
    // handler): queueing every message for a handler-only subscriber
    // is an unbounded leak and per-push array work. An iterator
    // created later receives messages from its creation onward.
    const queue = []; let qHead = 0, waiter = null, done = false, iterStarted = false;
    const handler = (msg) => {
      onMessage?.(msg);
      if (waiter) { const w = waiter; waiter = null; w({ value: msg, done: false }); }
      else if (iterStarted || !onMessage) queue.push(msg);
    };
    this.#subs ??= new Map();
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
        self.#subs?.get(key)?.delete(handler);
        if (self.#subs?.get(key)?.size === 0) {
          self.#subs.delete(key);
          if (!self.closed) await self.#op({ name: "unsubscribe", channel: pattern ? undefined : channel }).catch(() => {});
        }
      },
      [Symbol.asyncIterator]() {
        iterStarted = true;
        return { next: () => {
          if (qHead < queue.length) {
            const value = queue[qHead];
            queue[qHead++] = undefined; // drop the delivered ref
            if (qHead === queue.length) { queue.length = 0; qHead = 0; }
            return Promise.resolve({ value, done: false });
          }
          return done ? Promise.resolve({ value: undefined, done: true })
            : new Promise((r) => { waiter = r; });
        } };
      },
    };
  }
  pSubscribe(pattern, onMessage) { return this.subscribe(pattern, onMessage, { pattern: true }); }
  async unsubscribe(channel) {
    this.#pushCache = null;
    if (channel) this.#subs?.delete(channel); else this.#subs?.clear();
    return this.#op({ name: "unsubscribe", channel });
  }
}

export class PoolV2 {
  #opts; #size; #clients = []; #waiters = []; #closed = false; #rr = 0;
  #queue = []; #queueSpare = null; #queueQueued = false; #autoBatch; #burstClient = null;
  constructor(opts = {}) {
    this.#opts = opts; this.#size = opts.size ?? 8;
    this.#autoBatch = opts.autoBatch !== false;
  }
  static async create(opts = {}) {
    const p = new PoolV2(opts);
    if (opts.prewarm !== false)
      p.#clients = await Promise.all(Array.from({ length: p.#size }, () => ClientV2.connect(opts)));
    return p;
  }
  get size() { return this.#size; }
  get idle() {
    let n = 0;
    for (const c of this.#clients) if (!c.closed && c.pendingCount === 0) n++;
    return n;
  }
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
  // Hot pool ops auto-batch: same-tick ops collect for one
  // microtask, then dispatch as ONE collector (BATCH envelope at
  // >=16) on ONE connection, rotating connections per burst. 64
  // concurrent workers become one server batch instead of 64
  // writes spread over 8 connections — the multiplex win. A lone
  // op dispatches alone (one microtask of latency, no envelope).
  // opts, autoBatch:false, or no live client: direct round-robin.
  #submit(name, key, value, message, opts) {
    if (opts || !this.#autoBatch || this.#closed || !this.#clients.length) {
      const c = this._pick();
      if (!c) return this.do((x) => name === "publish" ? x.publish(key, message, opts)
        : name === "set" ? x.set(key, value, opts) : x[name](key, opts));
      return name === "publish" ? c.publish(key, message, opts)
        : name === "set" ? c.set(key, value, opts) : c[name](key, opts);
    }
    return new Promise((resolve, reject) => {
      // Flat stride-6 queue: one array, no per-op item object.
      this.#queue.push(name, key, value, message, resolve, reject);
      if (!this.#queueQueued) {
        this.#queueQueued = true;
        queueMicrotask(() => { this.#queueQueued = false; this.#flushQueue(); });
      }
    });
  }
  #flushQueue() {
    const q = this.#queue;
    if (!q.length) return;
    // Recycle the flat queue array (bounded): a fresh array per
    // burst regrows through every doubling on the hot path.
    // _burst reads q synchronously into entry objects and never
    // retains it, so q can become the spare once dispatch ends.
    this.#queue = this.#queueSpare ?? [];
    this.#queueSpare = null;
    for (let i = 0; i < q.length; i += AUTO_BATCH_MAX * 6) {
      const from = i, to = Math.min(q.length, i + AUTO_BATCH_MAX * 6);
      // Sticky burst client while it is idle (one hot connection /
      // server worker beats rotating per burst); spread only when
      // the sticky client is busy with a previous burst.
      let c = this.#burstClient;
      if (!c || c.closed || c.pendingCount > 0) {
        c = null;
        for (const x of this.#clients)
          if (!x.closed && x.pendingCount === 0) { c = x; break; }
        c ??= this._pick();
        this.#burstClient = c;
      }
      if (c) c._burst(q, from, to);
      else for (let k = from; k < to; k += 6) {
        const name = q[k], key = q[k + 1], value = q[k + 2], message = q[k + 3];
        this.do((x) => name === "publish" ? x.publish(key, message)
          : name === "set" ? x.set(key, value) : x[name](key))
          .then(q[k + 4], q[k + 5]);
      }
    }
    if (q.length <= 4096) { q.length = 0; this.#queueSpare = q; }
  }
  get(key, opts) { return this.#submit("get", key, undefined, undefined, opts); }
  set(key, value, opts) { return this.#submit("set", key, value, undefined, opts); }
  del(key, opts) { return this.#submit("del", key, undefined, undefined, opts); }
  incr(key, opts) { return this.#submit("incr", key, undefined, undefined, opts); }
  publish(channel, message, opts) { return this.#submit("publish", channel, undefined, message, opts); }
  pipeline(ops, opts) { const c = this._pick(); return c ? c.pipeline(ops, opts) : this.do((x) => x.pipeline(ops, opts)); }
  batch(ops, opts) { const c = this._pick(); return c ? c.batch(ops, opts) : this.do((x) => x.batch(ops, opts)); }
  async acquire() { return this.#least(); }
  release() { /* connections are shared FIFO; release is a no-op */ }
  async close() {
    this.#closed = true;
    if (this.#queue.length) { // reject queued ops before closing
      const q = this.#queue; this.#queue = [];
      const e = new BeatV2Error("closed", "beat v2: pool closed");
      for (let i = 5; i < q.length; i += 6) q[i](e);
    }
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
