// BEAT Protocol v2.2.1 client for Node >= 18 and Bun. Zero dependencies.
// Spec: beat-protocol-design.md v2.2.1 (8-byte header, HELLO negotiation,
// BATCH/QUIET/PUSH, extension TLVs, durability L0-L3, structured errors).
//
// One SDK client: the binary protocol. (The server still serves the
// v1 line protocol for other clients; this SDK no longer ships it.)
//
// Safety contract (spec 9E/22): mutations are NEVER auto-retried. An IO
// failure or timeout after the frame was flushed surfaces
// executionState="MAYBE_COMMITTED" (maybeCommitted=true); before flush it
// is "NOT_EXECUTED". Reconnect redials + HELLO + resubscribes only; it
// never replays writes. BATCH is an envelope, not a transaction (9A).
//
// Ownership and bounds (public contract): the caller owns every
// descriptor/BatchV2 and may mutate it between calls — cached plans
// are snapshot-compared field by field, never trusted by identity
// or version, so a mutation is always seen. Returned Buffers are
// caller-owned copies (never views into a receive chunk). In-flight
// work is bounded by maxPending slots (default 16384; pipeline,
// batch, and auto-batch sub-ops each count one slot) and by
// maxPendingBytes of admitted frame bytes (default 64MiB): excess calls
// reject immediately, kind "overloaded", code OVERLOADED,
// executionState NOT_EXECUTED, retryable — nothing is queued or
// sent. maxPending: 0 opts out explicitly. Subscription iterator
// queues are bounded by maxQueue (default 1024).
import net from "node:net";
import tls from "node:tls";
import { randomBytes } from "node:crypto";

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
  if (!Number.isInteger(opcode) || opcode < 0 || opcode > 255)
    throw localErr(`opcode ${opcode} out of range`, 2);
  const keyLen = key ? key.length : 0;
  if (keyLen > 0xffff) throw localErr(`key too long (${keyLen} > 65535)`, 10);
  if (id != null && (!Number.isInteger(id) || id < 0 || id > 0xffffffff))
    throw localErr(`id ${id} out of u32 range`);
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

// Element parse inlined into both collection parsers: the tuple
// return allocated one array per element on the gather (MGET)
// hot path. Offset variants let convertAt parse in place in the
// receive chunk instead of allocating a subarray view per reply.
function parseArrayAt(buf, off, len, decode, prefix = 0) {
  const end = off + len;
  if (len < prefix + 4) throw protoErr("truncated ARRAY");
  const count = readU32(buf, off + prefix);
  if (count > 40000) throw protoErr(`ARRAY count ${count} over cap`);
  const out = new Array(count); let p = off + prefix + 4;
  for (let i = 0; i < count; i++) {
    if (p + 5 > end) throw protoErr("truncated collection element");
    const tag = buf[p], elen = readU32(buf, p + 1); p += 5;
    if (p + elen > end) throw protoErr("collection element overruns body");
    if (tag === 1) out[i] = decode ? buf.toString("utf8", p, p + elen) : copyRange(buf, p, elen);
    else if (tag === 0) { if (elen !== 0) throw protoErr("NULL element with len != 0"); out[i] = null; }
    else if (tag === 2) { if (elen !== 8) throw protoErr("INT element len != 8"); out[i] = fastInt(buf, p); }
    else if (tag === 3) { if (elen !== 1 || buf[p] > 1) throw protoErr("bad BOOL element"); out[i] = buf[p] === 1; }
    else throw protoErr(`unknown element tag ${tag}`);
    p += elen;
  }
  if (p !== end) throw protoErr("ARRAY body does not tile");
  return out;
}
export function parseArrayBody(body, decode = false, prefix = 0) {
  return parseArrayAt(body, 0, body.length, decode, prefix);
}
function parseMapAt(buf, off, len, decode) {
  const end = off + len;
  if (len < 4) throw protoErr("truncated MAP");
  const count = readU32(buf, off);
  if (count > 40000) throw protoErr(`MAP count ${count} over cap`);
  const out = new Map(); let p = off + 4;
  for (let i = 0; i < count; i++) {
    if (p + 2 > end) throw protoErr("truncated MAP key");
    const klen = readU16(buf, p); p += 2;
    if (p + klen > end) throw protoErr("MAP key overruns body");
    const k = buf.toString("utf8", p, p + klen); p += klen;
    if (out.has(k)) throw protoErr("duplicate MAP key");
    if (p + 5 > end) throw protoErr("truncated collection element");
    const tag = buf[p], elen = readU32(buf, p + 1); p += 5;
    if (p + elen > end) throw protoErr("collection element overruns body");
    let v;
    if (tag === 1) v = decode ? buf.toString("utf8", p, p + elen) : copyRange(buf, p, elen);
    else if (tag === 0) { if (elen !== 0) throw protoErr("NULL element with len != 0"); v = null; }
    else if (tag === 2) { if (elen !== 8) throw protoErr("INT element len != 8"); v = fastInt(buf, p); }
    else if (tag === 3) { if (elen !== 1 || buf[p] > 1) throw protoErr("bad BOOL element"); v = buf[p] === 1; }
    else throw protoErr(`unknown element tag ${tag}`);
    out.set(k, v); p += elen;
  }
  if (p !== end) throw protoErr("MAP body does not tile");
  return out;
}
export function parseMapBody(body, decode = false) {
  return parseMapAt(body, 0, body.length, decode);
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
  let cursor;
  try { cursor = BigInt(d.cursor ?? 0); }
  catch { throw localErr("cursor must be a u64 integer"); }
  if (cursor < 0n || cursor > 0xffffffffffffffffn)
    throw localErr("cursor must be a u64 integer");
  const b = Buffer.allocUnsafe(12);
  b.writeBigUInt64LE(cursor); writeU32(b, 8, count); return b;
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
      key = keyOf(lim, d.key);
      args = u16len(keyOf(lim, d.member, "member", true), "member"); break;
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
      const m = keyOf(lim, d.member, "member", true);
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
      const t = d.targetId ?? 0;
      if (!Number.isInteger(t) || t < 0 || t > 0xffffffff)
        throw localErr(`targetId ${t} out of u32 range`);
      args = Buffer.allocUnsafe(4); writeU32(args, 0, t); break;
    }
    case "hset": {
      key = keyOf(lim, d.key);
      const f = keyOf(lim, d.field, "field", true), v = valueOf(lim, d.value);
      args = Buffer.allocUnsafe(2 + f.length + v.length);
      v.copy(args, putU16Len(args, 0, f, "field"));
      break;
    }
    case "hget": case "hdel":
      key = keyOf(lim, d.key);
      args = u16len(keyOf(lim, d.field, "field", true), "field"); break;
    case "hincrby": {
      key = keyOf(lim, d.key);
      const f = keyOf(lim, d.field, "field", true), delta = i64buf(d.delta, "delta");
      args = Buffer.allocUnsafe(2 + f.length + 8);
      delta.copy(args, putU16Len(args, 0, f, "field"));
      break;
    }
    case "mget": {
      if (!Array.isArray(d.keys)) throw localErr("mget keys must be an array");
      const keys = d.keys;
      if (!keys.length || keys.length > 10000) throw localErr("mget count must be 1..10000");
      // Validate every key before allocating: a bad key late in the
      // list must not leave a half-written frame behind (it is
      // discarded either way, but sizing needs the byte lengths).
      // All-string keys (the gather shape) write straight into
      // the args buffer: no per-key Buffer.from + copy. Byte
      // lengths are measured once and reused for sizing+checks.
      let allStr = true;
      for (let i = 0; i < keys.length; i++)
        if (typeof keys[i] !== "string") { allStr = false; break; }
      if (allStr) {
        const lens = new Array(keys.length);
        let total = 4;
        for (let i = 0; i < keys.length; i++) {
          const kb = Buffer.byteLength(keys[i]);
          if (kb === 0) throw localErr("key must not be empty");
          if (kb > lim.maxKey) throw localErr(`key ${kb} > max_key ${lim.maxKey}`, 10);
          if (kb > 0xffff) throw localErr(`key too long (${kb} > 65535)`, 10);
          lens[i] = kb; total += 2 + kb;
        }
        args = Buffer.allocUnsafe(total);
        writeU32(args, 0, keys.length);
        let p = 4;
        for (let i = 0; i < keys.length; i++) {
          writeU16(args, p, lens[i]); p += 2;
          if (lens[i]) args.write(keys[i], p);
          p += lens[i];
        }
        break;
      }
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
      if (!Array.isArray(d.pairs)) throw localErr("mset pairs must be an array");
      const pairs = d.pairs;
      if (!pairs.length || pairs.length > 10000) throw localErr("mset count must be 1..10000");
      let allStr = true;
      for (let i = 0; i < pairs.length; i++)
        if (typeof pairs[i]?.[0] !== "string" || typeof pairs[i]?.[1] !== "string") { allStr = false; break; }
      if (allStr) {
        const lens = new Array(pairs.length * 2);
        let total = 4;
        for (let i = 0; i < pairs.length; i++) {
          const kb = Buffer.byteLength(pairs[i][0]), vb = Buffer.byteLength(pairs[i][1]);
          if (kb === 0) throw localErr("key must not be empty");
          if (kb > lim.maxKey) throw localErr(`key ${kb} > max_key ${lim.maxKey}`, 10);
          if (kb > 0xffff) throw localErr(`key too long (${kb} > 65535)`, 10);
          if (vb > lim.maxValueToServer)
            throw localErr(`value ${vb} > max_value ${lim.maxValueToServer}`, 10);
          lens[i * 2] = kb; lens[i * 2 + 1] = vb;
          total += 2 + kb + 4 + vb;
        }
        args = Buffer.allocUnsafe(total);
        writeU32(args, 0, pairs.length);
        let p = 4;
        for (let i = 0; i < pairs.length; i++) {
          writeU16(args, p, lens[i * 2]); p += 2;
          if (lens[i * 2]) args.write(pairs[i][0], p);
          p += lens[i * 2];
          writeU32(args, p, lens[i * 2 + 1]); p += 4;
          if (lens[i * 2 + 1]) args.write(pairs[i][1], p);
          p += lens[i * 2 + 1];
        }
        break;
      }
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
  clear() {
    // Same burst-capacity release as pop(): teardown after a
    // burst must not pin a multi-thousand-slot array per client.
    if (this.buf.length > 256) this.buf = new Array(64);
    else this.buf.fill(undefined);
    this.mask = this.buf.length - 1;
    this.head = this.tail = this.count = 0;
  }
}

// One entry shape for every pending thing (single op, pipeline,
// batch, auto-batch collector) so V8/JSC keep one hidden class.
// Allocating the literal measured cheaper than pooling/recycling.
function makeEntry(frame, resolve, reject, expect, name, mutation) {
  return { frame, resolve, reject, quiet: false, mutation, expect, name,
    written: false, settled: false, timer: null, meta: false,
    batch: false, batchExt: null, results: null, slots: null,
    expectCodes: null, next: 0, id: null, fast: false, auto: null,
    cleanup: null, deadline: 0, held: 0, heldBytes: 0 };
}
const overloadedErr = (max) => new BeatV2Error("overloaded",
  `beat v2: maxPending ${max} reached; call rejected, nothing sent (retry after in-flight work settles, or raise maxPending)`,
  { code: 11, executionState: "NOT_EXECUTED", retryable: true });
const overloadedBytesErr = (max) => new BeatV2Error("overloaded",
  `beat v2: maxPendingBytes ${max} reached; call rejected, nothing sent (retry after in-flight work settles, or raise maxPendingBytes)`,
  { code: 11, executionState: "NOT_EXECUTED", retryable: true });
// Slim sub-entry for hot ops (auto-batch/burst members): no
// timer/meta/id/results state exists to preserve. Readers treat
// the absent fields as falsy; `written` is present from birth so
// flush marking it causes no hidden-class transition.
function slimEntry(frame, resolve, reject, expect, mutation) {
  return { frame, resolve, reject, expect, mutation,
    written: false, settled: false, fast: true, cleanup: null, deadline: 0,
    held: 0, heldBytes: 0 };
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
      return parseArrayAt(buf, off, len, decode);
    case 6:
      if (type !== 6) throw protoErr(`expected MAP, got type ${type}`);
      return parseMapAt(buf, off, len, decode);
    case 7: {
      if (type !== 5 || len < 8) throw protoErr("expected ARRAY with cursor prefix");
      return { items: parseArrayAt(buf, off, len, decode, 8),
        nextCursor: buf.readBigUInt64LE(off) };
    }
    default:
      if (type === 0) return undefined;
      if (type === 1) return decode ? buf.toString("utf8", off, off + len) : copyRange(buf, off, len);
      if (type === 4) return null;
      if (type === 2) {
        if (len !== 8) throw protoErr(`expected INT(8), got len ${len}`);
        return fastInt(buf, off);
      }
      if (type === 3) {
        if (len !== 1 || buf[off] > 1) throw protoErr("expected BOOL(1)");
        return buf[off] === 1;
      }
      if (type === 5) return parseArrayAt(buf, off, len, decode);
      if (type === 6) return parseMapAt(buf, off, len, decode);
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


// BatchV2 plan snapshot: the fields that determine each op's frame,
// copied at plan time (Buffers/arrays deep-copied) so any later
// caller mutation — descriptor field, nested keys/pairs, opts, or
// Buffer contents — is detected by compare before a cached plan is
// replayed. Only frame-relevant fields per op name are snapshotted:
// the compare stays a short flat walk on the batch hot path.
const SNAP_FIELDS = {
  ping: ["payload"], get: ["key"], del: ["key"], incr: ["key"],
  card: ["key"], ttl: ["key"], hgetall: ["key"], hlen: ["key"],
  set: ["key", "value"], incrby: ["key", "delta", "value"],
  decrby: ["key", "delta", "value"], setctr: ["key", "delta", "value"],
  addset: ["key", "member"], delset: ["key", "member"], hasset: ["key", "member"],
  members: ["key", "cursor", "count"], scan: ["key", "cursor", "count"],
  expire: ["key", "ttlMs"], setex: ["key", "ttlMs", "value"],
  addsetex: ["key", "ttlMs", "member"], publish: ["channel", "message"],
  subscribe: ["channel"], psubscribe: ["pattern"], unsubscribe: ["channel"],
  channels: ["pattern"], stats: [], quit: [], auth: ["token"],
  cancel: ["targetId"], hset: ["key", "field", "value"],
  hget: ["key", "field"], hdel: ["key", "field"],
  hincrby: ["key", "field", "delta"], mget: ["keys"], mset: ["pairs"],
};
function snapVal(v) {
  if (Buffer.isBuffer(v)) return copyRange(v, 0, v.length);
  if (v instanceof Uint8Array) return Buffer.from(v);
  if (Array.isArray(v)) return v.map(snapVal);
  return v;
}
function snapEqual(a, b) {
  if (a === b) return true;
  if (Buffer.isBuffer(a))
    return (Buffer.isBuffer(b) || b instanceof Uint8Array) &&
      a.length === b.length && a.equals(b);
  if (Array.isArray(a)) {
    if (!Array.isArray(b) || a.length !== b.length) return false;
    for (let i = 0; i < a.length; i++) if (!snapEqual(a[i], b[i])) return false;
    return true;
  }
  return false;
}
function snapOpts(o) {
  if (!o) return null;
  const keys = Object.keys(o);
  if (!keys.length) return null;
  const out = new Array(keys.length * 2);
  for (let i = 0; i < keys.length; i++) {
    out[i * 2] = keys[i];
    out[i * 2 + 1] = snapVal(o[keys[i]]);
  }
  return out;
}
function snapshotOps(list) {
  const out = [];
  for (const d of list) {
    out.push(d.name);
    const fields = SNAP_FIELDS[d.name] ?? [];
    for (const f of fields) out.push(snapVal(d[f]));
    out.push(snapOpts(d.opts));
  }
  return out;
}
function snapshotMatches(snap, list) {
  let i = 0;
  for (let n = 0; n < list.length; n++) {
    const d = list[n];
    if (snap[i++] !== d.name) return false;
    const fields = SNAP_FIELDS[d.name] ?? [];
    for (const f of fields) {
      const sv = snap[i++];
      if (sv !== d[f] && !snapEqual(sv, d[f])) return false;
    }
    const so = snap[i++];
    if (so === null && !d.opts) continue;
    const co = snapOpts(d.opts);
    if (so === null || co === null) { if (so !== co) return false; }
    else {
      if (so.length !== co.length) return false;
      for (let j = 0; j < so.length; j++)
        if (!snapEqual(so[j], co[j])) return false;
    }
  }
  return i === snap.length;
}

/** Reusable batch/pipeline builder. BATCH is not a transaction (spec 9A).
 * Caller-owned and freely mutable, including ops[i] fields, nested
 * keys/pairs arrays, opts, and Buffer contents: cached plans are
 * snapshot-compared against the current descriptors on every call,
 * so no mutation can replay a stale plan. version bumps on
 * add/reset as a change hint; it is never trusted alone. */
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
  members(key, opts) {
    const { cursor, count, ...opOpts } = opts ?? {};
    return this.add({ name: "members", key, cursor, count,
      opts: Object.keys(opOpts).length ? opOpts : undefined });
  }
  addSetEx(key, ttlMs, member, opts) { return this.add({ name: "addsetex", key, ttlMs, member, opts }); }
  hDel(key, field, opts) { return this.add({ name: "hdel", key, field, opts }); }
  hGetAll(key, opts) { return this.add({ name: "hgetall", key, opts }); }
  hLen(key, opts) { return this.add({ name: "hlen", key, opts }); }
  hIncrBy(key, field, delta, opts) { return this.add({ name: "hincrby", key, field, delta, opts }); }
  scan(prefix, opts) {
    const { cursor, count, ...opOpts } = opts ?? {};
    return this.add({ name: "scan", key: prefix ?? "", cursor, count,
      opts: Object.keys(opOpts).length ? opOpts : undefined });
  }
  channels(pattern, opts) { return this.add({ name: "channels", pattern, opts }); }
  stats(opts) { return this.add({ name: "stats", opts }); }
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
  if (o.addr) {
    const m = String(o.addr).match(/^\[(.+)\]:(\d+)$/); // [::1]:5555
    if (m) { host = m[1]; port = Number(m[2]); }
    else {
      const i = String(o.addr).lastIndexOf(":");
      if (i <= 0) throw localErr(`addr must be host:port, got ${JSON.stringify(o.addr)}`);
      host = String(o.addr).slice(0, i); port = Number(String(o.addr).slice(i + 1));
    }
  }
  if (typeof host !== "string" || !host ||
      !Number.isInteger(port) || port < 0 || port > 65535)
    throw localErr(`invalid host/port ${JSON.stringify(host)}:${port}`);
  const timeoutMs = o.timeoutMs ?? 0;
  const helloTimeoutMs = o.helloTimeoutMs ?? 1000;
  if (typeof timeoutMs !== "number" || Number.isNaN(timeoutMs) || timeoutMs < 0)
    throw localErr("timeoutMs must be a number >= 0");
  if (typeof helloTimeoutMs !== "number" || Number.isNaN(helloTimeoutMs) || helloTimeoutMs < 0)
    throw localErr("helloTimeoutMs must be a number >= 0");
  if (o.decode !== undefined && o.decode !== "buffer" && o.decode !== "utf8")
    throw localErr(`decode must be "buffer" or "utf8", got ${JSON.stringify(o.decode)}`);
  const maxPending = o.maxPending ?? 16384;
  if (!Number.isInteger(maxPending) || maxPending < 0)
    throw localErr("maxPending must be an integer >= 0 (0 = unlimited)");
  const maxQueue = o.maxQueue ?? 1024;
  if (!Number.isInteger(maxQueue) || maxQueue < 0)
    throw localErr("maxQueue must be an integer >= 0 (0 = unlimited)");
  const maxPendingBytes = o.maxPendingBytes ?? 64 * 1024 * 1024;
  if (!Number.isInteger(maxPendingBytes) || maxPendingBytes < 0)
    throw localErr("maxPendingBytes must be an integer >= 0 (0 = unlimited)");
  return { host, port, timeoutMs, helloTimeoutMs,
    tls: o.tls ?? null, localAddress: o.localAddress, decode: o.decode ?? "buffer",
    featuresRequired: o.featuresRequired ?? 0, clientId: o.clientId ?? null,
    clientName: o.clientName ?? null, authToken: o.authToken ?? null,
    allowInsecureAuth: !!o.allowInsecureAuth, authAlways: !!o.authAlways,
    autoReconnect: !!o.autoReconnect, autoBatch: o.autoBatch !== false,
    maxPending, maxQueue, maxPendingBytes,
    signal: o.signal ?? null,
    onPush: o.onPush ?? null, onGap: o.onGap ?? null,
    onPushError: o.onPushError ?? null,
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
// high concurrency. 1024 matches the server's max_inflight_frames
// and halves envelope count vs 512 at concurrent-1024 (measured
// 0.80x -> 0.93x of competent batched raw, real server, median of
// 5 interleaved reps); the negotiated maxBatchOps/maxFrameBody
// still gate every envelope.
const AUTO_BATCH_MAX = 1024;
const NO_AUTO = new Set(["hello", "quit", "subscribe", "psubscribe",
  "unsubscribe", "auth", "batch", "cancel"]);

export class ClientV2 {
  #opts; #sock = null; #buf = null; #pending = null; // Ring, lazy
  #parts = null; #partsLen = 0; // large partial frame: chunks held, joined once
  #outbox = null; #flushQueued = false; #closed = true; #everConnected = false;
  // Prepared-frame cache: last key/value per hot op (bench + app loops
  // repeat the same op; a hit skips encode entirely).
  #hotGetKey; #hotGetFrame; #hotSetKey; #hotSetVal; #hotSetFrame;
  #hotIncrKey; #hotIncrFrame; #hotPubCh; #hotPubMsg; #hotPubFrame;
  #hotDelKey; #hotDelFrame;
  #hotMGetKeys = null; #hotMGetFrame = null; // snapshot-compared gather cache
  #tmplFrame = null; #tmplN = 0; #tmplBatch = false; #tmplBuf = null;
  // Single-flight fast path: sole in-flight op on an idle connection
  // uses fields, not an entry object.
  #sResolve = null; #sReject = null; #sExpect = 0; #sMutation = false;
  #sTimer = null; #sName = "";
  #subs = null; // Map channel -> Set<handler>, lazy; pattern keyed "p:"+pattern
  #sharedTimer = null; #sharedAt = 0; // one deadline timer for slim/collector ops
  #dialing = null; #closePromise = null; // concurrent dial/close share one flight
  #quietPending = null; // Set of flushed quiet entries awaiting write callback
  #pendingSlots = 0; // admitted in-flight slots vs opts.maxPending
  #pendingBytes = 0; // admitted frame bytes vs opts.maxPendingBytes
  #sBytes = 0; // single-flight frame bytes
  #seqSeen = null; #nextId = 1;
  hello = null; protocolVersion = 2; lastMeta = null;

  constructor(opts) { this.#opts = normalizeOpts(opts); }
  get closed() { return this.#closed; }
  get addr() { return `${this.#opts.host}:${this.#opts.port}`; }
  /** In-flight op slots admitted against maxPending: pipeline,
   * batch, and auto-batch sub-ops each count one (0 when idle). */
  get pendingCount() { return this.#pendingSlots; }
  /** Admitted in-flight frame bytes vs maxPendingBytes (0 idle). */
  get pendingBytes() { return this.#pendingBytes; }
  // Admission is the backpressure gate: reserve n slots or reject
  // before anything is queued or written. Release is idempotent
  // per holder (held zeroed) so settle/teardown races cannot
  // double-release and silently raise the effective cap.
  #admit(n, bytes = 0) {
    const max = this.#opts.maxPending;
    if (max > 0 && this.#pendingSlots + n > max) return false;
    const maxB = this.#opts.maxPendingBytes;
    if (maxB > 0 && this.#pendingBytes + bytes > maxB) return false;
    this.#pendingSlots += n;
    this.#pendingBytes += bytes;
    return true;
  }
  #admitErr(n, bytes = 0) {
    // Which cap rejected, for an honest error message.
    const max = this.#opts.maxPending;
    return max > 0 && this.#pendingSlots + n > max
      ? overloadedErr(max) : overloadedBytesErr(this.#opts.maxPendingBytes);
  }
  #wouldExceed(n, bytes = 0) {
    const max = this.#opts.maxPending;
    if (max > 0 && this.#pendingSlots + n > max) return true;
    const maxB = this.#opts.maxPendingBytes;
    return maxB > 0 && this.#pendingBytes + bytes > maxB;
  }
  #release(en) {
    if (en?.held) {
      this.#pendingSlots -= en.held; en.held = 0;
      this.#pendingBytes -= en.heldBytes; en.heldBytes = 0;
    }
  }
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
    if (this.#dialing) return this.#dialing; // concurrent dials share
    this.#dialing = this.#dialOnce().finally(() => { this.#dialing = null; });
    return this.#dialing;
  }
  #dialOnce() {
    const o = this.#opts;
    // Negotiated limits may differ on the new connection: prepared
    // frames cached against the old limits must not be replayed.
    this.#hotGetKey = this.#hotGetFrame = undefined;
    this.#hotSetKey = this.#hotSetVal = this.#hotSetFrame = undefined;
    this.#hotIncrKey = this.#hotIncrFrame = undefined;
    this.#hotDelKey = this.#hotDelFrame = undefined;
    this.#hotPubCh = this.#hotPubMsg = this.#hotPubFrame = undefined;
    this.#hotMGetKeys = this.#hotMGetFrame = null;
    this.#tmplFrame = this.#tmplBuf = null; this.#tmplN = 0;
    this.#pushCache = null;
    return new Promise((resolve, reject) => {
      if (o.signal?.aborted)
        return reject(new BeatV2Error("canceled", "beat v2: aborted before connect"));
      const sock = o.tls
        ? tls.connect({ host: o.host, port: o.port, localAddress: o.localAddress,
            servername: o.tls.servername ?? (net.isIP(o.host) ? undefined : o.host), ...o.tls })
        : net.connect({ host: o.host, port: o.port, localAddress: o.localAddress });
      sock.setNoDelay(true);
      this.#sock = sock; this.#buf = null; this.#parts = null; this.#partsLen = 0;
      this.#pending?.clear(); this.#outbox = null;
      let settled = false;
      const fail = (e) => {
        if (settled) return;
        settled = true;
        clearTimeout(dialTimer);
        o.signal?.removeEventListener("abort", onAbort);
        // Settle anything queued during the dial (auth/resubscribe)
        // and leave the client honestly closed, not half-open.
        this.#teardown(e);
        sock.destroy();
        reject(e);
      };
      const onAbort = () => fail(new BeatV2Error("canceled", "beat v2: aborted"));
      o.signal?.addEventListener("abort", onAbort, { once: true });
      const dialTimer = o.timeoutMs ? setTimeout(() =>
        fail(new BeatV2Error("timeout", "beat v2: connect timeout")), o.timeoutMs) : null;
      dialTimer?.unref?.();
      sock.on("error", (e) => {
        if (this.#sock !== sock) return; // stale socket from before reconnect
        if (!settled) fail(new BeatV2Error("io", `beat v2: ${e.message}`, { cause: e }));
        else this.#onDead(new BeatV2Error("io", `beat v2: ${e.message}`, { cause: e }));
      });
      sock.on("close", () => {
        if (this.#sock !== sock) return;
        if (!settled) fail(new BeatV2Error("closed", "beat v2: connection closed during connect"));
        else this.#onDead(new BeatV2Error("closed", "beat v2: connection closed"));
      });
      sock.once(o.tls ? "secureConnect" : "connect", async () => {
        clearTimeout(dialTimer);
        try {
          await this.#hello(sock);
          sock.on("data", (d) => { if (this.#sock === sock) this.#onData(d); });
          // #closed stays true until auth + resubscribe complete:
          // public ops wait in #ensure instead of racing ahead of
          // AUTH or missing pushes before resubscribe lands.
          // Internal ops go through #enqueue directly.
          if (o.authToken && (this.hello.authRequired || o.authAlways)) await this.#auth();
          for (const key of this.#subs?.keys() ?? []) {
            if (key.startsWith("p:"))
              await this.#enqueue({ name: "psubscribe", pattern: key.slice(2) });
            else await this.#enqueue({ name: "subscribe", channel: key });
          }
          this.#closed = false; this.#everConnected = true;
          settled = true;
          o.signal?.removeEventListener("abort", onAbort);
          resolve();
        } catch (e) { fail(e); }
      });
    });
  }

  #hello(sock) {
    const o = this.#opts;
    return new Promise((resolve, reject) => {
      let buf = Buffer.alloc(0);
      const timer = o.helloTimeoutMs > 0 ? setTimeout(() => done(new BeatV2Error("timeout",
        "beat v2: HELLO timeout (server may be v1-only)", { code: 4 })), o.helloTimeoutMs) : null;
      timer?.unref?.();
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
        if (timer) clearTimeout(timer); sock.off("data", onData); sock.off("close", onClose);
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
    await this.#enqueue({ name: "auth", token: this.#opts.authToken });
  }

  async reconnect() {
    if (this.#dialing) { await this.#dialing; return this; }
    this.#closePromise = null;
    const subs = this.#subs;
    this.#teardown(new BeatV2Error("closed", "beat v2: reconnecting"));
    this.#sock?.destroy(); this.#sock = null;
    this.#subs = subs; // #dial resubscribes
    await this.#dial();
    return this;
  }
  close() {
    if (this.#closePromise) return this.#closePromise;
    this.#closePromise = this.#closeOnce();
    return this.#closePromise;
  }
  async #closeOnce() {
    if (this.#dialing) await this.#dialing.catch(() => {});
    if (this.#closed) { this.#sock?.destroy(); this.#sock = null; return; }
    // Best-effort QUIT, bounded: close() must not hang forever on
    // a peer that never replies (v1 bounds this at 250ms).
    try {
      await Promise.race([
        this.#op({ name: "quit" }),
        new Promise((r) => setTimeout(r, 1000).unref?.()),
      ]);
    } catch { /* already gone */ }
    this.#teardown(new BeatV2Error("closed", "beat v2: client closed"));
    this.#sock?.destroy(); this.#sock = null;
  }
  #teardown(e) {
    this.#closed = true;
    if (this.#sResolve) {
      const reject = this.#sReject, mutation = this.#sMutation;
      this.#sResolve = this.#sReject = null;
      this.#pendingSlots--; // the single-flight slot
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
    if (this.#sharedTimer) { clearTimeout(this.#sharedTimer); this.#sharedTimer = null; this.#sharedAt = 0; }
    if (this.#quietPending) {
      for (const en of this.#quietPending) this.#failEntry(en, e);
      this.#quietPending = null;
    }
    this.#buf = null; this.#parts = null; this.#partsLen = 0;
    this.#pushCache = null;
    this.#pendingSlots = 0; this.#pendingBytes = 0; this.#sBytes = 0; // every holder above was settled here
  }
  #onDead(e) {
    if (this.#closed) return;
    this.#teardown(e);
    this.#sock?.destroy();
  }
  #failEntry(en, e, written = en.written) {
    this.#release(en);
    if (en.timer) { clearTimeout(en.timer); en.timer = null; }
    if (en.cleanup) { en.cleanup(); en.cleanup = null; }
    if (en.settled) return; en.settled = true;
    const wrap = (mutation) => e instanceof BeatV2Error
      ? new BeatV2Error(e.kind, e.message, { code: e.code,
          executionState: written && mutation ? "MAYBE_COMMITTED" : "NOT_EXECUTED",
          retryable: e.retryable, details: e.details, cause: e.cause }) : e;
    if (en.auto) { // auto-batch collector: fail each sub-op on its own mutation flag
      for (let i = en.next; i < en.autoTo; i++) {
        const sub = en.auto[i];
        if (sub.cleanup) { sub.cleanup(); sub.cleanup = null; }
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
    if (this.#dialing) { await this.#dialing; return; }
    if (this.#opts.autoReconnect && this.#everConnected) { await this.reconnect(); return; }
    throw new BeatV2Error("closed", "beat v2: client is closed");
  }
  #op(d) {
    if (!this.#closed) {
      try { return this.#enqueue(d); } catch (e) { return Promise.reject(e); }
    }
    return this.#ensure().then(() => this.#enqueue(d));
  }
  // Per-entry timer/signal wiring. Both are settled-guarded and
  // removed on settle (cleanup): an abort firing after the op
  // completed must not kill a healthy connection, and the signal
  // must not retain the entry.
  #wireTimer(en, t, name) {
    if (!t) return;
    en.timer = setTimeout(() => {
      if (en.settled) return;
      const e = new BeatV2Error("timeout", `beat v2: ${name} timed out after ${t}ms`);
      this.#failEntry(en, e);
      this.#onDead(e); // stream desync: connection unusable
    }, t);
    en.timer.unref?.();
  }
  #wireSignal(en, signal) {
    if (!signal) return;
    const onAbort = () => {
      if (en.settled) return;
      const e = new BeatV2Error("canceled", "beat v2: aborted");
      // Still queued in the outbox: nothing was sent, remove it
      // and keep the connection (v1 semantics).
      const i = this.#outbox ? this.#outbox.indexOf(en) : -1;
      if (!en.written && i >= 0) {
        this.#outbox.splice(i, 1);
        this.#failEntry(en, e, false);
        return;
      }
      this.#failEntry(en, e);
      this.#onDead(e);
    };
    signal.addEventListener("abort", onAbort, { once: true });
    en.cleanup = () => signal.removeEventListener("abort", onAbort);
  }
  // Shared deadline for slim/collector ops (concurrent hot ops,
  // pool bursts): one timer per client instead of one per op, so
  // timeoutMs is honored under concurrency without giving up
  // auto-batch. Entries carry a deadline timestamp; the timer is
  // armed for the earliest and rescans when it fires.
  #armShared(at) {
    if (this.#sharedTimer && this.#sharedAt <= at) return;
    if (this.#sharedTimer) clearTimeout(this.#sharedTimer);
    this.#sharedAt = at;
    this.#sharedTimer = setTimeout(() => this.#onSharedDeadline(),
      Math.min(Math.max(0, at - Date.now()), 2147483647));
    this.#sharedTimer.unref?.();
  }
  #onSharedDeadline() {
    this.#sharedTimer = null; this.#sharedAt = 0;
    if (this.#closed) return;
    const now = Date.now();
    let next = Infinity, expired = null;
    const scan = (en) => {
      if (en.auto) {
        for (let i = en.next; i < en.autoTo; i++) {
          const sub = en.auto[i];
          if (!sub.settled && sub.deadline > 0) {
            if (sub.deadline <= now) { expired = en; return; }
            if (sub.deadline < next) next = sub.deadline;
          }
        }
      } else if (!en.settled && en.deadline > 0) {
        if (en.deadline <= now) { expired = en; return; }
        if (en.deadline < next) next = en.deadline;
      }
    };
    if (this.#pending)
      for (let i = 0; i < this.#pending.count && !expired; i++) scan(this.#pending.at(i));
    if (!expired && this.#outbox)
      for (const en of this.#outbox) { scan(en); if (expired) break; }
    if (expired) {
      const e = new BeatV2Error("timeout", "beat v2: operation timed out");
      this.#failEntry(expired, e);
      this.#onDead(e);
      return;
    }
    if (next !== Infinity) this.#armShared(next);
  }
  #clearEntry(en) {
    this.#release(en);
    if (en.timer) { clearTimeout(en.timer); en.timer = null; }
    if (en.cleanup) { en.cleanup(); en.cleanup = null; }
  }
  #burstEntry(frame, expect, mutation) {
    return new Promise((resolve, reject) => {
      const en = slimEntry(frame, resolve, reject, expect, mutation);
      en.held = 1; en.heldBytes = frame.length;
      if (this.#opts.timeoutMs) {
        en.deadline = Date.now() + this.#opts.timeoutMs;
        this.#armShared(en.deadline);
      }
      this.#pushOutBurst(en);
    });
  }
  // Burst-lane outbox push: peak is already learned (>= 8) and its
  // exact value is never read past that threshold, so skip the
  // idle/peak bookkeeping #pushOut does for the general path.
  #pushOutBurst(en) {
    if (this.#closed && !this.#dialing) {
      this.#failEntry(en, new BeatV2Error("closed", "beat v2: client is closed"), false);
      return;
    }
    (this.#outbox ??= []).push(en);
    if (!this.#flushQueued) {
      this.#flushQueued = true;
      queueMicrotask(() => { this.#flushQueued = false; this.#flush(); });
    }
  }
  // Hot op with prepared frame. Idle connection (in-flight 0):
  // single-flight fields + eager write, no queue/entry allocation —
  // sequential RTT is the floor here and nothing may add to it.
  // Busy: entry, direct write at low concurrency, coalescing
  // outbox under real concurrency. Caller checked !closed && !opts.
  #fastOp(frame, expect, mutation, name) {
    if (!this.#admit(1, frame.length))
      return Promise.reject(this.#admitErr(1, frame.length));
    if (this.#peak >= 8) {
      // Learned-concurrency lane: coalescing is on, so go straight
      // to slim entry + outbox. A sequential caller after a burst
      // still decays the peak via the idle streak and returns to
      // single-flight instead of paying a microtask per op forever.
      if (this.#idle) {
        if (++this.#idleStreak < 4) return this.#burstEntry(frame, expect, mutation);
        this.#peak = 0; // decayed: fall through to single-flight
      } else {
        this.#idleStreak = 0;
        return this.#burstEntry(frame, expect, mutation);
      }
    }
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
        this.#sBytes = frame.length;
        const t = this.#opts.timeoutMs;
        if (t) {
          this.#sTimer = setTimeout(() => {
            if (!this.#sResolve) return;
            const e = new BeatV2Error("timeout", `beat v2: ${name} timed out after ${t}ms`);
            const rej = this.#sReject, mut = this.#sMutation;
            this.#sResolve = this.#sReject = null; this.#sTimer = null;
            this.#pendingSlots--; this.#pendingBytes -= this.#sBytes; this.#sBytes = 0;
            rej(new BeatV2Error("timeout", e.message,
              { executionState: mut ? "MAYBE_COMMITTED" : "NOT_EXECUTED" }));
            this.#onDead(e);
          }, t);
          this.#sTimer.unref?.();
        }
        this.#sock.write(frame);
      });
    }
    return new Promise((resolve, reject) => {
      const en = slimEntry(frame, resolve, reject, expect, mutation);
      en.held = 1; en.heldBytes = frame.length;
      if (this.#opts.timeoutMs) {
        en.deadline = Date.now() + this.#opts.timeoutMs;
        this.#armShared(en.deadline);
      }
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
    const control = d.name === "auth" || d.name === "quit" ||
      d.name === "subscribe" || d.name === "psubscribe" || d.name === "unsubscribe";
    // Shed before encoding; the slot is reserved at entry creation
    // below in the same tick, so this check cannot go stale. Hot
    // descriptor ops reserve inside #fastOp instead.
    if (!control && this.#wouldExceed(1))
      return Promise.reject(overloadedErr(this.#opts.maxPending));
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
    if (!d.opts && typeof d.key === "string" &&
        (d.name !== "set" || typeof d.value === "string") &&
        (d.name === "get" || d.name === "incr" || d.name === "set")) {
      if (d.name === "get") { this.#hotGetKey = d.key; this.#hotGetFrame = frame; }
      else if (d.name === "incr") { this.#hotIncrKey = d.key; this.#hotIncrFrame = frame; }
      else { this.#hotSetKey = d.key; this.#hotSetVal = d.value; this.#hotSetFrame = frame; }
      return this.#fastOp(frame, EXP[EXPECT[d.name]], WRITE_OPS.has(d.name), d.name);
    }
    if (opts.quiet) { // no reply slot; resolve once flushed to the socket
      if (opts.signal?.aborted)
        return Promise.reject(new BeatV2Error("canceled", "beat v2: aborted before send"));
      if (!control && !this.#admit(1, frame.length))
        return Promise.reject(this.#admitErr(1, frame.length));
      return new Promise((resolve, reject) => {
        const en = makeEntry(frame, resolve, reject, EXP.ok, d.name, true);
        en.quiet = true; en.held = control ? 0 : 1;
        en.heldBytes = control ? 0 : frame.length;
        this.#wireTimer(en, opts.timeoutMs ?? this.#opts.timeoutMs, d.name);
        this.#wireSignal(en, opts.signal);
        this.#pushOut(en);
      });
    }
    if (opts.signal?.aborted)
      return Promise.reject(new BeatV2Error("canceled", "beat v2: aborted before send"));
    if (!control && !this.#admit(1, frame.length))
      return Promise.reject(this.#admitErr(1, frame.length));
    return new Promise((resolve, reject) => {
      const en = makeEntry(frame, resolve, reject, EXP[EXPECT[d.name] ?? "any"],
        d.name, WRITE_OPS.has(d.name) || d.name === "publish");
      en.meta = !!opts.meta; en.id = opts.id ?? null; en.held = control ? 0 : 1;
      en.heldBytes = control ? 0 : frame.length;
      this.#wireTimer(en, opts.timeoutMs ?? this.#opts.timeoutMs, d.name);
      this.#wireSignal(en, opts.signal);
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
    if (this.#closed && !this.#dialing) { this.#failEntry(en, new BeatV2Error("closed", "beat v2: client is closed"), false); return; }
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
    // Slot ownership transfers from sub-entries to the collector:
    // one release settles the whole envelope's admission.
    let held = 0, heldBytes = 0;
    for (let i = from; i < to; i++) {
      held += entries[i].held; entries[i].held = 0;
      heldBytes += entries[i].heldBytes; entries[i].heldBytes = 0;
    }
    return { frame: null, resolve: null, reject: null, quiet: false,
      mutation, expect: 0, name: batch ? "auto-batch" : "burst",
      written: false, settled: false, timer: null, meta: false,
      batch, batchExt: null, results: null, id: null, fast: false,
      auto: entries, autoFrom: from, autoTo: to, next: from,
      cleanup: null, deadline: 0, held, heldBytes };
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
    // Identical-frame burst (the concurrent hot-op shape: every
    // sub-op carries the same prepared frame object): one cached
    // envelope template, written as-is — socket.write never
    // mutates it, so no slab/recycle invariant applies. Identity
    // scan replaces the per-frame copy into a fresh slab.
    if (to - from >= 8 && subs[from].frame.length * (to - from) <= 65536) {
      const f0 = subs[from].frame;
      let same = true;
      for (let i = from + 1; i < to; i++)
        if (subs[i].frame !== f0) { same = false; break; }
      if (same) {
        const n = to - from;
        if (this.#tmplFrame !== f0 || this.#tmplN !== n || this.#tmplBatch !== en.batch) {
          const headLen = en.batch ? 8 : 0;
          const buf = Buffer.allocUnsafe(headLen + f0.length * n);
          if (en.batch) {
            buf[0] = OP.BATCH; buf[1] = FLAG.BATCH;
            writeU16(buf, 2, 0); writeU32(buf, 4, f0.length * n);
          }
          for (let i = 0; i < n; i++) f0.copy(buf, headLen + i * f0.length);
          this.#tmplFrame = f0; this.#tmplN = n;
          this.#tmplBatch = en.batch; this.#tmplBuf = buf;
        }
        sock.write(this.#tmplBuf);
        return;
      }
    }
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
    if (!entries?.length || (this.#closed && !this.#dialing)) return;
    this.#outbox = this.#outboxSpare; this.#outboxSpare = null;
    if (this.#outbox) this.#outbox.length = 0;
    const ring = this.#ring();
    let hasQuiet = false;
    for (const e of entries) if (e.quiet) { hasQuiet = true; break; }
    if (hasQuiet) {
      // Quiet entries resolve on flush; keep the simple path (no
      // auto-batch grouping) so the write callback owns them all.
      // Tracked in #quietPending until the callback: connection
      // death before it must settle them, not hang them.
      const quiet = [];
      for (const e of entries) {
        e.written = true;
        if (!e.quiet) ring.push(e);
        else { quiet.push(e); (this.#quietPending ??= new Set()).add(e); }
      }
      const done = (err) => {
        for (const e of quiet) {
          this.#quietPending?.delete(e);
          this.#clearEntry(e);
          if (!e.settled) {
            e.settled = true;
            if (err) e.reject(new BeatV2Error("io",
              `beat v2: write failed: ${err.message}`,
              { executionState: "MAYBE_COMMITTED", cause: err }));
            else e.resolve(undefined);
          }
        }
        if (err) this.#onDead(new BeatV2Error("io",
          `beat v2: write failed: ${err.message}`, { cause: err }));
      };
      const sock = this.#sock;
      sock.cork();
      for (let i = 0; i < entries.length - 1; i++) this.#writeEntry(entries[i]);
      const last = entries[entries.length - 1];
      if (last.auto || last.results) {
        this.#writeEntry(last);
        sock.write("", done);
      } else {
        sock.write(last.frame, done);
      }
      sock.uncork();
      return; // callback still reads entries; don't recycle the array
    }
    const canBatch = this.#canBatch();
    const maxOps = Math.min(AUTO_BATCH_MAX, this.hello?.maxBatchOps || AUTO_BATCH_MAX);
    // Bounded batching: cap one envelope body at 256KiB even when
    // the negotiated frame cap is larger, so a burst of large
    // values splits into fair envelopes instead of one giant
    // server quantum. A single frame over the cap sends alone.
    const maxBody = Math.min(
      (this.hello?.maxFrameBodyToServer ?? MAX_FRAME) - 8, 262144);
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
        // Common case is one envelope for the whole burst: no
        // collectors array unless the burst actually splits.
        let first = null, collectors = null;
        let i = 0;
        while (i < entries.length) {
          let j = i, bytes = 0;
          while (j < entries.length && j - i < maxOps &&
                 bytes + entries[j].frame.length <= maxBody) {
            entries[j].written = true;
            bytes += entries[j].frame.length; j++;
          }
          if (j === i) j = i + 1; // single frame over maxBody: send alone, server judges
          const grouped = j - i >= AUTO_BATCH_MIN || (!first && !collectors && j === entries.length);
          if (grouped) {
            const en = this.#collector(entries, j - i >= AUTO_BATCH_MIN, i, j, mutation);
            if (!first && !collectors) first = en;
            else (collectors ??= [first]).push(en);
          } else {
            for (let k = i; k < j; k++) {
              if (!first && !collectors) first = entries[k];
              else (collectors ??= [first]).push(entries[k]);
            }
          }
          i = j;
        }
        if (!collectors) {
          first.written = true; ring.push(first);
          this.#writeEntry(first);
        } else {
          for (const en of collectors) { en.written = true; ring.push(en); }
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
    if (!ownsEntries && entries.length <= 128) {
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
          EXP[EXPECT[name]], mut));
      } catch (e) { flat[i + 5](e); } // invalid op rejects alone; rest proceed
    }
    if (!entries.length) return;
    // Backpressure per sub-op: admit what fits (slots and frame
    // bytes), reject the excess alone with OVERLOADED (nothing
    // sent for those), rest proceed.
    const max = this.#opts.maxPending;
    const maxB = this.#opts.maxPendingBytes;
    let admitted = 0, admittedBytes = 0;
    while (admitted < entries.length &&
           (max <= 0 || this.#pendingSlots + admitted < max) &&
           (maxB <= 0 || this.#pendingBytes + admittedBytes +
             entries[admitted].frame.length <= maxB)) {
      admittedBytes += entries[admitted].frame.length;
      admitted++;
    }
    for (let i = admitted; i < entries.length; i++) {
      entries[i].settled = true;
      entries[i].reject(max > 0 && this.#pendingSlots + admitted >= max
        ? overloadedErr(max) : overloadedBytesErr(maxB));
    }
    entries.length = admitted;
    if (!entries.length) return;
    this.#pendingSlots += admitted;
    this.#pendingBytes += admittedBytes;
    for (const en of entries) { en.held = 1; en.heldBytes = en.frame.length; }
    if (this.#opts.timeoutMs) {
      const at = Date.now() + this.#opts.timeoutMs;
      for (const en of entries) en.deadline = at;
      this.#armShared(at);
    }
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
    const cacheable = typeof key === "string" &&
      (name !== "set" || typeof value === "string") &&
      (name !== "publish" || typeof message === "string");
    if (!cacheable)
      return encodeOp(name === "publish" ? { name, channel: key, message }
        : name === "set" ? { name, key, value } : { name, key }, this.#lim);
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
    if (this.#parts) {
      // Large partial frame: hold chunks and join once when the
      // frame completes. Joining leftover+chunk per chunk is
      // O(frame^2 / chunk) copying for MiB values.
      this.#parts.push(chunk);
      this.#partsLen += chunk.length;
      while (this.#parts[0].length < 8 && this.#parts.length > 1) {
        this.#parts[0] = join2(this.#parts[0], this.#parts[1]);
        this.#parts.splice(1, 1);
      }
      if (this.#partsLen < 8) return;
      const head = this.#parts[0];
      const bodyLen = readU32(head, 4);
      const maxBody = this.hello?.maxFrameBody ?? MAX_FRAME;
      if (bodyLen > maxBody) {
        this.#parts = null; this.#partsLen = 0;
        this.#onDead(protoErr(`reply body_len ${bodyLen} exceeds negotiated cap ${maxBody}`));
        return;
      }
      const total = 8 + ((head[1] & FLAG.HAS_ID) ? 4 : 0) + bodyLen;
      if (this.#partsLen < total) return; // wait for the rest, no copy
      chunk = joinParts(this.#parts, this.#partsLen);
      this.#parts = null; this.#partsLen = 0;
    }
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
            this.#pendingSlots--; this.#pendingBytes -= this.#sBytes; this.#sBytes = 0;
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
            if (en.next === en.autoTo) { ring.pop(); this.#release(en); }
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
              this.#clearEntry(en);
              if (!en.settled) { en.settled = true; en.resolve(en.results); }
            }
            continue;
          }
          if (!en.results && !en.meta) {
            ring.pop();
            this.#clearEntry(en);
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
          this.#pendingSlots--; this.#pendingBytes -= this.#sBytes; this.#sBytes = 0;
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
          if (en.next === en.autoTo) { ring.pop(); this.#release(en); }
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
            this.#clearEntry(en);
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
            this.#release(en);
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
    // whole chunk for the sake of a partial frame tail. A large
    // leftover switches to chunk accumulation (#parts) so the
    // rest of the frame is not recopied per chunk.
    if (off < buf.length) {
      const left = copyRange(buf, off, buf.length - off);
      if (left.length > 65536) { this.#parts = [left]; this.#partsLen = left.length; }
      else this.#buf = left;
    }
  }
  #settle(en, frame) {
    this.#clearEntry(en);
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
    const expectCodes = en.expectCodes;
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
      if (type === REPLY.BATCH_REPLY || type === REPLY.PUSH)
        throw protoErr("nested BATCH_REPLY/PUSH inside batch");
      let p, total;
      if (flags === 0) { // plain sub-reply: the hot shape
        p = off + 8; total = 8 + bodyLen;
      } else {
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
          try { results[i] = { ok: true, value: convertFast(expectCodes[i], type, body, p, len, decode) }; }
          catch (e) { results[i] = { ok: false, error: e }; }
        }
      }
      off += total;
    }
    en.next = next;
    en.batchExt = frame.ext;
  }
  #settleBatch(en) {
    this.#clearEntry(en);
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
  // A throwing user handler must not kill the connection or crash
  // the process from inside the socket data handler; route it to
  // onPushError and keep delivering to the other handlers.
  #callHandler(fn, msg) {
    try { fn(msg); }
    catch (e) { try { this.#opts.onPushError?.(e, msg); } catch {} }
  }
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
      // Server GAP push (slow-consumer overflow): marker payload,
      // seq jumped past the first dropped message, connection
      // closes after it. Route to onGap only -- never to push
      // handlers, it is not application data.
      const payOff = seqOff + 16;
      const gapFrame = end - payOff >= 10 && buf[payOff] === 0 &&
        buf[payOff + 1] === 0x62 && buf[payOff + 2] === 0x65 &&
        buf[payOff + 3] === 0x61 && buf[payOff + 4] === 0x74 &&
        buf[payOff + 5] === 0x2d && buf[payOff + 6] === 0x67 &&
        buf[payOff + 7] === 0x61 && buf[payOff + 8] === 0x70 &&
        buf[payOff + 9] === 0;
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
          const msg = new PushMsg(buf, seqOff, end, cache.channel, null, this.#decode, gap || gapFrame);
          if ((gap || gapFrame) && this.#opts.onGap) this.#callHandler(this.#opts.onGap, msg);
          if (gapFrame) return;
          if (cache.handlers.length)
            for (let i = 0; i < cache.handlers.length; i++) this.#callHandler(cache.handlers[i], msg);
          else if (this.#opts.onPush) this.#callHandler(this.#opts.onPush, msg);
          return;
        }
      }
      const channel = buf.toString("utf8", bodyOff + 2, bodyOff + 2 + clen);
      const pattern = plen ? buf.toString("utf8", p, p + plen) : null;
      const seenKey = `${epochHi}:${epochLo}:${channel}`;
      this.#seqSeen ??= new Map();
      if (this.#seqSeen.size > 10000) this.#seqSeen.clear(); // bound; gap detection resets
      const prev = this.#seqSeen.get(seenKey); // seq as Number (exact < 2^53)
      const seqNum = seqHi * 4294967296 + seqLo;
      this.#seqSeen.set(seenKey, seqNum);
      const gap = prev !== undefined && seqNum !== prev + 1;
      const msg = new PushMsg(buf, seqOff, end, channel, pattern, this.#decode, gap || gapFrame);
      if ((gap || gapFrame) && this.#opts.onGap) this.#callHandler(this.#opts.onGap, msg);
      if (gapFrame) return;
      let delivered = false;
      const handlers = this.#subs?.get(channel);
      if (handlers) for (const h of handlers) { this.#callHandler(h, msg); delivered = true; }
      if (pattern) {
        const ph = this.#subs?.get("p:" + pattern);
        if (ph) for (const h of ph) { this.#callHandler(h, msg); delivered = true; }
      } else {
        if (cache) this.#seqSeen.set(`${cache.epochHi}:${cache.epochLo}:${cache.channel}`,
          cache.seqHi * 4294967296 + cache.seqLo);
        this.#pushCache = { channel,
          chanBytes: copyRange(buf, bodyOff + 2, clen),
          epochLo, epochHi, seqLo, seqHi,
          handlers: handlers ? [...handlers] : [] };
      }
      if (!delivered && this.#opts.onPush) this.#callHandler(this.#opts.onPush, msg);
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
      // A server repeating a cursor would loop forever here.
      if (page.nextCursor !== 0n && page.nextCursor === cursor)
        throw protoErr("members cursor did not advance");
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
  mGet(keys, opts) {
    if (!opts && !this.#closed) {
      try {
        featureGate({ name: "mget" }, this.hello?.features ?? ALL_FEATURES);
        // Repeated gather of the same key set reuses the encoded
        // frame; the snapshot compare (element identity) means a
        // mutated keys array is always re-encoded, never replayed.
        const snap = this.#hotMGetKeys;
        if (snap && Array.isArray(keys) && keys.length === snap.length) {
          let same = true;
          for (let i = 0; i < snap.length; i++)
            if (keys[i] !== snap[i]) { same = false; break; }
          if (same) return this.#fastOp(this.#hotMGetFrame, EXP.array, false, "mget");
        }
        const frame = encodeOp({ name: "mget", keys }, this.#lim);
        if (Array.isArray(keys) && keys.every((k) => typeof k === "string")) {
          this.#hotMGetKeys = keys.slice();
          this.#hotMGetFrame = frame;
        }
        return this.#fastOp(frame, EXP.array, false, "mget");
      } catch (e) { return Promise.reject(e); }
    }
    return this.#op({ name: "mget", keys, opts });
  }
  mSet(pairs, opts) {
    if (!opts && !this.#closed) {
      try {
        featureGate({ name: "mset" }, this.hello?.features ?? ALL_FEATURES);
        return this.#fastOp(encodeOp({ name: "mset", pairs }, this.#lim),
          EXP.int, true, "mset");
      } catch (e) { return Promise.reject(e); }
    }
    return this.#op({ name: "mset", pairs, opts });
  }
  /** Fresh 128-bit idempotency key for safe mutation retry (spec 18). */
  static idempotencyKey() { return randomBytes(16); }
  nextCorrelationId() { this.#nextId = (this.#nextId + 1) >>> 0 || 1; return this.#nextId; }

  // Prepared pipeline/batch plan, cached on the BatchV2 by version:
  // payload bytes + slot index map + expect codes + quiet mask.
  #plan(ops, batchOpts) {
    const isBatch = ops instanceof BatchV2;
    const list = isBatch ? ops.ops : ops;
    const cacheKey = batchOpts ? "_batchCache" : "_cache";
    // Plan cache is per (client, HELLO): frames were encoded and
    // feature-gated against that client's negotiated limits, so a
    // BatchV2 reused on another client (or after reconnect with
    // different limits) must re-plan, not replay stale frames.
    // The cached plan is also snapshot-compared against the
    // current descriptors: mutating ops, ops[i] fields, nested
    // arrays, opts, or Buffer contents between calls is detected
    // and re-planned, never replayed stale.
    const cached = isBatch ? ops[cacheKey] : null;
    if (cached && cached.client === this && cached.hello === this.hello &&
        cached.n === list.length && snapshotMatches(cached.snapshot, list))
      return cached;
    const n = list.length;
    const frames = new Array(n);
    const expectCodes = new Uint8Array(n);
    let framesLen = 0, mutation = false, quietCount = 0;
    for (let i = 0; i < n; i++) {
      const d = list[i];
      expectCodes[i] = EXP[EXPECT[d.name] ?? "any"];
      if (WRITE_OPS.has(d.name) || d.name === "publish") mutation = true;
      if (d.opts?.quiet) quietCount++;
      // Per-sub-op timeout/signal/meta/id cannot be honored inside
      // a pipeline/batch (one entry, replies matched by order):
      // reject instead of silently ignoring them. Use the outer
      // pipeline/batch opts for timeoutMs/signal/meta/id.
      if (d.opts && (d.opts.timeoutMs !== undefined || d.opts.signal ||
          d.opts.meta || d.opts.id != null))
        throw localErr(`per-op timeoutMs/signal/meta/id not supported inside pipeline/batch (${d.name})`);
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
      quietMask, mutation, n, client: this, hello: this.hello,
      snapshot: isBatch ? snapshotOps(list) : null };
    if (isBatch && (!batchOpts || (!batchOpts.id && !batchOpts.durability &&
        !batchOpts.deadlineMs && !batchOpts.idempotencyKey && !batchOpts.traceId)))
      ops[cacheKey] = plan;
    return plan;
  }

  /** Pipeline: N frames, one write, per-op results. Nothing sent if any op invalid. */
  pipeline(ops, opts) {
    if (this.#closed) return this.#ensure().then(() => this.pipeline(ops, opts));
    if (opts?.signal?.aborted)
      return Promise.reject(new BeatV2Error("canceled", "beat v2: aborted before send"));
    if (opts && (opts.quiet || opts.durability !== undefined ||
        opts.deadlineMs !== undefined || opts.idempotencyKey !== undefined ||
        opts.traceId !== undefined || opts.id != null || opts.meta))
      return Promise.reject(localErr(
        "pipeline opts support timeoutMs/signal only; put durability/deadline/idempotency on sub-ops"));
    const listLen = ops instanceof BatchV2 ? ops.ops.length : ops.length;
    if (listLen && this.#wouldExceed(listLen))
      return Promise.reject(overloadedErr(this.#opts.maxPending));
    let plan;
    try { plan = this.#plan(ops, null); } catch (e) { return Promise.reject(e); }
    if (plan.n === 0) return Promise.resolve([]); // nothing to send
    if (!this.#admit(plan.n, plan.payload.length))
      return Promise.reject(this.#admitErr(plan.n, plan.payload.length));
    const results = makeResults(plan);
    if (!plan.replyCount) { // all quiet: flush and resolve
      return new Promise((resolve, reject) => {
        const en = makeEntry(plan.payload, () => resolve(results), reject, EXP.ok, "pipeline", true);
        en.quiet = true; en.held = plan.n; en.heldBytes = plan.payload.length;
        this.#wireTimer(en, opts?.timeoutMs ?? this.#opts.timeoutMs, "pipeline");
        this.#wireSignal(en, opts?.signal);
        this.#pushOut(en);
      });
    }
    return new Promise((resolve, reject) => {
      const en = makeEntry(plan.payload, resolve, reject, 0, "pipeline", plan.mutation);
      en.held = plan.n; en.heldBytes = plan.payload.length;
      en.results = results; en.slots = plan.slots; en.expectCodes = plan.expectCodes;
      this.#wireTimer(en, opts?.timeoutMs ?? this.#opts.timeoutMs, "pipeline");
      this.#wireSignal(en, opts?.signal);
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
      if (opts.quiet)
        throw localErr("quiet on outer BATCH invalid (per-sub-op only)");
      if (opts.id != null && (!Number.isInteger(opts.id) || opts.id < 0 || opts.id > 0xffffffff))
        throw localErr(`id ${opts.id} out of u32 range`);
    } catch (e) { return Promise.reject(e); }
    if (opts.signal?.aborted)
      return Promise.reject(new BeatV2Error("canceled", "beat v2: aborted before send"));
    if (list.length === 0) return Promise.resolve([]); // no empty envelope
    if (this.#wouldExceed(list.length))
      return Promise.reject(overloadedErr(this.#opts.maxPending));
    let plan;
    try { plan = this.#plan(ops, opts); } catch (e) { return Promise.reject(e); }
    if (!this.#admit(plan.n, plan.payload.length))
      return Promise.reject(this.#admitErr(plan.n, plan.payload.length));
    const results = makeResults(plan);
    return new Promise((resolve, reject) => {
      const en = makeEntry(plan.payload, resolve, reject, 0, "batch", plan.mutation);
      en.held = plan.n; en.heldBytes = plan.payload.length;
      en.meta = !!opts.meta; en.batch = true;
      en.results = results; en.slots = plan.slots; en.expectCodes = plan.expectCodes;
      this.#wireTimer(en, opts.timeoutMs ?? this.#opts.timeoutMs, "batch");
      this.#wireSignal(en, opts.signal);
      this.#sendEntry(en);
    });
  }

  /**
   * Subscribe on this connection (PUSH_SAME_CONN) or a dedicated one when
   * the server did not negotiate it. Handler gets {channel, pattern, seq,
   * epoch, message, gap}. Returns {close(), async iterator}.
   * opts.maxQueue bounds the iterator queue (default client maxQueue);
   * overflow closes the subscription and rejects the iterator with
   * OVERLOADED. Breaking out of for-await closes the subscription.
   */
  async subscribe(channel, onMessage, { pattern = false, maxQueue } = {}) {
    if (maxQueue !== undefined && (!Number.isInteger(maxQueue) || maxQueue < 0))
      throw localErr("maxQueue must be an integer >= 0 (0 = unlimited)");
    const queueCap = maxQueue ?? this.#opts.maxQueue;
    await this.#ensure();
    if (!(this.hello.features & FEATURE.PUSH_SAME_CONN)) {
      const dedicated = await ClientV2.connect({ ...this.#opts });
      const sub = await dedicated.subscribe(channel, onMessage, { pattern, maxQueue });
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
    // The queue is bounded by maxQueue (default: client maxQueue,
    // 1024; 0 = unlimited): a consumer slower than the publisher
    // overflows explicitly — the subscription closes and the
    // iterator rejects OVERLOADED (a visible gap) instead of
    // growing memory without bound. Concurrent next() waiters are
    // bounded by the same cap.
    const queue = []; let qHead = 0, done = false, iterStarted = false;
    let overflowError = null;
    const waiters = []; let wHead = 0; // concurrent next() calls queue FIFO
    const self = this;
    const detach = () => {
      self.#pushCache = null;
      self.#subs?.get(key)?.delete(handler);
      if (self.#subs?.get(key)?.size === 0) {
        self.#subs.delete(key);
        // UNSUBSCRIBE key matches the subscription name (the
        // pattern itself for pattern subs, per server semantics).
        // Sending no key would unsubscribe everything.
        if (!self.closed) return self.#op({ name: "unsubscribe", channel }).catch(() => {});
      }
      return null;
    };
    const handler = (msg) => {
      if (done) return;
      if (onMessage) this.#callHandler(onMessage, msg);
      if (wHead < waiters.length) {
        const w = waiters[wHead];
        waiters[wHead++] = undefined;
        if (wHead === waiters.length) { waiters.length = 0; wHead = 0; }
        w({ value: msg, done: false });
      }
      else if (iterStarted || !onMessage) {
        if (queueCap > 0 && queue.length - qHead >= queueCap) {
          overflowError = new BeatV2Error("overloaded",
            `beat v2: subscription iterator queue full (maxQueue ${queueCap}); subscription closed, messages were dropped`,
            { code: 11, executionState: "NOT_EXECUTED", retryable: true });
          done = true; // buffered queue still drains, then next() rejects
          try { this.#opts.onPushError?.(overflowError, msg); } catch {}
          detach();
          return;
        }
        queue.push(msg);
      }
    };
    this.#subs ??= new Map();
    if (!this.#subs.has(key)) this.#subs.set(key, new Set());
    this.#subs.get(key).add(handler);
    try {
      await this.#op(pattern ? { name: "psubscribe", pattern: channel } : { name: "subscribe", channel });
    } catch (e) { this.#subs.get(key)?.delete(handler); throw e; }
    const sub = {
      channel, pattern,
      async close() {
        if (done) return;
        done = true;
        for (let i = wHead; i < waiters.length; i++)
          waiters[i]({ value: undefined, done: true });
        waiters.length = 0; wHead = 0;
        queue.length = 0; qHead = 0;
        await detach();
      },
      [Symbol.asyncIterator]() {
        iterStarted = true;
        return {
          next: () => {
            if (qHead < queue.length) {
              const value = queue[qHead];
              queue[qHead++] = undefined; // drop the delivered ref
              if (qHead === queue.length) { queue.length = 0; qHead = 0; }
              else if (qHead >= 1024 && qHead * 2 >= queue.length) {
                queue.splice(0, qHead); qHead = 0;
              }
              return Promise.resolve({ value, done: false });
            }
            if (overflowError) return Promise.reject(overflowError);
            if (done) return Promise.resolve({ value: undefined, done: true });
            if (queueCap > 0 && waiters.length - wHead >= queueCap)
              return Promise.reject(new BeatV2Error("overloaded",
                `beat v2: too many concurrent iterator next() calls (maxQueue ${queueCap})`,
                { code: 11, executionState: "NOT_EXECUTED", retryable: true }));
            return new Promise((r) => { waiters.push(r); });
          },
          // for-await break/return closes the subscription instead
          // of leaving it subscribed with a queue nobody drains.
          return: async () => { await sub.close(); return { value: undefined, done: true }; },
        };
      },
    };
    return sub;
  }
  pSubscribe(pattern, onMessage) { return this.subscribe(pattern, onMessage, { pattern: true }); }
  async unsubscribe(channel) {
    this.#pushCache = null;
    if (channel) { this.#subs?.delete(channel); this.#subs?.delete("p:" + channel); }
    else this.#subs?.clear();
    return this.#op({ name: "unsubscribe", channel });
  }
}

export class PoolV2 {
  #opts; #size; #clients = []; #waiters = []; #closed = false; #rr = 0;
  #dialing = 0; #closePromise = null;
  #queue = []; #queueSpare = null; #queueQueued = false; #autoBatch; #burstClient = null;
  constructor(opts = {}) {
    if (opts.size !== undefined && (!Number.isInteger(opts.size) || opts.size < 1))
      throw localErr("pool size must be an integer >= 1");
    normalizeOpts(opts); // validate shared client opts (maxPending etc.) up front
    this.#opts = opts; this.#size = opts.size ?? 8;
    this.#autoBatch = opts.autoBatch !== false;
  }
  static async create(opts = {}) {
    const p = new PoolV2(opts);
    if (opts.prewarm !== false) {
      const settled = await Promise.allSettled(
        Array.from({ length: p.#size }, () => ClientV2.connect(opts)));
      for (const r of settled) if (r.status === "fulfilled") p.#clients.push(r.value);
      const bad = settled.find((r) => r.status === "rejected");
      if (bad) { await p.close(); throw bad.reason; }
    }
    return p;
  }
  get size() { return this.#size; }
  get idle() {
    let n = 0;
    for (const c of this.#clients) if (!c.closed && c.pendingCount === 0) n++;
    return n;
  }
  async #least() {
    if (this.#closed) throw new BeatV2Error("closed", "beat v2: pool closed");
    let best = null;
    for (const c of this.#clients) if (!c.closed && (!best || c.pendingCount < best.pendingCount)) best = c;
    // Dial only with a reserved slot: concurrent do() calls must
    // not each dial past the pool size. With no slot free, share
    // the least-loaded live connection (concurrent-safe FIFO).
    if ((!best || best.pendingCount > 0) &&
        this.#clients.length + this.#dialing < this.#size) {
      this.#dialing++;
      try {
        const c = await ClientV2.connect(this.#opts);
        if (this.#closed) {
          await c.close().catch(() => {});
          throw new BeatV2Error("closed", "beat v2: pool closed");
        }
        this.#clients.push(c); return c;
      } finally { this.#dialing--; }
    }
    if (best) return best;
    // All slots are dialing and none live yet: wait for one.
    while (this.#dialing > 0 && !this.#closed) {
      await new Promise((r) => setTimeout(r, 1));
      for (const c of this.#clients) if (!c.closed) return c;
    }
    if (this.#closed) throw new BeatV2Error("closed", "beat v2: pool closed");
    return this.#least();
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
    if (this.#closed)
      return Promise.reject(new BeatV2Error("closed", "beat v2: pool closed"));
    if (opts || !this.#autoBatch || !this.#clients.length) {
      const c = this._pick();
      if (!c) return this.do((x) => name === "publish" ? x.publish(key, message, opts)
        : name === "set" ? x.set(key, value, opts) : x[name](key, opts));
      return name === "publish" ? c.publish(key, message, opts)
        : name === "set" ? c.set(key, value, opts) : c[name](key, opts);
    }
    // The pool queue is pending work too: bound it by maxPending
    // (same option the clients get) instead of queueing promises
    // without limit behind a saturated pool.
    const maxPending = this.#opts.maxPending ?? 16384;
    if (maxPending > 0 && this.#queue.length / 6 >= maxPending)
      return Promise.reject(overloadedErr(maxPending));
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
    if (q.length <= 1024) { q.length = 0; this.#queueSpare = q; }
  }
  get(key, opts) { return this.#submit("get", key, undefined, undefined, opts); }
  set(key, value, opts) { return this.#submit("set", key, value, undefined, opts); }
  del(key, opts) { return this.#submit("del", key, undefined, undefined, opts); }
  incr(key, opts) { return this.#submit("incr", key, undefined, undefined, opts); }
  publish(channel, message, opts) { return this.#submit("publish", channel, undefined, message, opts); }
  pipeline(ops, opts) {
    if (this.#closed) return Promise.reject(new BeatV2Error("closed", "beat v2: pool closed"));
    const c = this._pick(); return c ? c.pipeline(ops, opts) : this.do((x) => x.pipeline(ops, opts));
  }
  batch(ops, opts) {
    if (this.#closed) return Promise.reject(new BeatV2Error("closed", "beat v2: pool closed"));
    const c = this._pick(); return c ? c.batch(ops, opts) : this.do((x) => x.batch(ops, opts));
  }
  mGet(keys, opts) {
    if (this.#closed) return Promise.reject(new BeatV2Error("closed", "beat v2: pool closed"));
    const c = this._pick(); return c ? c.mGet(keys, opts) : this.do((x) => x.mGet(keys, opts));
  }
  mSet(pairs, opts) {
    if (this.#closed) return Promise.reject(new BeatV2Error("closed", "beat v2: pool closed"));
    const c = this._pick(); return c ? c.mSet(pairs, opts) : this.do((x) => x.mSet(pairs, opts));
  }
  async acquire() { return this.#least(); }
  release() { /* connections are shared FIFO; release is a no-op */ }
  close() {
    if (this.#closePromise) return this.#closePromise;
    this.#closePromise = (async () => {
      this.#closed = true;
      if (this.#queue.length) { // reject queued ops before closing
        const q = this.#queue; this.#queue = [];
        const e = new BeatV2Error("closed", "beat v2: pool closed");
        for (let i = 5; i < q.length; i += 6) q[i](e);
      }
      await Promise.all(this.#clients.map((c) => c.close().catch(() => {})));
      this.#clients = [];
    })();
    return this.#closePromise;
  }
}
// Pool direct ops: hot ops round-robin straight to a client; the rest
// delegate to the least-loaded connection via do().
for (const m of ["ping","getString","incrBy","decrBy","setCtr",
  "addSet","delSet","hasSet","card","members","expire","ttl","setEx","addSetEx",
  "channels","stats","hSet","hGet","hDel","hGetAll","hLen","hIncrBy"]) {
  PoolV2.prototype[m] = function (...args) { return this.do((c) => c[m](...args)); };
}

export function connectV2(opts) { return ClientV2.connect(opts); }

/** Alias of connectV2 (kept name; no v1 fallback). */
export function connectAuto(opts = {}) { return ClientV2.connect(opts); }
export default { ClientV2, PoolV2, BatchV2, connectV2, connectAuto, BeatV2Error, ServerErrorV2, OP, REPLY, FLAG, FEATURE, ERR };
