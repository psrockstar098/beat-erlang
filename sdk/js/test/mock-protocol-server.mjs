// Own-code mock of BEAT Protocol v2.2.1 for SDK tests/bench when no real
// v2 server is available. Implements HELLO, frames, BATCH(+MORE), QUIET,
// PUSH seq/epoch, extension TLVs, structured errors, durability-achieved,
// idempotency dedup. NOT the real server: bench numbers against it measure
// client overhead only. --mode v1 speaks the v1 line protocol instead
// (fallback tests / v1 bench baseline on the same harness).
import net from "node:net";
import { OP, REPLY, FLAG, FEATURE, ALL_FEATURES, encodeFrame, decodeFrame } from "../src/protocol.js";

const W = new Set([OP.SET, OP.DEL, OP.INCR, OP.INCRBY, OP.DECRBY, OP.SETCTR, OP.ADDSET,
  OP.DELSET, OP.EXPIRE, OP.SETEX, OP.ADDSETEX, OP.HSET, OP.HDEL, OP.HINCRBY, OP.MSET]);
const QUIET_OK = new Set([...W, OP.PUBLISH]);
const HASH = new Set([OP.HSET, OP.HGET, OP.HDEL, OP.HGETALL, OP.HLEN, OP.HINCRBY]);

export function startMockV2({ features = ALL_FEATURES, maxFrameBody = 16 * 1024 * 1024,
  authToken = null, epoch = 42n, mode = "v2", delayMs = 0 } = {}) {
  const kv = new Map(), ctr = new Map(), sets = new Map(), hash = new Map(), exp = new Map();
  const subs = new Map(), psubs = new Map(), seqs = new Map(), dedup = new Map();
  const alive = (k) => {
    const e = exp.get(k);
    if (e && Date.now() > e) { kv.delete(k); ctr.delete(k); sets.delete(k); hash.delete(k); exp.delete(k); return false; }
    return kv.has(k) || ctr.has(k) || sets.has(k) || hash.has(k);
  };
  const reply = (type, body = Buffer.alloc(0), { id = null, ext = null, more = false } = {}) => {
    let flags = 0;
    if (id != null) flags |= FLAG.HAS_ID;
    if (more) flags |= FLAG.MORE;
    if (ext) flags |= FLAG.HAS_EXT;
    const head = Buffer.allocUnsafe(8 + (id != null ? 4 : 0));
    head[0] = type; head[1] = flags; head.writeUInt16LE(0, 2);
    head.writeUInt32LE(body.length + (ext ? ext.length : 0), 4);
    if (id != null) head.writeUInt32LE(id >>> 0, 8);
    return Buffer.concat(ext ? [head, ext, body] : [head, body]);
  };
  const extBlock = (tlvs) => {
    if (!tlvs.length) return null;
    const body = Buffer.concat(tlvs);
    const h = Buffer.allocUnsafe(2); h.writeUInt16LE(body.length + 2);
    return Buffer.concat([h, body]);
  };
  const errReply = (code, state, retryable, msg, id = null, details = []) => {
    const det = Buffer.concat(details);
    const head = Buffer.allocUnsafe(6);
    head.writeUInt16LE(code, 0); head[2] = state; head[3] = retryable ? 1 : 0;
    head.writeUInt16LE(det.length, 4);
    return reply(REPLY.ERROR, Buffer.concat([head, det, Buffer.from(msg)]), { id });
  };
  const intReply = (n, o) => { const b = Buffer.allocUnsafe(8); b.writeBigInt64LE(BigInt(n)); return reply(REPLY.INT, b, o); };
  const boolReply = (v, o) => reply(REPLY.BOOL, Buffer.from([v ? 1 : 0]), o);
  const arrayReply = (items, o, cursor = null) => {
    const parts = [];
    if (cursor !== null) { const c = Buffer.allocUnsafe(8); c.writeBigUInt64LE(cursor); parts.push(c); }
    const h = Buffer.allocUnsafe(4); h.writeUInt32LE(items.length); parts.push(h);
    for (const it of items) {
      if (it === null) parts.push(Buffer.from([0, 0, 0, 0, 0]));
      else {
        const b = Buffer.isBuffer(it) ? it : Buffer.from(String(it));
        const eh = Buffer.allocUnsafe(5); eh[0] = 1; eh.writeUInt32LE(b.length, 1);
        parts.push(eh, b);
      }
    }
    return reply(REPLY.ARRAY, Buffer.concat(parts), o);
  };

  function handleV1(line, sock, myChans) {
    const [c, a, b] = line.split(" ");
    switch (c) {
      case "PING": return "+PONG\n";
      case "QUIT": return "+OK\n";
      case "SET": kv.set(a, Buffer.from(b)); exp.delete(a); return "+OK\n";
      case "GET": return alive(a) && kv.has(a) ? `$${kv.get(a).toString()}\n` : "$-1\n";
      case "DEL": { const had = alive(a); kv.delete(a); ctr.delete(a); sets.delete(a); return `:${had ? 1 : 0}\n`; }
      case "INCR": { const n = (ctr.get(a) ?? 0n) + 1n; ctr.set(a, n); return `:${n}\n`; }
      case "INCRBY": { const n = (ctr.get(a) ?? 0n) + BigInt(b); ctr.set(a, n); return `:${n}\n`; }
      case "DECR": { const n = (ctr.get(a) ?? 0n) - BigInt(b ?? 1); ctr.set(a, n); return `:${n}\n`; }
      case "ADDSET": { if (!sets.has(a)) sets.set(a, new Set()); sets.get(a).add(b); return "+OK\n"; }
      case "HASSET": return `:${sets.get(a)?.has(b) ? 1 : 0}\n`;
      case "DELSET": return `:${sets.get(a)?.delete(b) ? 1 : 0}\n`;
      case "CARD": return `:${sets.get(a)?.size ?? 0}\n`;
      case "MEMBERS": { const m = [...(sets.get(a) ?? [])].sort(); return `*${m.length}\n` + m.map((x) => `$${x}\n`).join(""); }
      case "EXPIRE": if (!alive(a)) return ":0\n"; exp.set(a, Date.now() + Number(b) * 1000); return ":1\n";
      case "TTL": return !alive(a) ? ":-2\n" : exp.has(a) ? `:${Math.ceil((exp.get(a) - Date.now()) / 1000)}\n` : ":-1\n";
      case "PUBLISH": {
        const t = subs.get(a) ?? new Set();
        for (const s of t) if (!s.destroyed) s.write(`! ${a} ${b}\n`);
        return `:${t.size}\n`;
      }
      case "SUBSCRIBE": {
        if (!subs.has(a)) subs.set(a, new Set());
        subs.get(a).add(sock); myChans.add(a); return "+OK 1\n";
      }
      case "UNSUBSCRIBE": subs.get(a)?.delete(sock); myChans.delete(a); return "+OK\n";
      default: return "-ERR unknown command\n";
    }
  }

  function execFrame(f, conn) {
    // f: {op, flags, key, args, id, extMap}
    const { op, flags, key, args, id } = f;
    const o = { id };
    const quiet = !!(flags & FLAG.QUIET);
    if (quiet && !QUIET_OK.has(op)) return errReply(1, 0, false, "QUIET illegal on this op", id);
    if (quiet && !(conn.features & FEATURE.QUIET)) return errReply(5, 0, false, "QUIET not negotiated", id);
    if (id != null && !(conn.features & FEATURE.HAS_ID)) return errReply(5, 0, false, "HAS_ID not negotiated", id);
    if (HASH.has(op) && !(conn.features & FEATURE.HASH_OPS)) return errReply(5, 0, false, "HASH_OPS not negotiated", id);
    if ((op === OP.MGET || op === OP.MSET) && !(conn.features & FEATURE.MGET_MSET))
      return errReply(5, 0, false, "MGET_MSET not negotiated", id);
    if (f.extMap?.durability !== undefined && !(conn.features & FEATURE.DURABILITY_LEVELS))
      return errReply(5, 0, false, "DURABILITY_LEVELS not negotiated", id);
    if (f.extMap?.durability > 3) return errReply(1, 0, false, "bad durability", id);
    if (conn.authRequired && !conn.authed && ![OP.HELLO, OP.AUTH, OP.PING, OP.QUIT].includes(op))
      return errReply(8, 0, false, "unauthenticated", id);
    // idempotency dedup (single-key W)
    let dedupKey = null;
    if (f.extMap?.idempotencyKey) {
      if (!W.has(op) || op === OP.MSET) return errReply(1, 0, false, "idempotency illegal here", id);
      dedupKey = `${conn.clientId}:${key}:${f.extMap.idempotencyKey.toString("hex")}`;
      const prev = dedup.get(dedupKey);
      if (prev) {
        if (prev.fp !== f.fp) return errReply(16, 0, false, "idempotency conflict", id);
        // replay original reply with DEDUPED ext (rebuild: strip old ext by re-decoding)
        const d = decodeFrame(prev.reply, 0);
        return reply(d.type, d.body, { id, ext: extBlock([Buffer.from([0x43, 1, 0, 1])]) });
      }
    }
    const k = key?.toString();
    const member = () => { const n = args.readUInt16LE(0); return args.subarray(2, 2 + n).toString(); };
    let out;
    switch (op) {
      case OP.PING: out = args.length ? reply(REPLY.VALUE, args, o) : reply(REPLY.OK, Buffer.alloc(0), o); break;
      case OP.GET: out = alive(k) && kv.has(k) ? reply(REPLY.VALUE, kv.get(k), o) : reply(REPLY.NULL, Buffer.alloc(0), o); break;
      case OP.SET: kv.set(k, Buffer.from(args)); exp.delete(k); out = reply(REPLY.OK, Buffer.alloc(0), o); break;
      case OP.DEL: { const had = alive(k); kv.delete(k); ctr.delete(k); sets.delete(k); hash.delete(k); exp.delete(k); out = intReply(had ? 1 : 0, o); break; }
      case OP.INCR: case OP.INCRBY: case OP.DECRBY: {
        const delta = op === OP.INCR ? 1n : args.readBigInt64LE(0) * (op === OP.DECRBY ? -1n : 1n);
        const n = (ctr.get(k) ?? 0n) + delta;
        if (n > 2n ** 63n - 1n || n < -(2n ** 63n)) { out = errReply(15, 0, false, "overflow", id); break; }
        ctr.set(k, n); out = intReply(n, o); break;
      }
      case OP.SETCTR: ctr.set(k, args.readBigInt64LE(0)); out = reply(REPLY.OK, Buffer.alloc(0), o); break;
      case OP.ADDSET: {
        if (!sets.has(k)) sets.set(k, new Set());
        const m = member(), had = sets.get(k).has(m); sets.get(k).add(m);
        out = intReply(had ? 0 : 1, o); break;
      }
      case OP.DELSET: out = intReply(sets.get(k)?.delete(member()) ? 1 : 0, o); break;
      case OP.HASSET: out = boolReply(!!sets.get(k)?.has(member()), o); break;
      case OP.CARD: out = intReply(sets.get(k)?.size ?? 0, o); break;
      case OP.MEMBERS: {
        const cursor = Number(args.readBigUInt64LE(0)), count = args.readUInt32LE(8);
        const all = [...(sets.get(k) ?? [])].sort();
        const page = all.slice(cursor, cursor + count);
        const next = cursor + count < all.length ? BigInt(cursor + count) : 0n;
        out = arrayReply(page, o, next); break;
      }
      case OP.EXPIRE: {
        const ttl = args.readBigInt64LE(0);
        if (ttl < 1n || ttl > 2147483647n) { out = errReply(1, 0, false, "bad ttl", id); break; }
        if (!alive(k)) { out = boolReply(false, o); break; }
        exp.set(k, Date.now() + Number(ttl)); out = boolReply(true, o); break;
      }
      case OP.TTL:
        out = intReply(!alive(k) ? -2 : exp.has(k) ? Math.max(0, exp.get(k) - Date.now()) : -1, o); break;
      case OP.SETEX: {
        const ttl = args.readBigInt64LE(0);
        kv.set(k, Buffer.from(args.subarray(8))); exp.set(k, Date.now() + Number(ttl));
        out = reply(REPLY.OK, Buffer.alloc(0), o); break;
      }
      case OP.ADDSETEX: {
        const ttl = args.readBigInt64LE(0);
        const n = args.readUInt16LE(8), m = args.subarray(10, 10 + n).toString();
        if (!sets.has(k)) sets.set(k, new Set());
        const added = sets.get(k).has(m) ? 0 : 1;
        sets.get(k).add(m); exp.set(k, Date.now() + Number(ttl));
        out = intReply(added, o); break;
      }
      case OP.PUBLISH: {
        if (args.length > 256 * 1024) { out = errReply(10, 0, false, "push payload too large", id); break; }
        const seq = (seqs.get(k) ?? 0n) + 1n; seqs.set(k, seq);
        let delivered = 0;
        const push = (pattern) => {
          const ch = Buffer.from(k), pat = Buffer.from(pattern ?? "");
          const head = Buffer.allocUnsafe(2 + ch.length + 2 + pat.length + 16);
          let p = 0; head.writeUInt16LE(ch.length, p); p += 2; ch.copy(head, p); p += ch.length;
          head.writeUInt16LE(pat.length, p); p += 2; pat.copy(head, p); p += pat.length;
          head.writeBigUInt64LE(seq, p); head.writeBigUInt64LE(epoch, p + 8);
          return reply(REPLY.PUSH, Buffer.concat([head, args]));
        };
        for (const s of subs.get(k) ?? []) if (!s.destroyed) { s.write(push(null)); delivered++; }
        for (const [pat, socks] of psubs) {
          const prefix = pat.endsWith("*") ? pat.slice(0, -1) : pat;
          if (k.startsWith(prefix)) for (const s of socks) if (!s.destroyed) { s.write(push(pat)); delivered++; }
        }
        out = intReply(delivered, o); break;
      }
      case OP.SUBSCRIBE:
        if (!subs.has(k)) subs.set(k, new Set());
        subs.get(k).add(conn.sock); conn.chans.add(k);
        out = reply(REPLY.OK, Buffer.alloc(0), o); break;
      case OP.PSUBSCRIBE:
        if (!psubs.has(k)) psubs.set(k, new Set());
        psubs.get(k).add(conn.sock); conn.pchans.add(k);
        out = reply(REPLY.OK, Buffer.alloc(0), o); break;
      case OP.UNSUBSCRIBE:
        if (k) {
          subs.get(k)?.delete(conn.sock); conn.chans.delete(k);
          psubs.get(k)?.delete(conn.sock); conn.pchans.delete(k);
        } else {
          for (const c of conn.chans) subs.get(c)?.delete(conn.sock); conn.chans.clear();
          for (const c of conn.pchans) psubs.get(c)?.delete(conn.sock); conn.pchans.clear();
        }
        out = reply(REPLY.OK, Buffer.alloc(0), o); break;
      case OP.CHANNELS: {
        const pat = k ?? "";
        const prefix = pat.endsWith("*") ? pat.slice(0, -1) : pat;
        out = arrayReply([...subs.keys()].filter((c) => c.startsWith(prefix) && subs.get(c).size), o); break;
      }
      case OP.STATS: {
        const entries = [["keys", kv.size], ["connections", 1], ["epoch", Number(epoch)]];
        const parts = [Buffer.allocUnsafe(4)]; parts[0].writeUInt32LE(entries.length);
        for (const [name, v] of entries) {
          const kb = Buffer.from(name), kh = Buffer.allocUnsafe(2); kh.writeUInt16LE(kb.length);
          const eh = Buffer.allocUnsafe(5); eh[0] = 2; eh.writeUInt32LE(8, 1);
          const vb = Buffer.allocUnsafe(8); vb.writeBigInt64LE(BigInt(v));
          parts.push(kh, kb, eh, vb);
        }
        out = reply(REPLY.MAP, Buffer.concat(parts), o); break;
      }
      case OP.AUTH:
        if (authToken && args.toString() === authToken) { conn.authed = true; out = reply(REPLY.OK, Buffer.alloc(0), o); }
        else out = errReply(8, 0, false, "unauthenticated", id);
        break;
      case OP.QUIT: out = reply(REPLY.OK, Buffer.alloc(0), o); conn.quit = true; break;
      case OP.CANCEL: out = intReply(0, o); break;
      case OP.HSET: {
        const n = args.readUInt16LE(0), f = args.subarray(2, 2 + n).toString();
        if (!hash.has(k)) hash.set(k, new Map());
        hash.get(k).set(f, Buffer.from(args.subarray(2 + n)));
        out = reply(REPLY.OK, Buffer.alloc(0), o); break;
      }
      case OP.HGET: {
        const n = args.readUInt16LE(0), f = args.subarray(2, 2 + n).toString();
        const v = hash.get(k)?.get(f);
        out = v !== undefined ? reply(REPLY.VALUE, v, o) : reply(REPLY.NULL, Buffer.alloc(0), o); break;
      }
      case OP.HDEL: {
        const n = args.readUInt16LE(0), f = args.subarray(2, 2 + n).toString();
        out = intReply(hash.get(k)?.delete(f) ? 1 : 0, o); break;
      }
      case OP.HGETALL: {
        const m = hash.get(k) ?? new Map();
        const parts = [Buffer.allocUnsafe(4)]; parts[0].writeUInt32LE(m.size);
        for (const [f, v] of m) {
          const kb = Buffer.from(f), kh = Buffer.allocUnsafe(2); kh.writeUInt16LE(kb.length);
          const eh = Buffer.allocUnsafe(5); eh[0] = 1; eh.writeUInt32LE(v.length, 1);
          parts.push(kh, kb, eh, v);
        }
        out = reply(REPLY.MAP, Buffer.concat(parts), o); break;
      }
      case OP.HLEN: out = intReply(hash.get(k)?.size ?? 0, o); break;
      case OP.HINCRBY: {
        const n = args.readUInt16LE(0), f = args.subarray(2, 2 + n).toString();
        const delta = args.readBigInt64LE(2 + n);
        if (!hash.has(k)) hash.set(k, new Map());
        const cur = hash.get(k).has(f) ? BigInt(hash.get(k).get(f).toString()) : 0n;
        const v = cur + delta;
        hash.get(k).set(f, Buffer.from(String(v)));
        out = intReply(v, o); break;
      }
      case OP.SCAN: {
        const cursor = Number(args.readBigUInt64LE(0)), count = args.readUInt32LE(8);
        const all = [...kv.keys()].filter((x) => x.startsWith(k ?? "")).sort();
        const page = all.slice(cursor, cursor + count);
        const next = cursor + count < all.length ? BigInt(cursor + count) : 0n;
        out = arrayReply(page, o, next); break;
      }
      case OP.MGET: {
        const count = args.readUInt32LE(0); let p = 4; const items = [];
        for (let i = 0; i < count; i++) {
          const n = args.readUInt16LE(p); p += 2;
          const kk = args.subarray(p, p + n).toString(); p += n;
          items.push(alive(kk) && kv.has(kk) ? kv.get(kk) : null);
        }
        out = arrayReply(items, o); break;
      }
      case OP.MSET: {
        const count = args.readUInt32LE(0); let p = 4;
        for (let i = 0; i < count; i++) {
          const n = args.readUInt16LE(p); p += 2;
          const kk = args.subarray(p, p + n).toString(); p += n;
          const vl = args.readUInt32LE(p); p += 4;
          kv.set(kk, Buffer.from(args.subarray(p, p + vl))); p += vl;
        }
        out = intReply(count, o); break;
      }
      default:
        out = errReply(2, 0, false, "unknown opcode", id);
    }
    if (dedupKey && out[0] !== REPLY.ERROR) dedup.set(dedupKey, { fp: f.fp, reply: out });
    if (quiet) return null;
    // DURABILITY_ACHIEVED on W replies when negotiated (spec 14/19)
    if (W.has(op) && (conn.features & FEATURE.DURABILITY_LEVELS) && out[0] !== REPLY.ERROR) {
      const d = decodeFrame(out, 0);
      const lvl = f.extMap?.durability ?? 1;
      out = reply(d.type, d.body, { id, ext: extBlock([Buffer.from([0x41, 1, 0, lvl])]) });
    }
    return out;
  }

  function parseRequest(buf, off) {
    if (buf.length - off < 8) return null;
    const op = buf[off], flags = buf[off + 1];
    const keyLen = buf.readUInt16LE(off + 2), bodyLen = buf.readUInt32LE(off + 4);
    const hasId = !!(flags & FLAG.HAS_ID);
    const total = 8 + (hasId ? 4 : 0) + bodyLen;
    if (buf.length - off < total) return null;
    let p = off + 8;
    const id = hasId ? buf.readUInt32LE(p) : null; if (hasId) p += 4;
    let extLen = 0; const extMap = {};
    if (flags & FLAG.HAS_EXT) {
      extLen = buf.readUInt16LE(p);
      let q = p + 2; const end = p + extLen;
      while (q < end) {
        const type = buf[q], len = buf.readUInt16LE(q + 1); q += 3;
        const v = buf.subarray(q, q + len); q += len;
        if (type === 0x01) extMap.durability = v[0];
        else if (type === 0x02) extMap.deadlineMs = v.readUInt32LE(0);
        else if (type === 0x03) extMap.idempotencyKey = Buffer.from(v);
        else if (type === 0x04) extMap.traceId = Buffer.from(v);
        else if (type >= 0x80) extMap.criticalUnknown = type;
      }
    }
    const key = buf.subarray(p + extLen, p + extLen + keyLen);
    const args = buf.subarray(p + extLen + keyLen, off + total);
    const fp = extMap.idempotencyKey ? Buffer.concat([Buffer.from([op]), key, args]).toString("hex") : null;
    return { op, flags, keyLen, key, args, id, extMap, fp, consumed: total,
             rawBody: buf.subarray(p, off + total) };
  }

  const server = net.createServer((sock) => {
    sock.setNoDelay(true);
    const conn = { sock, features: 0, negotiated: false, chans: new Set(), pchans: new Set(),
      authed: !authToken, authRequired: !!authToken, clientId: "", quit: false };
    let buf = Buffer.alloc(0), lineBuf = "";
    sock.on("data", (d) => {
      if (mode === "v1") {
        lineBuf += d.toString("latin1");
        let i; const out = [];
        while ((i = lineBuf.indexOf("\n")) >= 0) {
          const line = lineBuf.slice(0, i).replace(/\r$/, ""); lineBuf = lineBuf.slice(i + 1);
          out.push(handleV1(line, sock, conn.chans));
          if (line === "QUIT") { sock.write(out.join("")); sock.end(); return; }
        }
        if (out.length) sock.write(out.join(""));
        return;
      }
      buf = buf.length ? Buffer.concat([buf, d]) : d;
      const out = [];
      let off = 0;
      while (off < buf.length) {
        const f = parseRequest(buf, off);
        if (!f) break;
        off += f.consumed;
        if (!conn.negotiated && f.op !== OP.HELLO) {
          out.push(errReply(6, 0, false, "not negotiated", f.id));
          sock.write(Buffer.concat(out)); sock.end(); return;
        }
        if (f.op === OP.HELLO) {
          if (conn.negotiated) { out.push(errReply(7, 0, false, "already negotiated", f.id)); continue; }
          const body = f.rawBody;
          const protoMin = body.readUInt16LE(0), protoMax = body.readUInt16LE(2);
          const supported = body.readUInt32LE(4), required = body.readUInt32LE(8);
          if (protoMax < 2 || protoMin > 2) { out.push(errReply(4, 0, false, "version", f.id)); continue; }
          conn.features = supported & features;
          if ((required & ~features) !== 0) {
            const det = Buffer.allocUnsafe(7); det[0] = 0x02; det.writeUInt16LE(4, 1);
            det.writeUInt32LE(required & ~features, 3);
            out.push(errReply(5, 0, false, "missing features", f.id, [det])); continue;
          }
          conn.clientId = body.subarray(24, 40).toString("hex");
          conn.negotiated = true;
          const fixed = Buffer.alloc(50);
          fixed.writeUInt16LE(2, 0); fixed.writeUInt32LE(conn.features, 2);
          fixed.writeUInt32LE(1024, 6); fixed.writeUInt32LE(1024 * 1024, 10);
          fixed.writeUInt32LE(Math.min(body.readUInt32LE(12), maxFrameBody), 14);
          fixed.writeUInt32LE(10000, 18); fixed.writeUInt32LE(1024, 22);
          fixed.writeUInt32LE(16 * 1024 * 1024, 26);
          fixed.writeUInt32LE(Math.min(body.readUInt32LE(20), 256 * 1024), 30);
          fixed[34] = 1; fixed[35] = 3; fixed[36] = authToken ? 1 : 0; fixed[37] = 0;
          fixed.writeBigUInt64LE(epoch, 38); fixed.writeUInt32LE(86400000, 46);
          const tlv = (type, v) => Buffer.concat([Buffer.from([type, v.length, 0]), v]);
          const u32 = (type, v) => { const b = Buffer.allocUnsafe(7); b[0] = type; b.writeUInt16LE(4, 1); b.writeUInt32LE(v, 3); return b; };
          const bodyOut = Buffer.concat([fixed, tlv(0x41, Buffer.from("mock-node")),
            tlv(0x42, Buffer.from("mock-2.2.1")), u32(0x43, 16 * 1024 * 1024), u32(0x44, 1024 * 1024)]);
          out.push(reply(REPLY.OK, bodyOut, { id: f.id }));
          continue;
        }
        if (f.op === OP.BATCH) {
          if (f.flags & FLAG.QUIET) { out.push(errReply(1, 0, false, "QUIET on outer BATCH", f.id)); continue; }
          if (!(conn.features & FEATURE.BATCH)) { out.push(errReply(5, 0, false, "BATCH not negotiated", f.id)); continue; }
          if (f.keyLen !== 0) { sock.destroy(); return; }
          // sub-frames tile body after ext block
          let sub = f.rawBody;
          if (f.flags & FLAG.HAS_EXT) sub = sub.subarray(sub.readUInt16LE(0));
          const slots = []; let soff = 0, bad = false;
          const subs2 = [];
          while (soff < sub.length) {
            const sf = parseRequest(sub, soff);
            if (!sf) { bad = true; break; }
            soff += sf.consumed; subs2.push(sf);
          }
          if (bad || soff !== sub.length) { sock.destroy(); return; }
          for (const sf of subs2) {
            if ([OP.BATCH, OP.HELLO, OP.QUIT, OP.SUBSCRIBE, OP.PSUBSCRIBE].includes(sf.op)) {
              if (!(sf.flags & FLAG.QUIET)) slots.push(errReply(1, 0, false, "illegal in batch", sf.id));
              continue;
            }
            const r = execFrame(sf, conn);
            if (r) slots.push(r);
          }
          // split into BATCH_REPLY frames under maxFrameBody, MORE on all but last
          let cur = [], curLen = 0;
          const chunks = [];
          for (const s of slots) {
            if (curLen + s.length > maxFrameBody && cur.length) { chunks.push(cur); cur = []; curLen = 0; }
            cur.push(s); curLen += s.length;
          }
          chunks.push(cur);
          chunks.forEach((c, i) =>
            out.push(reply(REPLY.BATCH_REPLY, Buffer.concat(c), { id: f.id, more: i < chunks.length - 1 })));
          continue;
        }
        const r = execFrame(f, conn);
        if (r) out.push(r);
        if (conn.quit) { sock.write(Buffer.concat(out)); sock.end(); return; }
      }
      buf = off < buf.length ? Buffer.from(buf.subarray(off)) : Buffer.alloc(0);
      if (out.length) {
        const payload = Buffer.concat(out);
        if (delayMs > 0) setTimeout(() => { if (!sock.destroyed) sock.write(payload); }, delayMs);
        else sock.write(payload);
      }
    });
    sock.on("close", () => {
      for (const c of conn.chans) subs.get(c)?.delete(sock);
      for (const c of conn.pchans) psubs.get(c)?.delete(sock);
    });
    sock.on("error", () => {});
  });
  return new Promise((resolve) => {
    server.listen(0, "127.0.0.1", () => resolve({
      server, port: server.address().port,
      close: () => new Promise((r) => { server.closeAllConnections?.(); server.close(r); }),
    }));
  });
}

if (import.meta.url === `file://${process.argv[1]}`) {
  const mode = process.argv.includes("--mode") ? process.argv[process.argv.indexOf("--mode") + 1] : "v2";
  const m = await startMockV2({ mode });
  console.log(`PORT ${m.port}`);
}
