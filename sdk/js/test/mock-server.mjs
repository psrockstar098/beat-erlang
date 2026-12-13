// Own-code mock of the BEAT wire protocol for SDK tests/bench when no
// real server is available. Implements v1 lines + HELLO 2 framing,
// hashes, pattern pub/sub, CHANNELS. NOT the real server: numbers
// against it measure client overhead only.
import net from "node:net";

function globMatch(pat, s) {
  // Same glob as the server: * ? [abc] [a-z] [^abc] \escape.
  let p = 0, si = 0, starP = -1, starS = 0;
  while (si < s.length) {
    if (p < pat.length) {
      const c = pat[p];
      if (c === "*") { starP = p++; starS = si; continue; }
      if (c === "?") { p++; si++; continue; }
      if (c === "\\" && p + 1 < pat.length) {
        if (pat[p + 1] === s[si]) { p += 2; si++; continue; }
      } else if (c === "[") {
        let j = p + 1, neg = false;
        if (pat[j] === "^") { neg = true; j++; }
        let matched = false, first = true;
        while (j < pat.length && (pat[j] !== "]" || first)) {
          first = false;
          if (pat[j] === "\\" && j + 1 < pat.length) {
            if (pat[j + 1] === s[si]) matched = true;
            j += 2;
          } else if (pat[j + 1] === "-" && j + 2 < pat.length && pat[j + 2] !== "]") {
            if (s[si] >= pat[j] && s[si] <= pat[j + 2]) matched = true;
            j += 3;
          } else {
            if (pat[j] === s[si]) matched = true;
            j++;
          }
        }
        if (j < pat.length && matched !== neg) { p = j + 1; si++; continue; }
      } else if (c === s[si]) { p++; si++; continue; }
    }
    if (starP >= 0) { p = starP + 1; si = ++starS; continue; }
    return false;
  }
  while (p < pat.length && pat[p] === "*") p++;
  return p === pat.length;
}

const frame = (type, body) => {
  const payload = Buffer.concat([Buffer.from(type), body]);
  const hdr = Buffer.alloc(4);
  hdr.writeUInt32BE(payload.length);
  return Buffer.concat([hdr, payload]);
};
const fStatus = (s) => frame("+", Buffer.from(s));
const fErr = (s) => frame("-", Buffer.from(`ERR ${s}`));
const fInt = (n) => { const b = Buffer.alloc(8); b.writeBigInt64BE(BigInt(n)); return frame(":", b); };
const fBulk = (v) => {
  if (v === null) { const b = Buffer.alloc(4); b.writeUInt32BE(0xffffffff); return frame("$", b); }
  const hdr = Buffer.alloc(4); hdr.writeUInt32BE(v.length);
  return frame("$", Buffer.concat([hdr, v]));
};
const fArray = (items) => {
  const parts = [Buffer.alloc(4)];
  parts[0].writeUInt32BE(items.length);
  for (const it of items) {
    const hdr = Buffer.alloc(4); hdr.writeUInt32BE(it.length);
    parts.push(hdr, it);
  }
  return frame("*", Buffer.concat(parts));
};
const fDeliver = (chan, msg) => {
  const ch = Buffer.from(chan);
  const h1 = Buffer.alloc(4); h1.writeUInt32BE(ch.length);
  const h2 = Buffer.alloc(4); h2.writeUInt32BE(msg.length);
  return frame("!", Buffer.concat([h1, ch, h2, msg]));
};

export function startMock({ garbage = false, delayMs = 0 } = {}) {
  const kv = new Map(), sets = new Map(), hashes = new Map();
  const subs = new Map(); // chan -> Set<state>
  const psubs = new Map(); // pattern -> Set<state>
  const server = net.createServer((sock) => {
    sock.setNoDelay(true);
    const st = { sock, v2: false, chans: new Set(), pats: new Set(), buf: Buffer.alloc(0) };
    sock.on("data", (d) => {
      st.buf = Buffer.concat([st.buf, d]);
      for (;;) {
        if (st.v2) {
          if (st.buf.length < 4) break;
          const len = st.buf.readUInt32BE(0);
          if (st.buf.length < 4 + len) break;
          const payload = st.buf.subarray(4, 4 + len);
          st.buf = st.buf.subarray(4 + len);
          const argc = payload[0];
          const args = [];
          let off = 1;
          for (let i = 0; i < argc; i++) {
            const n = payload.readUInt32BE(off); off += 4;
            args.push(payload.subarray(off, off + n)); off += n;
          }
          const reply = handle(args, st);
          if (reply) send(reply);
          if (args[0]?.toString() === "QUIT") sock.end();
        } else {
          const i = st.buf.indexOf(0x0a);
          if (i < 0) break;
          const line = st.buf.subarray(0, i).toString("latin1").replace(/\r$/, "");
          st.buf = st.buf.subarray(i + 1);
          const args = line.split(" ").map((x) => Buffer.from(x, "latin1"));
          const reply = handle(args, st);
          if (reply) send(reply);
          if (line === "QUIT") sock.end();
        }
      }
    });
    function send(reply) {
      const out = garbage ? Buffer.from("???\n") : reply;
      const write = () => { if (!sock.destroyed) sock.write(out); };
      if (delayMs) setTimeout(write, delayMs); else write();
    }
    sock.on("close", () => {
      for (const ch of st.chans) subs.get(ch)?.delete(st);
      for (const p of st.pats) psubs.get(p)?.delete(st);
    });
    sock.on("error", () => {});
  });

  // args: Buffer[]; returns reply Buffer or null.
  function handle(args, st) {
    const c = args[0].toString("latin1");
    const a = args[1]?.toString("latin1");
    const b = args[2]?.toString("latin1");
    const v1 = !st.v2;
    const status = (s) => (v1 ? Buffer.from(`+${s}\n`) : fStatus(s));
    const int = (n) => (v1 ? Buffer.from(`:${n}\n`) : fInt(n));
    const bulk = (v) => (v1
      ? Buffer.from(v === null ? "$-1\n" : `$${v.toString("latin1")}\n`)
      : fBulk(v));
    const array = (items) => (v1
      ? Buffer.from(`*${items.length}\n` + items.map((x) => `$${x.toString("latin1")}\n`).join(""))
      : fArray(items));
    const err = (m) => (v1 ? Buffer.from(`-ERR ${m}\n`) : fErr(m));
    switch (c) {
      case "HELLO": {
        if (st.v2) return err("unknown command HELLO");
        if (!a || a === "1") return status("HELLO 1");
        if (a === "2") { st.v2 = true; return Buffer.from("+HELLO 2\n"); }
        return err("unsupported protocol version");
      }
      case "PING": return status("PONG");
      case "QUIT": return status("OK");
      case "SET": kv.set(a, args[2]); return status("OK");
      case "GET": {
        if (!kv.has(a)) return bulk(null);
        const v = kv.get(a);
        if (v1 && (v.length === 0 || v.length > 4096 || /[^\x21-\x7e]/.test(v.toString("latin1"))))
          return err("value requires HELLO 2");
        return bulk(v);
      }
      case "DEL": return int(kv.delete(a) ? 1 : 0);
      case "INCR": case "DECR": case "INCRBY": {
        const d = c === "INCR" ? 1 : c === "DECR" ? -1 : Number(b);
        const n = (Number(kv.get(a)?.toString()) || 0) + d;
        kv.set(a, Buffer.from(String(n)));
        return int(n);
      }
      case "ADDSET": { if (!sets.has(a)) sets.set(a, new Set()); sets.get(a).add(b); return status("OK"); }
      case "HASSET": return int(sets.get(a)?.has(b) ? 1 : 0);
      case "DELSET": return int(sets.get(a)?.delete(b) ? 1 : 0);
      case "CARD": return int(sets.get(a)?.size ?? 0);
      case "MEMBERS": return array([...(sets.get(a) ?? [])].map((x) => Buffer.from(x)));
      case "EXPIRE": {
        if (!kv.has(a) && !sets.has(a) && !hashes.has(a)) return int(0);
        setTimeout(() => { kv.delete(a); sets.delete(a); hashes.delete(a); }, Number(b) * 1000).unref();
        return int(1);
      }
      case "TTL": return int(kv.has(a) || sets.has(a) || hashes.has(a) ? -1 : -2);
      case "HSET": {
        if (!hashes.has(a)) hashes.set(a, new Map());
        const isNew = !hashes.get(a).has(b);
        hashes.get(a).set(b, args[3]);
        return int(isNew ? 1 : 0);
      }
      case "HGET": {
        const v = hashes.get(a)?.get(b);
        if (v === undefined) return bulk(null);
        if (v1 && (v.length === 0 || v.length > 4096 || /[^\x21-\x7e]/.test(v.toString("latin1"))))
          return err("value requires HELLO 2");
        return bulk(v);
      }
      case "HDEL": {
        const h = hashes.get(a);
        const had = h?.delete(b) ?? false;
        if (h && h.size === 0) hashes.delete(a);
        return int(had ? 1 : 0);
      }
      case "HLEN": return int(hashes.get(a)?.size ?? 0);
      case "HGETALL": {
        const h = hashes.get(a);
        if (!h) return array([]);
        const items = [];
        for (const f of [...h.keys()].sort()) {
          const v = h.get(f);
          if (v1 && (v.length === 0 || v.length > 4096 || /[^\x21-\x7e]/.test(v.toString("latin1"))))
            return err("value requires HELLO 2");
          items.push(Buffer.from(f), v);
        }
        return array(items);
      }
      case "HINCRBY": {
        if (!hashes.has(a)) hashes.set(a, new Map());
        const cur = hashes.get(a).get(b);
        const curN = cur === undefined ? 0 : Number(cur.toString());
        if (!Number.isInteger(curN)) return err("hash value is not an integer");
        const n = curN + Number(args[3].toString());
        hashes.get(a).set(b, Buffer.from(String(n)));
        return int(n);
      }
      case "PUBLISH": {
        const msg = args[2];
        const targets = new Set(subs.get(a) ?? []);
        for (const [pat, set] of psubs)
          if (globMatch(pat, a)) for (const t of set) targets.add(t);
        let count = 0;
        for (const t of targets) {
          if (t.sock.destroyed) continue;
          if (t.v2) { t.sock.write(fDeliver(a, msg)); count++; }
          else if (msg.length > 0 && msg.length <= 4096 &&
                   !/[^\x21-\x7e]/.test(msg.toString("latin1"))) {
            t.sock.write(`! ${a} ${msg.toString("latin1")}\n`); count++;
          }
        }
        return int(count);
      }
      case "SUBSCRIBE": {
        if (!subs.has(a)) subs.set(a, new Set());
        subs.get(a).add(st); st.chans.add(a);
        return status(`OK ${st.chans.size + st.pats.size}`);
      }
      case "PSUBSCRIBE": {
        if (!psubs.has(a)) psubs.set(a, new Set());
        psubs.get(a).add(st); st.pats.add(a);
        return status(`OK ${st.chans.size + st.pats.size}`);
      }
      case "UNSUBSCRIBE": {
        subs.get(a)?.delete(st); st.chans.delete(a);
        return status(`OK ${st.chans.size + st.pats.size}`);
      }
      case "PUNSUBSCRIBE": {
        psubs.get(a)?.delete(st); st.pats.delete(a);
        return status(`OK ${st.chans.size + st.pats.size}`);
      }
      case "CHANNELS": {
        const chans = [...subs.entries()]
          .filter(([, set]) => set.size > 0)
          .map(([ch]) => ch)
          .filter((ch) => !a || globMatch(a, ch))
          .sort();
        return array(chans.map((ch) => Buffer.from(ch)));
      }
      default: return err(`unknown command ${c}`);
    }
  }
  return new Promise((resolve) => {
    server.listen(0, "127.0.0.1", () =>
      resolve({ server, port: server.address().port, close: () => new Promise((r) => { server.closeAllConnections?.(); server.close(r); }) }));
  });
}
