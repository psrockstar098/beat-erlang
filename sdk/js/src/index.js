// BEAT JS/TS SDK for Node >= 18 and Bun. Zero dependencies.
// Protocol + patterns: docs/sdk.md (in lockstep with sdk/python).
//
// One connection per Client. A JS Client IS safe for
// concurrent use: calls queue FIFO on the connection and writes are
// coalesced per microtask tick into one socket write (auto-pipeline),
// replies are matched in order (server guarantees per-connection FIFO).
// Use Pool to bound connections / spread across server workers.
//
// No hidden retries: a failed write may or may not have applied.
// Reconnect is explicit and opt-in and retries dialing only, never
// an operation (INCR/DEL replay could double-apply).

import net from "node:net";
import tls from "node:tls";

// ---------------------------------------------------------------- errors
// Taxonomy in lockstep with the Python SDK's kind strings.
export class BeatError extends Error {
  constructor(kind, message, cause) {
    super(message);
    this.name = "BeatError";
    this.kind = kind; // invalid_token|server|io|timeout|closed|protocol|pool_exhausted|tls|canceled
    if (cause !== undefined) this.cause = cause;
  }
}
export class ServerError extends BeatError {
  constructor(message) {
    super("server", `beat: server error: ${message}`);
    this.name = "ServerError";
    this.serverMessage = message;
  }
}
const err = (kind, msg, cause) => new BeatError(kind, msg, cause);
export const invalidToken = () =>
  err("invalid_token", "beat: token must be printable ASCII 0x21..0x7e, 1..256 bytes, no spaces");

export function kind(e) {
  if (!e) return "ok";
  if (e instanceof BeatError) return e.kind;
  if (e.name === "AbortError") return "canceled";
  return "unknown";
}
/** Only dial failures are worth redialing. Never a reason to replay a write. */
export function dialRetryable(e) {
  const k = kind(e);
  return k === "io" || k === "timeout";
}

// ---------------------------------------------------------------- tokens
export function validToken(t, max = 256) {
  if (typeof t === "number") t = String(t);
  if (typeof t !== "string" || t.length === 0 || t.length > max) return false;
  for (let i = 0; i < t.length; i++) {
    const c = t.charCodeAt(i);
    if (c < 0x21 || c > 0x7e) return false;
  }
  return true;
}
const CMD_NAME = /^[A-Z][A-Z0-9_]*$/;
const TO_BOOL = (v) => v === 1;
const TO_VOID = () => undefined;
const TO_EXPIRE = (v) => v === 1 || v === "OK";
const TO_PUBLISH = (v) => (typeof v === "number" ? v : 0);
const TO_PONG = (v) => {
  if (v !== "PONG") throw err("protocol", `beat: expected +PONG, got ${JSON.stringify(v)}`);
  return undefined;
};
const TO_MEMBERS = (v) => {
  if (v === null) return [];
  if (Array.isArray(v)) {
    return v.map((x) => {
      if (typeof x === "string") return x;
      if (Buffer.isBuffer(x)) return x.toString("utf8"); // HELLO 2 bulk
      throw err("protocol", `beat: unexpected MEMBERS reply ${JSON.stringify(v)}`);
    });
  }
  if (typeof v === "string") return v === "" ? [] : v.split(/[ ,]+/).filter(Boolean);
  throw err("protocol", `beat: unexpected MEMBERS reply ${JSON.stringify(v)}`);
};
// One entry shape everywhere (single hidden class): the reply loop
// touches resolve/reject/map/arrayLeft on every op.
function makeEntry(resolve, reject, map, line) {
  return { resolve, reject, map, line, written: false, arrayLeft: 0, arrayItems: null, cleanup: null, deadline: 0, onAbort: null, pipe: null };
}
const EMPTY_BUF = Buffer.alloc(0);
// Circular FIFO for pending entries (measured ~2.4x head-index
// array + slice compaction under concurrent drain/refill; drops
// settled references immediately). Lazily allocated per client.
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
    // Drained ring releases burst capacity (see v2 Ring): an
    // idle client must not retain a burst-sized array.
    if (--this.count === 0 && this.buf.length > 256) {
      this.buf = new Array(64); this.mask = 63; this.head = this.tail = 0;
    }
    return x;
  }
  at(i) { return this.buf[(this.head + i) & this.mask]; }
  indexOf(x) { for (let i = 0; i < this.count; i++) if (this.at(i) === x) return i; return -1; }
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
// Shared prepared lines across clients: many-connection clients
// repeating one op share one immutable line string instead of
// allocating (and retaining) one per connection.
const sharedLine = { getKey: null, getLine: null, setKey: null, setVal: null,
  setLine: null, incrKey: null, incrLine: null };

// ------------------------------------------------------- command objects
// Extensible: cmd("ANYNAME", ...args) works for any current/future
// protocol command; typed constructors below are thin wrappers.
export function cmd(name, ...args) {
  // Buffer/Uint8Array args pass through (HELLO 2 binary values).
  for (let i = 0; i < args.length; i++)
    if (typeof args[i] !== "string" && !Buffer.isBuffer(args[i]) && !(args[i] instanceof Uint8Array))
      args[i] = String(args[i]);
  return { name, args };
}
export const pingCmd = () => cmd("PING");
export const getCmd = (key) => cmd("GET", key);
export const setCmd = (key, value) => cmd("SET", key, value);
export const delCmd = (key) => cmd("DEL", key);
export const incrCmd = (key) => cmd("INCR", key);
export const addSetCmd = (key, member) => cmd("ADDSET", key, member);
export const hasSetCmd = (key, member) => cmd("HASSET", key, member);
// Newer protocol commands (typed helpers; generic cmd() also works).
export const delSetCmd = (key, member) => cmd("DELSET", key, member);
export const expireCmd = (key, seconds) => cmd("EXPIRE", key, seconds);
export const publishCmd = (channel, message) => cmd("PUBLISH", channel, message);
export const cardCmd = (key) => cmd("CARD", key);
export const membersCmd = (key) => cmd("MEMBERS", key);
export const incrByCmd = (key, delta) => cmd("INCRBY", key, delta);
export const decrCmd = (key) => cmd("DECR", key);
export const hsetCmd = (key, field, value) => cmd("HSET", key, field, value);
export const hgetCmd = (key, field) => cmd("HGET", key, field);
export const hdelCmd = (key, field) => cmd("HDEL", key, field);
export const hgetAllCmd = (key) => cmd("HGETALL", key);
export const hlenCmd = (key) => cmd("HLEN", key);
export const hincrByCmd = (key, field, delta) => cmd("HINCRBY", key, field, delta);
export const channelsCmd = (pattern) =>
  pattern === undefined ? cmd("CHANNELS") : cmd("CHANNELS", pattern);

/** Reusable pipeline builder (twin of Go Batch). */
export class Batch {
  // version bumps on every mutation: pipelineBatch can trust a
  // cached payload for (batch, version) without re-comparing every
  // command. Mutating batch.cmds directly bypasses this — don't.
  constructor() { this.cmds = []; this.version = 0; }
  add(c) { this.cmds.push(c); this.version++; return this; }
  ping() { return this.add(pingCmd()); }
  get(k) { return this.add(getCmd(k)); }
  set(k, v) { return this.add(setCmd(k, v)); }
  del(k) { return this.add(delCmd(k)); }
  incr(k) { return this.add(incrCmd(k)); }
  addSet(k, m) { return this.add(addSetCmd(k, m)); }
  hasSet(k, m) { return this.add(hasSetCmd(k, m)); }
  delSet(k, m) { return this.add(delSetCmd(k, m)); }
  expire(k, s) { return this.add(expireCmd(k, s)); }
  publish(ch, m) { return this.add(publishCmd(ch, m)); }
  card(k) { return this.add(cardCmd(k)); }
  members(k) { return this.add(membersCmd(k)); }
  incrBy(k, d) { return this.add(incrByCmd(k, d)); }
  decr(k) { return this.add(decrCmd(k)); }
  hset(k, f, v) { return this.add(hsetCmd(k, f, v)); }
  hget(k, f) { return this.add(hgetCmd(k, f)); }
  hdel(k, f) { return this.add(hdelCmd(k, f)); }
  hgetAll(k) { return this.add(hgetAllCmd(k)); }
  hlen(k) { return this.add(hlenCmd(k)); }
  hincrBy(k, f, d) { return this.add(hincrByCmd(k, f, d)); }
  channels(pattern) { return this.add(channelsCmd(pattern)); }
  command(name, ...args) { return this.add(cmd(name, ...args)); }
  get length() { return this.cmds.length; }
  reset() { this.cmds.length = 0; this.version++; return this; }
}

// Build + validate one wire line. Throws BeatError invalid_token
// before anything is sent (mirrors server validation).
function buildLine(c) {
  if (!c || !CMD_NAME.test(c.name)) throw invalidToken();
  let line = c.name;
  for (let i = 0; i < c.args.length; i++) {
    const a = c.args[i];
    // SET value / PUBLISH message may be 1-4096 bytes (docs/protocol.md);
    // every other token is 1-256.
    const max = (c.name === "SET" || c.name === "PUBLISH" || c.name === "HSET") && i === c.args.length - 1 ? 4096 : 256;
    if (!validToken(a, max)) throw invalidToken();
    line += " " + a;
  }
  return line + "\n";
}

// Build one HELLO 2 request frame: u32be payload len, u8 argc,
// argc x (u32be len + bytes). Values (SET/PUBLISH/HSET last arg)
// may be Buffer/Uint8Array or string, 0..1 MiB arbitrary bytes;
// every other arg is a printable token.
const BINARY_VALUE_CMDS = new Set(["SET", "PUBLISH", "HSET"]);
function buildFrame(c) {
  if (!c || !CMD_NAME.test(c.name)) throw invalidToken();
  // Validate and size first, then write straight into the one
  // frame allocation: no per-arg Buffer, no second copy.
  const n = c.args.length;
  if (n + 1 > 8) throw invalidToken();
  const lens = new Array(n);
  let payloadLen = 1 + 4 + c.name.length;
  for (let i = 0; i < n; i++) {
    const a = c.args[i];
    const isValue = BINARY_VALUE_CMDS.has(c.name) && i === n - 1;
    if (Buffer.isBuffer(a) || a instanceof Uint8Array) {
      if (!isValue || a.length > 1048576) throw invalidToken();
      lens[i] = a.length;
    } else if (isValue) {
      lens[i] = Buffer.byteLength(String(a), "utf8");
      if (lens[i] > 1048576) throw invalidToken();
    } else {
      if (!validToken(a)) throw invalidToken();
      lens[i] = a.length; // printable ASCII: chars == bytes
    }
    payloadLen += 4 + lens[i];
  }
  const frame = Buffer.allocUnsafe(4 + payloadLen);
  frame.writeUInt32BE(payloadLen, 0);
  frame[4] = n + 1;
  let off = 5;
  frame.writeUInt32BE(c.name.length, off);
  frame.write(c.name, off + 4, "ascii");
  off += 4 + c.name.length;
  for (let i = 0; i < n; i++) {
    const a = c.args[i];
    frame.writeUInt32BE(lens[i], off);
    if (Buffer.isBuffer(a) || a instanceof Uint8Array)
      frame.set(a, off + 4);
    else if (BINARY_VALUE_CMDS.has(c.name) && i === n - 1)
      frame.write(String(a), off + 4, "utf8");
    else frame.write(a, off + 4, "ascii");
    off += 4 + lens[i];
  }
  return frame;
}

// Exact-size copy of a latin1 slice. V8 sliced strings retain
// the parent chunk, so a small value or partial-line remainder
// carved from a large reply chunk would pin the whole chunk for
// as long as the caller holds it. Only worth the copy when the
// parent is much larger than the slice.
function flattenSlice(s, start, end) {
  if (end - start >= 13 && s.length > 8192 && (end - start) * 4 < s.length)
    return Buffer.from(s.slice(start, end), "latin1").toString("latin1");
  return s.slice(start, end);
}

// Parse one reply in place in s[start..end) — no line slice, the
// only allocation is the value string itself (or the error):
//   +PONG/+OK -> "PONG"/"OK"   $value -> "value"   $-1 -> null
//   :123 -> 123                 -ERR msg -> throws ServerError
// (*n array replies are assembled by the connection state machine.)
function parseRange(s, start, end) {
  const t = s.charCodeAt(start);
  if (t === 43) { // + (intern the two hot replies: no slice allocation)
    if (end - start === 3 && s.charCodeAt(start + 1) === 79 && s.charCodeAt(start + 2) === 75) return "OK";
    if (end - start === 5 && s.startsWith("PONG", start + 1)) return "PONG";
    return flattenSlice(s, start + 1, end);
  }
  if (t === 36) // $
    return end - start === 3 && s.charCodeAt(start + 1) === 45 && s.charCodeAt(start + 2) === 49
      ? null : flattenSlice(s, start + 1, end);
  if (t === 58) return parseIntRange(s, start + 1, end); // :
  if (t === 45 && s.startsWith("-ERR", start)) { // -
    let i = start + 4;
    if (s.charCodeAt(i) === 32) i++;
    throw new ServerError(s.slice(i, end));
  }
  throw err("protocol", `beat: reply did not match the protocol spec: ${JSON.stringify(s.slice(start, end))}`);
}
function parseIntRange(s, start, end) {
  let i = start, sign = 1, n = 0;
  if (s.charCodeAt(i) === 45) { sign = -1; i++; }
  if (i >= end) throw err("protocol", `beat: bad integer reply ${JSON.stringify(s.slice(start - 1, end))}`);
  for (; i < end; i++) {
    const c = s.charCodeAt(i) - 48;
    if (c < 0 || c > 9) throw err("protocol", `beat: bad integer reply ${JSON.stringify(s.slice(start - 1, end))}`);
    n = n * 10 + c;
  }
  return sign * n;
}

// Flat pipeline snapshot [name, argc, args...] compare: plain loop,
// no per-command snapshot objects, no every()/closures. Compare
// against a snapshot, never array identity: a Batch is
// reset()+refilled in place and callers may mutate a cmds array (or
// a cmd's args) in place, so identity alone would resend the
// previous pipeline's lines.
function flatEqual(flat, cmds) {
  let fi = 0;
  for (let i = 0; i < cmds.length; i++) {
    const c = cmds[i];
    if (!c || !Array.isArray(c.args)) return false;
    if (flat[fi++] !== c.name || flat[fi++] !== c.args.length) return false;
    for (let j = 0; j < c.args.length; j++) {
      const x = flat[fi++], y = c.args[j];
      if (x !== y && !(Buffer.isBuffer(x) && Buffer.isBuffer(y) && x.equals(y)))
        return false;
    }
  }
  return true;
}

// ---------------------------------------------------------------- client
export class Client {
  #sock = null;
  #buf = ""; // leftover partial line (replies are ASCII, <= 8192+)
  #v2 = false; // HELLO 2 negotiated (opts.protocol === 2)
  #frameBuf = EMPTY_BUF; // leftover partial frame bytes
  #pending = null; // Ring of makeEntry() objects (general path, lazy)
  // Sole in-flight op on an idle connection (seq fast path): fields,
  // not an entry object — no per-op allocation beyond the promise.
  #single = false;
  #singleResolve = null; #singleReject = null; #singleMap = null;
  #singleDeadline = 0; #singleArrayLeft = 0; #singleArrayItems = null;
  #timer = null; // single shared deadline timer for all in-flight ops
  #timerAt = 0;
  #bulk = null; // sole in-flight pipeline collector (pipeline fast path)
  #outbox = null; // entries queued, not yet written (lazy)
  #flushScheduled = false;
  #closed = true;
  #closing = false;
  #lastLine = null; // {name, args, line} prepared-line cache (1 entry)
  #fastCache = null; // verb -> {a, b, line} (lazy)
  #hotGetKey = null; #hotGetLine = null;
  #hotSetKey = null; #hotSetVal = null; #hotSetLine = null;
  #hotIncrKey = null; #hotIncrLine = null;
  #pipeCache = null; // {flat, count, payload, batch, version}
  #opts;
  #timeoutMs;

  constructor(opts) { this.#opts = opts; this.#timeoutMs = opts.timeoutMs; }
  get #idle() { return !this.#single && !this.#bulk && !this.#pending?.count; }
  get closed() { return this.#closed || this.#closing; }
  get addr() { return `${this.#opts.host}:${this.#opts.port}`; }

  static async connect(opts = {}) {
    const c = new Client(normalizeOpts(opts));
    await c.#dial();
    return c;
  }

  #dial() {
    const { host, port, timeoutMs, tls: tlsOpts, signal, localAddress } = this.#opts;
    return new Promise((resolve, reject) => {
      if (signal?.aborted) return reject(err("canceled", "beat: canceled"));
      let settled = false;
      const fail = (e) => {
        if (settled) return;
        settled = true;
        clearTimeout(timer);
        sock.destroy();
        reject(e);
      };
      const onAbort = () => fail(err("canceled", "beat: canceled"));
      signal?.addEventListener("abort", onAbort, { once: true });
      const timer = timeoutMs > 0
        ? setTimeout(() => fail(err("timeout", "beat: connect timeout")), timeoutMs)
        : null;
      timer?.unref?.();

      const sock = tlsOpts
        ? tls.connect({ host, port, localAddress, servername: tlsOpts.servername ?? (net.isIP(host) ? undefined : host), ...tlsOpts })
        : net.connect({ host, port, localAddress });
      sock.setNoDelay(true);
      const readyEvent = tlsOpts ? "secureConnect" : "connect";
      sock.once("error", (e) => {
        // TCP-level failures stay io (dial-retryable) even with TLS;
        // handshake/verify failures are tls (not retryable).
        const tcpCodes = ["ECONNREFUSED", "ETIMEDOUT", "ENOTFOUND", "EHOSTUNREACH", "ECONNRESET"];
        fail(tlsOpts && !tcpCodes.includes(e.code)
          ? err("tls", `beat: tls error: ${e.message}`, e)
          : err("io", `beat: io error: ${e.message}`, e));
      });
      sock.once(readyEvent, () => {
        if (settled) return;
        this.#sock = sock;
        this.#closed = false;
        this.#buf = "";
        this.#v2 = false;
        this.#frameBuf = EMPTY_BUF;
        sock.on("data", (d) => this.#onData(d));
        sock.on("error", (e) => this.#failAll(err("io", `beat: io error: ${e.message}`, e)));
        sock.on("close", () => {
          if (!this.#closed) this.#failAll(err("io", "beat: connection closed by peer"));
        });
        if (this.#opts.protocol === 2) {
          // HELLO 2 handshake in v1 framing, then framed. The
          // internal enqueue reply is the +HELLO 2 status line;
          // leftover buffered bytes become frame input.
          this.#enqueue("HELLO 2\n", null, true).then((v) => {
            if (settled) return;
            if (v !== "HELLO 2") return fail(err("protocol", `beat: expected +HELLO 2, got ${JSON.stringify(v)}`));
            settled = true;
            clearTimeout(timer);
            signal?.removeEventListener("abort", onAbort);
            this.#v2 = true;
            if (this.#buf) {
              const leftover = Buffer.from(this.#buf, "latin1");
              this.#buf = "";
              this.#onFrameData(leftover);
            }
            resolve();
          }, fail);
        } else {
          settled = true;
          clearTimeout(timer);
          signal?.removeEventListener("abort", onAbort);
          resolve();
        }
      });
    });
  }

  // Redial in place with the original options, bounded dial backoff.
  // Does NOT replay the failed operation: re-issuing is the caller's
  // call (idempotent SET/GET yes; INCR/DEL need a check first).
  async reconnect(backoff = defaultBackoff()) {
    this.#teardown(err("closed", "beat: client closed"));
    this.#sock?.destroy();
    this.#sock = null;
    await dialWithBackoff(this.#opts, backoff, async () => { await this.#dial(); return this; });
    return this;
  }

  async close() {
    if (this.#closed || this.#closing) { this.#sock?.destroy(); return; }
    this.#closing = true; // closed immediately, like Go; QUIT is internal
    try {
      // Best-effort QUIT, bounded so close() never hangs on a dead peer.
      await Promise.race([
        (this.#v2
          ? Promise.resolve(this.#sock?.write(Buffer.from([0, 0, 0, 10, 1, 0, 0, 0, 4, 81, 85, 73, 84])))
          : this.#enqueue("QUIT\n", null, true)).catch(() => {}),
        new Promise((r) => setTimeout(r, 250).unref?.()),
      ]);
    } finally {
      this.#closing = false;
      this.#teardown(err("closed", "beat: client closed"));
      this.#sock?.destroy();
      this.#sock = null;
    }
  }

  #teardown(e) {
    this.#closed = true;
    if (this.#outbox) this.#outbox.length = 0;
    const singleReject = this.#single ? this.#singleReject : null;
    const bulk = this.#bulk;
    this.#single = false; this.#singleResolve = null; this.#singleReject = null;
    this.#singleMap = null; this.#singleDeadline = 0; this.#bulk = null;
    if (this.#timer) { clearTimeout(this.#timer); this.#timer = null; this.#timerAt = 0; }
    const pending = [];
    if (this.#pending) {
      for (let i = 0; i < this.#pending.count; i++) pending.push(this.#pending.at(i));
      this.#pending.clear();
    }
    if (singleReject) singleReject(e);
    if (bulk) bulk.reject(e);
    for (const p of pending) { if (p.cleanup) p.cleanup(); p.reject(e); }
  }
  #failAll(e) {
    if (this.#closed && this.#idle) return;
    this.#teardown(e);
    this.#sock?.destroy();
  }

  // One shared deadline timer per client instead of a
  // setTimeout/clearTimeout pair per operation: in-flight ops
  // (single, bulk pipeline, pending entries incl. pipeline
  // entries) carry a deadline timestamp; the timer is armed for
  // the earliest one and rechecked when it fires. Sequential ops
  // with a timeout armed therefore pay no timer syscalls in the
  // common case — a completed op's timer simply fires later,
  // finds nothing (or a later deadline), and rearms or stops.
  #armTimer(at) {
    if (this.#timer && this.#timerAt <= at) return; // earlier one armed
    if (this.#timer) clearTimeout(this.#timer);
    this.#timerAt = at;
    const delay = Math.min(Math.max(0, at - Date.now()), 2147483647);
    this.#timer = setTimeout(() => this.#onDeadline(), delay);
    this.#timer.unref?.();
  }
  #onDeadline() {
    this.#timer = null;
    this.#timerAt = 0;
    if (this.#closed) return;
    const now = Date.now();
    let next = Infinity;
    const scan = (d) => {
      if (d > 0) {
        if (d <= now) return true; // expired
        if (d < next) next = d;
      }
      return false;
    };
    // Deadline: reply stream can no longer be trusted in sync.
    if ((this.#single && scan(this.#singleDeadline)) ||
        (this.#bulk && scan(this.#bulk.deadline)))
      return this.#failAll(err("timeout", "beat: operation timeout"));
    if (this.#pending)
      for (let i = 0; i < this.#pending.count; i++)
        if (scan(this.#pending.at(i).deadline))
          return this.#failAll(err("timeout", "beat: operation timeout"));
    if (next !== Infinity) this.#armTimer(next);
  }

  #onData(d) {
    if (this.#v2) return this.#onFrameData(d);
    // Replies are printable ASCII; latin1 keeps byte==char, no decode cost surprises.
    const chunk = d.toString("latin1");
    const s = this.#buf ? this.#buf + chunk : chunk;
    let start = 0;
    if (this.#bulk) {
      start = this.#bulkData(s);
      if (start < 0) return; // -1 closed/desync, -2 partial line buffered
    }
    for (;;) {
      const nl = s.indexOf("\n", start);
      if (nl < 0) break;
      let end = nl;
      if (s.charCodeAt(end - 1) === 13) end--; // \r
      if (this.#single && this.#singleArrayLeft === 0 && s.charCodeAt(start) !== 42) {
        // Seq hot path inline: parse + settle, no dispatch layers.
        try { this.#settleSingle(null, parseRange(s, start, end)); }
        catch (e) {
          if (e.kind === "server") this.#settleSingle(e);
          else { this.#settleSingle(e); this.#failAll(err("protocol", "beat: reply stream desynced")); }
        }
      } else {
        this.#onLine(s, start, end);
      }
      if (this.#closed) { this.#buf = ""; return; }
      start = nl + 1;
      // A queued pipeline cannot become bulk mid-chunk (bulk is only
      // taken on an idle connection), so no re-check needed here.
    }
    this.#buf = start ? flattenSlice(s, start, s.length) : s;
    if (this.#buf.length > 65536) // no legit reply is this long without \n
      this.#failAll(err("protocol", "beat: reply line too long"));
  }

  #onFrameData(d) {
    let buf = this.#frameBuf.length ? Buffer.concat([this.#frameBuf, d]) : d;
    for (;;) {
      if (buf.length < 4) break;
      const payloadLen = buf.readUInt32BE(0);
      if (payloadLen === 0 || payloadLen > 268435456) {
        this.#failAll(err("protocol", "beat: reply frame too large"));
        return;
      }
      if (buf.length < 4 + payloadLen) break;
      const payload = buf.subarray(4, 4 + payloadLen);
      buf = buf.subarray(4 + payloadLen);
      this.#onFrame(payload);
      if (this.#closed) { this.#frameBuf = EMPTY_BUF; return; }
    }
    // Exact-size copy: a subarray leftover pins the whole chunk.
    this.#frameBuf = buf.length && buf.byteOffset + buf.length < buf.buffer.byteLength
      ? Buffer.from(buf) : buf;
  }

  #onFrame(payload) {
    const p = this.#pending?.peek();
    if (!p) { this.#failAll(err("protocol", "beat: unsolicited reply frame")); return; }
    if (p.pipe) return this.#onPipeFrame(p, payload);
    try {
      const type = payload[0];
      const body = payload.subarray(1);
      if (type === 43) this.#settle(p, null, body.toString("utf8")); // +
      else if (type === 45) { // -
        const text = body.toString("utf8");
        throw new ServerError(text.startsWith("ERR ") ? text.slice(4) : text);
      } else if (type === 58) { // : i64be
        if (body.length !== 8) throw err("protocol", "beat: bad integer frame");
        this.#settle(p, null, Number(body.readBigInt64BE(0)));
      } else if (type === 36) { // $ bulk
        if (body.length < 4) throw err("protocol", "beat: bad bulk frame");
        const len = body.readUInt32BE(0);
        if (len === 0xffffffff) this.#settle(p, null, null);
        else if (body.length !== 4 + len) throw err("protocol", "beat: bad bulk frame");
        else this.#settle(p, null, Buffer.from(body.subarray(4)));
      } else if (type === 42) { // * array of bulks
        if (body.length < 4) throw err("protocol", "beat: bad array frame");
        const n = body.readUInt32BE(0);
        const items = new Array(n);
        let off = 4;
        for (let i = 0; i < n; i++) {
          if (off + 4 > body.length) throw err("protocol", "beat: bad array frame");
          const len = body.readUInt32BE(off);
          off += 4;
          if (off + len > body.length) throw err("protocol", "beat: bad array frame");
          items[i] = Buffer.from(body.subarray(off, off + len));
          off += len;
        }
        if (off !== body.length) throw err("protocol", "beat: bad array frame");
        this.#settle(p, null, items);
      } else {
        throw err("protocol", `beat: unknown reply frame type ${type}`);
      }
    } catch (e) {
      if (e.kind === "server") this.#settle(p, e);
      else { this.#settle(p, e); this.#failAll(err("protocol", "beat: reply stream desynced")); }
    }
  }

  #onPipeFrame(p, payload) {
    const pipe = p.pipe;
    try {
      const type = payload[0];
      const body = payload.subarray(1);
      if (type === 43) pipe.results[pipe.idx++] = { ok: true, value: body.toString("utf8") };
      else if (type === 45) {
        const text = body.toString("utf8");
        pipe.results[pipe.idx++] = {
          ok: false,
          error: new ServerError(text.startsWith("ERR ") ? text.slice(4) : text),
        };
      } else if (type === 58) {
        if (body.length !== 8) throw err("protocol", "beat: bad integer frame");
        pipe.results[pipe.idx++] = { ok: true, value: Number(body.readBigInt64BE(0)) };
      } else if (type === 36) {
        if (body.length < 4) throw err("protocol", "beat: bad bulk frame");
        const len = body.readUInt32BE(0);
        if (len === 0xffffffff) pipe.results[pipe.idx++] = { ok: true, value: null };
        else if (body.length !== 4 + len) throw err("protocol", "beat: bad bulk frame");
        else pipe.results[pipe.idx++] = { ok: true, value: Buffer.from(body.subarray(4)) };
      } else if (type === 42) {
        if (body.length < 4) throw err("protocol", "beat: bad array frame");
        const n = body.readUInt32BE(0);
        const items = new Array(n);
        let off = 4;
        for (let i = 0; i < n; i++) {
          if (off + 4 > body.length) throw err("protocol", "beat: bad array frame");
          const len = body.readUInt32BE(off);
          off += 4;
          if (off + len > body.length) throw err("protocol", "beat: bad array frame");
          items[i] = Buffer.from(body.subarray(off, off + len));
          off += len;
        }
        if (off !== body.length) throw err("protocol", "beat: bad array frame");
        pipe.results[pipe.idx++] = { ok: true, value: items };
      } else {
        throw err("protocol", `beat: unknown reply frame type ${type}`);
      }
      if (pipe.idx === pipe.results.length) this.#settle(p, null, pipe.results);
    } catch (e) {
      this.#settle(p, e);
      this.#failAll(err("protocol", "beat: reply stream desynced"));
    }
  }

  #onLine(s, start, end) {
    if (this.#single) return this.#singleLine(s, start, end);
    const p = this.#pending?.peek();
    if (!p) { this.#failAll(err("protocol", `beat: unsolicited reply ${JSON.stringify(s.slice(start, end))}`)); return; }
    if (p.pipe) return this.#onPipeLine(p, s, start, end);
    try {
      if (p.arrayLeft > 0) {
        p.arrayItems.push(parseRange(s, start, end));
        if (--p.arrayLeft === 0) this.#settle(p, null, p.arrayItems);
        return;
      }
      if (s.charCodeAt(start) === 42) { // *n array reply (e.g. MEMBERS)
        const n = parseIntRange(s, start + 1, end);
        if (n < -1) throw err("protocol", `beat: bad array reply ${JSON.stringify(s.slice(start, end))}`);
        if (n <= 0) { this.#settle(p, null, n === -1 ? null : []); return; }
        p.arrayLeft = n;
        p.arrayItems = [];
        return;
      }
      this.#settle(p, null, parseRange(s, start, end));
    } catch (e) {
      // -ERR is per-command: connection stays usable. Protocol
      // garbage means the stream is desynced: kill the connection.
      if (e.kind === "server") this.#settle(p, e);
      else { this.#settle(p, e); this.#failAll(err("protocol", "beat: reply stream desynced")); }
    }
  }

  // One reply consumed for a general-path pipeline entry: results
  // fill in place, the entry leaves the FIFO only at the end.
  // -ERR is a per-command outcome; protocol garbage desyncs.
  #onPipeLine(p, s, start, end) {
    const pipe = p.pipe;
    try {
      if (pipe.arrayLeft > 0) {
        pipe.arrayItems.push(parseRange(s, start, end));
        if (--pipe.arrayLeft === 0) {
          pipe.results[pipe.idx++] = { ok: true, value: pipe.arrayItems };
          pipe.arrayItems = null;
        }
      } else if (s.charCodeAt(start) === 42) { // *n array reply
        const n = parseIntRange(s, start + 1, end);
        if (n < -1) throw err("protocol", `beat: bad array reply ${JSON.stringify(s.slice(start, end))}`);
        if (n <= 0) pipe.results[pipe.idx++] = { ok: true, value: n === -1 ? null : [] };
        else { pipe.arrayLeft = n; pipe.arrayItems = []; }
      } else {
        const value = parseRange(s, start, end); // parse before idx++: a throw must not skip a slot
        pipe.results[pipe.idx++] = { ok: true, value };
      }
      if (pipe.idx === pipe.results.length) this.#settle(p, null, pipe.results);
    } catch (e) {
      if (e.kind === "server") {
        pipe.results[pipe.idx++] = { ok: false, error: e };
        if (pipe.idx === pipe.results.length) this.#settle(p, null, pipe.results);
      } else {
        this.#settle(p, e);
        this.#failAll(err("protocol", "beat: reply stream desynced"));
      }
    }
  }

  #singleLine(s, start, end) {
    try {
      if (this.#singleArrayLeft > 0) {
        this.#singleArrayItems.push(parseRange(s, start, end));
        if (--this.#singleArrayLeft === 0) this.#settleSingle(null, this.#singleArrayItems);
        return;
      }
      if (s.charCodeAt(start) === 42) { // *n array reply
        const n = parseIntRange(s, start + 1, end);
        if (n < -1) throw err("protocol", `beat: bad array reply ${JSON.stringify(s.slice(start, end))}`);
        if (n <= 0) { this.#settleSingle(null, n === -1 ? null : []); return; }
        this.#singleArrayLeft = n;
        this.#singleArrayItems = [];
        return;
      }
      this.#settleSingle(null, parseRange(s, start, end));
    } catch (e) {
      if (e.kind === "server") this.#settleSingle(e);
      else { this.#settleSingle(e); this.#failAll(err("protocol", "beat: reply stream desynced")); }
    }
  }
  #settleSingle(e, value) {
    const resolve = this.#singleResolve, reject = this.#singleReject, map = this.#singleMap;
    this.#single = false;
    this.#singleResolve = null; this.#singleReject = null; this.#singleMap = null;
    this.#singleArrayLeft = 0; this.#singleArrayItems = null;
    this.#singleDeadline = 0;
    if (e) reject(e);
    else if (map) { try { resolve(map(value)); } catch (me) { reject(me); } }
    else resolve(value);
  }

  // Bulk pipeline collector: one object for the whole pipeline, no
  // per-command entry/closure/promise. Replies are parsed straight
  // into the results array in a single chunk loop with locals.
  // Returns: index to continue general parsing from (bulk finished
  // mid-chunk), -1 if closed/desynced, -2 if a partial line was
  // buffered and the chunk is fully consumed.
  #bulkData(s) {
    const b = this.#bulk;
    const results = b.results;
    let idx = b.idx, arrayLeft = b.arrayLeft, arrayItems = b.arrayItems;
    let start = 0;
    for (;;) {
      const nl = s.indexOf("\n", start);
      if (nl < 0) break;
      let end = nl;
      if (s.charCodeAt(end - 1) === 13) end--; // \r
      try {
        if (arrayLeft > 0) {
          arrayItems.push(parseRange(s, start, end));
          if (--arrayLeft === 0) {
            results[idx++] = { ok: true, value: arrayItems };
            arrayItems = null;
          }
        } else if (s.charCodeAt(start) === 42) { // *n
          const n = parseIntRange(s, start + 1, end);
          if (n < -1) throw err("protocol", `beat: bad array reply ${JSON.stringify(s.slice(start, end))}`);
          if (n <= 0) results[idx++] = { ok: true, value: n === -1 ? null : [] };
          else { arrayLeft = n; arrayItems = []; }
        } else {
          const value = parseRange(s, start, end); // parse before idx++: a throw must not skip a slot
          results[idx++] = { ok: true, value };
        }
      } catch (e) {
        if (e.kind === "server") { // per-command outcome, conn stays usable
          results[idx++] = { ok: false, error: e };
        } else {
          this.#bulk = null;
          b.reject(e);
          this.#failAll(err("protocol", "beat: reply stream desynced"));
          return -1;
        }
      }
      start = nl + 1;
      if (idx === results.length) {
        b.idx = idx;
        this.#bulkDone(b);
        return start; // remaining lines (queued ops) parse generally
      }
    }
    b.idx = idx; b.arrayLeft = arrayLeft; b.arrayItems = arrayItems;
    this.#buf = start ? flattenSlice(s, start, s.length) : s;
    if (this.#buf.length > 65536)
      this.#failAll(err("protocol", "beat: reply line too long"));
    return -2;
  }
  #bulkDone(b) {
    this.#bulk = null;
    b.resolve(b.results);
  }

  #settle(p, e, value) {
    if (this.#pending?.peek() === p) this.#pending.pop();
    else if (this.#pending) { const i = this.#pending.indexOf(p); if (i >= 0) this.#pending.removeAt(i); }
    if (p.cleanup) p.cleanup();
    if (e) p.reject(e);
    else if (p.map) {
      try { p.resolve(p.map(value)); } catch (me) { p.reject(me); }
    } else p.resolve(value);
  }

  #enqueue(line, opts, internal = false) {
    if (this.#closed || (this.#closing && !internal))
      return Promise.reject(err("closed", "beat: client closed"));
    if (opts?.signal?.aborted) return Promise.reject(err("canceled", "beat: canceled")); // sends nothing
    if (!this.#v2 && !internal && !opts?.signal && this.#idle) return this.#singleOp(line, opts, null);
    return new Promise((resolve, reject) => {
      this.#pushEntry(makeEntry(resolve, reject, null, line), opts);
    });
  }

  // Seq fast path: idle connection, no abort signal. One write,
  // no outbox/queue/flush machinery. A deadline (if any) rides
  // the shared timer; expiry kills the connection like the
  // general path (reply stream can no longer be trusted in sync).
  #singleOp(line, opts, map) {
    return new Promise((resolve, reject) => {
      this.#single = true;
      this.#singleResolve = resolve;
      this.#singleReject = reject;
      this.#singleMap = map;
      const timeoutMs = opts?.timeoutMs ?? this.#timeoutMs;
      if (timeoutMs > 0) {
        this.#singleDeadline = Date.now() + timeoutMs;
        this.#armTimer(this.#singleDeadline);
      }
      this.#sock.write(line); // write errors surface via socket 'error'
    });
  }

  // Shared entry wiring: deadline (shared timer), abort handling,
  // outbox queue.
  #pushEntry(p, opts, skipOutbox = false) {
    const timeoutMs = opts?.timeoutMs ?? this.#timeoutMs;
    if (timeoutMs > 0) {
      p.deadline = Date.now() + timeoutMs;
      this.#armTimer(p.deadline);
    }
    const signal = opts?.signal;
    if (signal) {
      p.onAbort = () => {
        if (!p.written) {
          // Still in outbox: remove, connection stays usable.
          const i = this.#pending?.indexOf(p) ?? -1;
          if (i >= 0) this.#pending.removeAt(i);
          const j = this.#outbox ? this.#outbox.indexOf(p) : -1;
          if (j >= 0) this.#outbox.splice(j, 1);
          if (p.cleanup) p.cleanup();
          p.reject(err("canceled", "beat: canceled"));
        } else {
          this.#failAll(err("canceled", "beat: canceled"));
        }
      };
      signal.addEventListener("abort", p.onAbort, { once: true });
    }
    if (signal) // deadline alone needs no cleanup: the shared timer rescans
      p.cleanup = () => { if (p.onAbort) signal.removeEventListener("abort", p.onAbort); };
    (this.#pending ??= new Ring()).push(p);
    if (skipOutbox) return;
    (this.#outbox ??= []).push(p);
    if (!this.#single && !this.#bulk && this.#pending.count === 1) {
      this.#flush(); // idle connection: write now, no tick delay
    } else if (!this.#flushScheduled) {
      this.#flushScheduled = true;
      queueMicrotask(() => this.#flush()); // coalesce concurrent burst
    }
  }

  #flush() {
    this.#flushScheduled = false;
    const batch = this.#outbox;
    if (this.#closed || !batch || batch.length === 0) return;
    let payload;
    if (batch.length === 1) payload = batch[0].line;
    else if (this.#v2) {
      let total = 0;
      for (const p of batch) total += p.line.length;
      payload = Buffer.allocUnsafe(total);
      let o = 0;
      for (const p of batch) { p.line.copy(payload, o); o += p.line.length; }
    }
    else {
      payload = "";
      for (const p of batch) payload += p.line;
    }
    for (const p of batch) p.written = true;
    batch.length = 0; // reuse the outbox array
    this.#sock.write(payload); // write errors surface via socket 'error'
  }

  #lineFor(c) {
    if (this.#v2) return buildFrame(c); // validates; throws invalid_token
    const last = this.#lastLine;
    if (last && last.name === c.name && last.args.length === c.args.length) {
      let same = true;
      for (let i = 0; i < c.args.length; i++)
        if (last.args[i] !== c.args[i]) { same = false; break; }
      if (same) return last.line; // already validated when built
    }
    const line = buildLine(c); // validates; throws invalid_token
    this.#lastLine = { name: c.name, args: c.args, line };
    return line;
  }

  /** Generic command: any protocol verb, typed reply (+/$/:/*). */
  command(name, ...args) {
    // Opts go through commandOpts; keep this signature clean for speed.
    for (let i = 0; i < args.length; i++)
      if (typeof args[i] !== "string" && !Buffer.isBuffer(args[i]) && !(args[i] instanceof Uint8Array))
        args[i] = String(args[i]);
    try { return this.#enqueue(this.#lineFor({ name, args })); }
    catch (e) { return Promise.reject(e); }
  }
  commandOpts(c, opts) {
    try { return this.#enqueue(this.#lineFor(c), opts); }
    catch (e) { return Promise.reject(e); }
  }

  /**
   * Pipeline: all commands validated first (invalid token anywhere =>
   * nothing sent), one write, per-command results in order:
   * [{ok:true,value} | {ok:false,error}]. Transport failure rejects
   * the whole pipeline (results before the failure are lost to the
   * caller — check error.kind; writes may or may not have applied).
   * Every path is one pending entry/collector for the whole
   * pipeline (idle bulk, HELLO 2 framed, or queued/signal general
   * FIFO), replies filling results in place; repeated shapes reuse
   * the prebuilt payload after a flat snapshot compare (or, for a
   * reused Batch, a version check with no compare at all).
   */
  pipeline(cmds, opts) { return this.#pipeline(cmds, opts, null); }
  pipelineBatch(batch, opts) { return this.#pipeline(batch.cmds, opts, batch); }
  #pipeline(cmds, opts, batch) {
    let payload;
    const cached = this.#pipeCache;
    if (batch && cached && cached.batch === batch && cached.version === batch.version) {
      // Same Batch, unmutated since cached (version bumps on add/reset):
      // payload is exact, no per-command compare.
      payload = cached.payload;
    } else if (cached && cached.count === cmds.length && flatEqual(cached.flat, cmds)) {
      payload = cached.payload;
      if (batch) { cached.batch = batch; cached.version = batch.version; }
    } else {
      try {
        // Validate all before sending; build payload + flat
        // snapshot [name, argc, args...] in one pass.
        const parts = new Array(cmds.length);
        const flat = [];
        for (let i = 0; i < cmds.length; i++) {
          const c = cmds[i];
          parts[i] = this.#lineFor(c); // throws invalid_token
          flat.push(c.name, c.args.length);
          for (let j = 0; j < c.args.length; j++) flat.push(c.args[j]);
        }
        payload = this.#v2 ? Buffer.concat(parts) : parts.join("");
        this.#pipeCache = {
          flat, count: cmds.length, payload,
          batch: batch ?? null, version: batch ? batch.version : -1,
        };
      } catch (e) { return Promise.reject(e); }
    }
    if (this.#closed || this.#closing) return Promise.reject(err("closed", "beat: client closed"));
    if (opts?.signal?.aborted) return Promise.reject(err("canceled", "beat: canceled"));
    if (cmds.length === 0) return Promise.resolve([]);
    if (!this.#v2 && !opts?.signal && this.#idle) {
      // Bulk fast path: one collector object, one write, replies
      // parsed straight into the results array in a chunk loop.
      return new Promise((resolve, reject) => {
        const b = { resolve, reject, results: new Array(cmds.length), idx: 0, arrayLeft: 0, arrayItems: null, deadline: 0 };
        this.#bulk = b;
        const timeoutMs = opts?.timeoutMs ?? this.#timeoutMs;
        if (timeoutMs > 0) {
          b.deadline = Date.now() + timeoutMs;
          this.#armTimer(b.deadline);
        }
        this.#sock.write(payload);
      });
    }
    // General path (HELLO 2 framed, queued behind in-flight ops,
    // or abort signal): still ONE pending entry for the whole
    // pipeline — replies fill results[idx++] in place
    // (#onPipeLine / #onPipeFrame), one deadline, one abort
    // listener, no per-command entry/closure.
    return new Promise((done, fail) => {
      const entry = makeEntry(done, fail, null, "");
      entry.written = true;
      entry.pipe = { results: new Array(cmds.length), idx: 0, arrayLeft: 0, arrayItems: null };
      this.#pushEntry(entry, opts, true); // skipOutbox: payload written below
      this.#flush(); // queued concurrent ops first: wire order = pending order
      this.#sock.write(payload); // one write, prebuilt for repeated shapes
    });
  }

  // ------------------------------------------------------ typed helpers
  // Fast paths: per-verb prepared-line cache, no cmd object, reply
  // mapped in settle (no extra promise layer).
  #op0(name, opts, map) {
    if (this.#v2) {
      const p = this.commandOpts(cmd(name), opts);
      return map ? p.then(map) : p;
    }
    return this.#enqueueMapped(`${name}\n`, opts, map);
  }
  #op3(name, a, b, c, opts, map) {
    // Three-arg verbs (hash): generic path, v1 line or v2 frame.
    const p = this.commandOpts(cmd(name, a, b, c), opts);
    return map ? p.then(map) : p;
  }
  #op1(name, a, opts, map) {
    if (this.#v2) {
      const p = this.commandOpts(cmd(name, a), opts);
      return map ? p.then(map) : p;
    }
    const slot = this.#fastCache?.[name];
    let line;
    if (slot && slot.a === a && slot.b === undefined) line = slot.line;
    else {
      if (!validToken(a)) return Promise.reject(invalidToken());
      line = `${name} ${a}\n`;
      (this.#fastCache ??= Object.create(null))[name] = { a, b: undefined, line };
    }
    return this.#enqueueMapped(line, opts, map);
  }
  #op2(name, a, b, opts, map) {
    if (this.#v2) {
      const p = this.commandOpts(cmd(name, a, b), opts);
      return map ? p.then(map) : p;
    }
    if (typeof b !== "string") b = String(b);
    const slot = this.#fastCache?.[name];
    let line;
    if (slot && slot.a === a && slot.b === b) line = slot.line;
    else {
      if (!validToken(a) || !validToken(b, name === "SET" || name === "PUBLISH" ? 4096 : 256)) return Promise.reject(invalidToken());
      line = `${name} ${a} ${b}\n`;
      (this.#fastCache ??= Object.create(null))[name] = { a, b, line };
    }
    return this.#enqueueMapped(line, opts, map);
  }
  #enqueueMapped(line, opts, map) {
    if (this.#closed || this.#closing) return Promise.reject(err("closed", "beat: client closed"));
    if (opts?.signal?.aborted) return Promise.reject(err("canceled", "beat: canceled"));
    if (!this.#v2 && !opts?.signal && this.#idle) return this.#singleOp(line, opts, map ?? null);
    return new Promise((resolve, reject) => {
      this.#pushEntry(makeEntry(resolve, reject, map ?? null, line), opts);
    });
  }

  ping(opts) { return this.#op0("PING", opts, TO_PONG); }
  /** -> string value, or null when missing. Counters read as decimal. */
  get(key, opts) {
    if (!this.#v2 && !opts && !this.#closed && !this.#closing && this.#idle) {
      let line = this.#hotGetLine;
      if (key !== this.#hotGetKey) {
        if (sharedLine.getKey === key) line = sharedLine.getLine;
        else {
          if (!validToken(key)) return Promise.reject(invalidToken());
          line = `GET ${key}\n`;
          sharedLine.getKey = key; sharedLine.getLine = line;
        }
        this.#hotGetKey = key; this.#hotGetLine = line;
      }
      return this.#singleOp(line, undefined, null);
    }
    return this.#op1("GET", key, opts);
  }
  set(key, value, opts) {
    if (this.#v2) return this.#op2("SET", key, value, opts, TO_VOID);
    if (!opts && !this.#closed && !this.#closing && this.#idle) {
      let line = this.#hotSetLine;
      if (key !== this.#hotSetKey || value !== this.#hotSetVal) {
        if (sharedLine.setKey === key && sharedLine.setVal === value) line = sharedLine.setLine;
        else {
          const v = String(value);
          if (!validToken(key) || !validToken(v, 4096)) return Promise.reject(invalidToken());
          line = `SET ${key} ${v}\n`;
          sharedLine.setKey = key; sharedLine.setVal = value; sharedLine.setLine = line;
        }
        this.#hotSetKey = key; this.#hotSetVal = value; this.#hotSetLine = line;
      }
      return this.#singleOp(line, undefined, TO_VOID);
    }
    return this.#op2("SET", key, value, opts, TO_VOID);
  }
  /** -> true when the key existed. */
  del(key, opts) { return this.#op1("DEL", key, opts, TO_BOOL); }
  /** -> new counter total (number; exact up to 2^53). */
  incr(key, opts) {
    if (!this.#v2 && !opts && !this.#closed && !this.#closing && this.#idle) {
      let line = this.#hotIncrLine;
      if (key !== this.#hotIncrKey) {
        if (sharedLine.incrKey === key) line = sharedLine.incrLine;
        else {
          if (!validToken(key)) return Promise.reject(invalidToken());
          line = `INCR ${key}\n`;
          sharedLine.incrKey = key; sharedLine.incrLine = line;
        }
        this.#hotIncrKey = key; this.#hotIncrLine = line;
      }
      return this.#singleOp(line, undefined, null);
    }
    return this.#op1("INCR", key, opts);
  }
  addSet(key, member, opts) { return this.#op2("ADDSET", key, member, opts, TO_VOID); }
  hasSet(key, member, opts) { return this.#op2("HASSET", key, member, opts, TO_BOOL); }
  // Newer commands. If the server build lacks one it replies -ERR,
  // surfaced as ServerError (kind "server") — never faked locally.
  delSet(key, member, opts) { return this.#op2("DELSET", key, member, opts, TO_BOOL); }
  /** EXPIRE key seconds -> true when the key existed (accepts :0/:1 or +OK). */
  expire(key, seconds, opts) {
    if (!Number.isInteger(seconds)) return Promise.reject(invalidToken());
    return this.#op2("EXPIRE", key, seconds, opts, TO_EXPIRE);
  }
  /** PUBLISH channel message -> receiver count (0 when server replies +OK). */
  publish(channel, message, opts) { return this.#op2("PUBLISH", channel, message, opts, TO_PUBLISH); }
  /** CARD key -> set cardinality. */
  card(key, opts) { return this.#op1("CARD", key, opts); }
  /** MEMBERS key -> string[]. Accepts *n array, $-1 (empty), or a
   *  space/comma-joined $ reply, so either wire shape works. */
  members(key, opts) { return this.#op1("MEMBERS", key, opts, TO_MEMBERS); }
  /** INCRBY key delta -> new total. Delta may be negative. */
  incrBy(key, delta, opts) {
    // NaN/Infinity/floats are valid *tokens* but not valid deltas:
    // sending one earns a non-integer reply and desyncs the client.
    if (!Number.isInteger(delta)) return Promise.reject(invalidToken());
    return this.#op2("INCRBY", key, delta, opts);
  }
  /** DECR key -> new counter total. */
  decr(key, opts) { return this.#op1("DECR", key, opts); }
  /** HSET key field value -> true when the field is new. */
  hset(key, field, value, opts) { return this.#op3("HSET", key, field, value, opts, TO_BOOL); }
  /** HGET key field -> value (Buffer with protocol 2) or null. */
  hget(key, field, opts) { return this.#op2("HGET", key, field, opts); }
  /** HDEL key field -> true when the field was removed. */
  hdel(key, field, opts) { return this.#op2("HDEL", key, field, opts, TO_BOOL); }
  /** HGETALL key -> {field: value} object ({} when absent). */
  async hgetAll(key, opts) {
    const items = await this.#op1("HGETALL", key, opts);
    const out = {};
    if (Array.isArray(items)) {
      for (let i = 0; i + 1 < items.length; i += 2) {
        const f = Buffer.isBuffer(items[i]) ? items[i].toString("utf8") : items[i];
        out[f] = items[i + 1];
      }
    }
    return out;
  }
  /** HLEN key -> field count. */
  hlen(key, opts) { return this.#op1("HLEN", key, opts); }
  /** HINCRBY key field delta -> exact new field value. */
  hincrBy(key, field, delta, opts) {
    if (!Number.isInteger(delta)) return Promise.reject(invalidToken());
    return this.#op3("HINCRBY", key, field, delta, opts);
  }
  /** CHANNELS [pattern] -> sorted channel names with exact
   *  subscribers (local + peers' announced). */
  channels(pattern, opts) {
    if (pattern === undefined || pattern === null)
      return this.#op0("CHANNELS", opts, TO_MEMBERS);
    return this.#op1("CHANNELS", pattern, opts, TO_MEMBERS);
  }

}

// ------------------------------------------------------------ subscribe
/**
 * Dedicated SUBSCRIBE connection (pub/sub pushes would desync a
 * request/response client, so this never shares one).
 *   const sub = await subscribe({host, port}, "chan", (msg, channel) => {...});
 *   for await (const {channel, message} of sub) {...}
 *   await sub.close();
 * Push lines understood: "! <channel> <message>" (docs/protocol.md),
 * "$<message>", "<channel> <message>". The subscribe ack
 * (+OK/+SUBSCRIBED/:n) is consumed, not delivered.
 */
export async function subscribe(opts, channel, onMessage) {
  if (!validToken(channel)) throw invalidToken();
  const o = normalizeOpts(opts);
  const sub = new Subscription(o, channel, onMessage);
  await sub._open();
  return sub;
}

class Subscription {
  #sock = null; #buf = ""; #acked = false; #closed = false;
  #v2 = false; #frameBuf = Buffer.alloc(0); #helloDone = false;
  #ackResolve = null; #ackReject = null; #ackTimer = null;
  #waiters = []; #wHead = 0; #queue = []; #qHead = 0;
  #opts; #channel; #onMessage; #endError = null;
  // Head-index queues: shift() is O(backlog) per delivery.
  #nextWaiter() {
    if (this.#wHead >= this.#waiters.length) return undefined;
    const w = this.#waiters[this.#wHead];
    this.#waiters[this.#wHead++] = undefined;
    if (this.#wHead === this.#waiters.length) { this.#waiters.length = 0; this.#wHead = 0; }
    return w;
  }
  constructor(opts, channel, onMessage) {
    this.#opts = opts; this.#channel = channel; this.#onMessage = onMessage;
  }
  get closed() { return this.#closed; }
  _open() {
    const { host, port, timeoutMs, tls: tlsOpts, localAddress } = this.#opts;
    return new Promise((resolve, reject) => {
      const sock = tlsOpts
        ? tls.connect({ host, port, localAddress, servername: tlsOpts.servername ?? (net.isIP(host) ? undefined : host), ...tlsOpts })
        : net.connect({ host, port, localAddress });
      sock.setNoDelay(true);
      this.#sock = sock;
      // subscribe() resolves only on the server ack: a server without
      // SUBSCRIBE replies -ERR, and that must reject, not hand back a
      // dead subscription. The deadline covers connect + ack.
      const timer = timeoutMs > 0 ? setTimeout(() => { sock.destroy(); reject(err("timeout", "beat: subscribe timeout")); }, timeoutMs) : null;
      timer?.unref?.();
      this.#ackTimer = timer;
      this.#ackResolve = () => { clearTimeout(timer); resolve(); };
      this.#ackReject = (e) => { clearTimeout(timer); reject(e); };
      let opened = false;
      sock.once("error", (e) => {
        if (!opened) { clearTimeout(timer); reject(err(tlsOpts ? "tls" : "io", `beat: ${e.message}`, e)); }
        else if (!this.#acked) this.#ackReject?.(err("io", `beat: io error: ${e.message}`, e));
        else this.#end(err("io", `beat: io error: ${e.message}`, e));
      });
      sock.once(tlsOpts ? "secureConnect" : "connect", () => {
        opened = true;
        if (this.#opts.protocol === 2) sock.write("HELLO 2\n");
        else sock.write(`${this.#opts.pattern ? "PSUBSCRIBE" : "SUBSCRIBE"} ${this.#channel}\n`);
      });
      sock.on("data", (d) => {
        if (this.#v2) return this.#onFrameData(d);
        const chunk = d.toString("latin1");
        const s = this.#buf ? this.#buf + chunk : chunk;
        let start = 0;
        for (;;) {
          const nl = s.indexOf("\n", start);
          if (nl < 0) break;
          let end = nl;
          if (end > start && s.charCodeAt(end - 1) === 13) end--; // \r\n
          const line = s.slice(start, end);
          start = nl + 1;
          this.#onLine(line);
        }
        this.#buf = start < s.length ? s.slice(start) : "";
      });
      sock.on("close", () => { if (!this.#acked) this.#ackReject?.(err("io", "beat: connection closed by peer")); this.#end(); });
    });
  }
  #onFrameData(d) {
    let buf = this.#frameBuf.length ? Buffer.concat([this.#frameBuf, d]) : d;
    for (;;) {
      if (buf.length < 4) break;
      const payloadLen = buf.readUInt32BE(0);
      if (payloadLen === 0 || payloadLen > 268435456) {
        this.#end(err("protocol", "beat: reply frame too large"));
        this.#sock?.destroy();
        return;
      }
      if (buf.length < 4 + payloadLen) break;
      const payload = buf.subarray(4, 4 + payloadLen);
      buf = buf.subarray(4 + payloadLen);
      const type = payload[0];
      const body = payload.subarray(1);
      if (type === 33) { // ! delivery
        const chanLen = body.readUInt32BE(0);
        const channel = body.subarray(4, 4 + chanLen).toString("utf8");
        const msgLen = body.readUInt32BE(4 + chanLen);
        const message = Buffer.from(body.subarray(8 + chanLen, 8 + chanLen + msgLen));
        const item = { channel, message };
        this.#onMessage?.(message, channel);
        const w = this.#nextWaiter();
        if (w) w.resolve({ value: item, done: false });
        else this.#queue.push(item);
      } else if (type === 43 && !this.#acked) { // +OK n ack
        this.#acked = true;
        this.#ackResolve?.();
      } else if (type === 45) {
        const text = body.toString("utf8");
        const e = new ServerError(text.startsWith("ERR ") ? text.slice(4) : text);
        if (!this.#acked) this.#ackReject?.(e);
        this.#end(e); this.#sock?.destroy(); return;
      }
      // other frames (unsubscribe ack) are consumed silently
    }
    this.#frameBuf = buf.length && buf.byteOffset + buf.length < buf.buffer.byteLength
      ? Buffer.from(buf) : buf;
  }
  #onLine(line) {
    if (this.#opts.protocol === 2 && !this.#helloDone) {
      if (line === "+HELLO 2") {
        this.#helloDone = true;
        this.#v2 = true;
        const verb = this.#opts.pattern ? "PSUBSCRIBE" : "SUBSCRIBE";
        this.#sock.write(buildFrame(cmd(verb, this.#channel)));
        return;
      }
      const e = line.startsWith("-ERR")
        ? new ServerError(line.slice(4).replace(/^ /, ""))
        : err("protocol", `beat: expected +HELLO 2, got ${JSON.stringify(line)}`);
      this.#ackReject?.(e);
      this.#end(e); this.#sock?.destroy();
      return;
    }
    if (!this.#acked) {
      if (line.startsWith("-ERR")) {
        const e = new ServerError(line.slice(4).replace(/^ /, ""));
        this.#ackReject?.(e);
        this.#end(e); this.#sock?.destroy(); return;
      }
      this.#acked = true; // +OK / +SUBSCRIBED / :n ack
      this.#ackResolve?.();
      if (line.startsWith("+MSG") || line.startsWith("MSG ")) this.#deliver(line);
      return;
    }
    this.#deliver(line);
  }
  #deliver(line) {
    // Manual token scan, no regex: three anchored matches per
    // push allocated match arrays on the delivery hot path.
    // Shapes, in order: "! chan msg", "+MSG chan msg" /
    // "MSG chan msg", "chan msg", "$msg" / "+msg", else the
    // whole line as message on the subscribed channel.
    let channel = this.#channel, message = line;
    const twoTokens = (from) => {
      const sp = line.indexOf(" ", from);
      if (sp <= from || sp === line.length - 1) return false;
      if (line.indexOf(" ", sp + 1) >= 0) return false;
      channel = line.slice(from, sp);
      message = line.slice(sp + 1);
      return true;
    };
    if (line.startsWith("! ")) { if (!twoTokens(2)) twoTokens(0); }
    else if (line.startsWith("+MSG ")) { if (!twoTokens(5)) twoTokens(0); }
    else if (line.startsWith("MSG ")) { if (!twoTokens(4)) twoTokens(0); }
    else if (!twoTokens(0) && (line[0] === "$" || line[0] === "+"))
      message = line.slice(1);
    const item = { channel, message };
    this.#onMessage?.(message, channel);
    const w = this.#nextWaiter();
    if (w) w.resolve({ value: item, done: false });
    else this.#queue.push(item);
  }
  #end(e) {
    if (this.#closed) return;
    this.#closed = true;
    for (let i = this.#wHead; i < this.#waiters.length; i++) {
      const w = this.#waiters[i];
      if (e) w.reject(e); else w.resolve({ value: undefined, done: true });
    }
    this.#endError = e;
  }
  async close() {
    if (this.#closed) return;
    if (!this.#acked) this.#ackReject?.(err("closed", "beat: subscription closed"));
    try {
      if (this.#v2) {
        const verb = this.#opts.pattern ? "PUNSUBSCRIBE" : "UNSUBSCRIBE";
        this.#sock?.write(buildFrame(cmd(verb, this.#channel)));
      } else {
        this.#sock?.write(`${this.#opts.pattern ? "PUNSUBSCRIBE" : "UNSUBSCRIBE"} ${this.#channel}\n`);
      }
    } catch {}
    this.#end();
    this.#sock?.destroy();
  }
  [Symbol.asyncIterator]() {
    return {
      next: () => {
        if (this.#qHead < this.#queue.length) {
          const value = this.#queue[this.#qHead];
          this.#queue[this.#qHead++] = undefined;
          if (this.#qHead === this.#queue.length) { this.#queue.length = 0; this.#qHead = 0; }
          return Promise.resolve({ value, done: false });
        }
        if (this.#closed) {
          return this.#endError ? Promise.reject(this.#endError)
            : Promise.resolve({ value: undefined, done: true });
        }
        return new Promise((resolve, reject) => this.#waiters.push({ resolve, reject }));
      },
      return: async () => { await this.close(); return { value: undefined, done: true }; },
    };
  }
}

// ------------------------------------------------------------------ pool
/**
 * Bounded pool, exclusive checkout (twin of Go Pool).
 * Broken clients are discarded on release and replaced lazily;
 * the pool never retries an operation.
 */
export class Pool {
  #idle = []; #waiters = []; #wHead = 0; #checkedOut = 0; #out = new Set(); #closed = false; #opts;
  constructor(opts = {}) {
    this.#opts = {
      size: opts.size > 0 ? opts.size : 8,
      prewarm: !!opts.prewarm,
      pingOnAcquire: !!opts.pingOnAcquire,
      dial: opts.dial ?? null,
      clientOpts: normalizeOpts(opts),
    };
  }
  static async create(opts) {
    const p = new Pool(opts);
    if (p.#opts.prewarm) {
      try {
        for (let i = 0; i < p.#opts.size; i++) p.#idle.push(await p.#dial());
      } catch (e) { await p.close(); throw e; }
    }
    return p;
  }
  get size() { return this.#opts.size; }
  get idle() { return this.#idle.length; }
  async #dial() {
    return this.#opts.dial ? this.#opts.dial() : Client.connect(this.#opts.clientOpts);
  }
  async acquire(opts = {}) {
    if (this.#closed) throw err("closed", "beat: pool closed");
    if (opts.signal?.aborted) throw err("canceled", "beat: canceled");
    // Fast path: idle client or room to dial.
    if (this.#idle.length || this.#checkedOut + this.#idle.length < this.#opts.size) {
      this.#checkedOut++;
      try { const c = await this.#checkout(); this.#out.add(c); return c; }
      catch (e) { this.#checkedOut--; this.#wake(); throw e; }
    }
    if (opts.tryOnly) throw err("pool_exhausted", "beat: pool exhausted");
    return new Promise((resolve, reject) => {
      const w = { resolve, reject, cleanup: () => {} };
      if (opts.timeoutMs > 0) {
        w.timer = setTimeout(() => { this.#removeWaiter(w); reject(err("timeout", "beat: pool acquire timeout")); }, opts.timeoutMs);
        w.timer.unref?.();
      }
      if (opts.signal) {
        w.onAbort = () => { this.#removeWaiter(w); reject(err("canceled", "beat: canceled")); };
        opts.signal.addEventListener("abort", w.onAbort, { once: true });
      }
      w.cleanup = () => {
        if (w.timer) clearTimeout(w.timer);
        if (opts.signal && w.onAbort) opts.signal.removeEventListener("abort", w.onAbort);
      };
      this.#waiters.push(w);
    });
  }
  #removeWaiter(w) {
    const i = this.#waiters.indexOf(w, this.#wHead);
    if (i >= 0) this.#waiters.splice(i, 1);
    w.cleanup();
  }
  async #checkout() {
    let c = this.#idle.pop();
    if (c?.closed) { await c.close().catch(() => {}); c = null; }
    if (c && this.#opts.pingOnAcquire) {
      try { await c.ping(); } catch { await c.close().catch(() => {}); c = null; }
    }
    return c ?? this.#dial();
  }
  tryAcquire(opts = {}) { return this.acquire({ ...opts, tryOnly: true }); }
  release(c) {
    // Double/foreign release would idle one client twice and hand the
    // same connection to two callers; ignore anything not checked out.
    if (!c || !this.#out.delete(c)) return;
    this.#checkedOut--;
    if (this.#closed || c.closed) { c.close().catch(() => {}); }
    else this.#idle.push(c);
    this.#wake();
  }
  #wake() {
    // Head-index waiter queue: shift() per wake is O(waiters).
    while (!this.#closed && this.#wHead < this.#waiters.length &&
           (this.#idle.length || this.#checkedOut + this.#idle.length < this.#opts.size)) {
      const w = this.#waiters[this.#wHead];
      this.#waiters[this.#wHead++] = undefined;
      if (this.#wHead === this.#waiters.length) { this.#waiters.length = 0; this.#wHead = 0; }
      w.cleanup();
      this.#checkedOut++;
      this.#checkout().then(
        (c) => { this.#out.add(c); w.resolve(c); },
        (e) => { this.#checkedOut--; this.#wake(); w.reject(e); });
    }
  }
  /** Ergonomic default: acquire, run fn(client), release. */
  async do(fn, opts) {
    const c = await this.acquire(opts);
    try { return await fn(c); } finally { this.release(c); }
  }
  async close() {
    if (this.#closed) return;
    this.#closed = true;
    for (let i = this.#wHead; i < this.#waiters.length; i++) {
      const w = this.#waiters[i]; w.cleanup(); w.reject(err("closed", "beat: pool closed"));
    }
    this.#waiters.length = 0; this.#wHead = 0;
    await Promise.all(this.#idle.splice(0).map((c) => c.close().catch(() => {})));
    // Checked-out clients close on release.
  }
}

// --------------------------------------------------------------- backoff
export function defaultBackoff() {
  return { maxAttempts: 5, initialMs: 100, maxMs: 5000, multiplier: 2, jitter: 0.25 };
}
function normalizeBackoff(b = {}) {
  return {
    maxAttempts: Math.max(1, b.maxAttempts ?? 1),
    initialMs: b.initialMs > 0 ? b.initialMs : 100,
    maxMs: b.maxMs > 0 ? b.maxMs : 5000,
    multiplier: b.multiplier >= 1 ? b.multiplier : 2,
    jitter: Math.min(1, Math.max(0, b.jitter ?? 0)),
    onRetry: b.onRetry,
  };
}
async function dialWithBackoff(opts, policy, dialFn) {
  const b = normalizeBackoff(policy);
  let delay = b.initialMs;
  for (let attempt = 1; ; attempt++) {
    try { return await dialFn(); }
    catch (e) {
      if (attempt >= b.maxAttempts || !dialRetryable(e)) throw e;
      let d = Math.min(delay, b.maxMs);
      if (b.jitter > 0) d *= 1 - b.jitter + 2 * b.jitter * Math.random();
      b.onRetry?.(attempt, e, d);
      await new Promise((r) => setTimeout(r, d));
      if (opts.signal?.aborted) throw err("canceled", "beat: canceled");
      delay *= b.multiplier;
    }
  }
}
/** Connect, retrying dial failures only (IO/timeout), bounded backoff. */
export function connectWithBackoff(opts = {}, backoff = defaultBackoff()) {
  const o = normalizeOpts(opts);
  return dialWithBackoff(o, backoff, () => Client.connect(o));
}
export function connect(opts) { return Client.connect(opts); }

function normalizeOpts(opts = {}) {
  // Accept "host:port" string, {addr:"host:port"}, or {host, port}.
  if (typeof opts === "string") opts = { addr: opts };
  let { host = "127.0.0.1", port = 5555 } = opts;
  if (opts.addr) {
    const m = opts.addr.match(/^\[(.+)\]:(\d+)$/); // [::1]:5555
    if (m) { host = m[1]; port = Number(m[2]); }
    else {
      const i = opts.addr.lastIndexOf(":");
      host = opts.addr.slice(0, i);
      port = Number(opts.addr.slice(i + 1));
    }
  }
  return {
    host, port,
    timeoutMs: opts.timeoutMs ?? 0, // 0 = no timeout (Go parity)
    tls: opts.tls ?? null, // {ca, cert, key, servername, rejectUnauthorized}
    signal: opts.signal ?? null,
    protocol: opts.protocol === 2 ? 2 : 1, // 2 = HELLO 2 binary framing
    pattern: !!opts.pattern, // subscribe(): PSUBSCRIBE glob
    // Source address to bind before connecting. Many-connection
    // clients spread across loopback aliases (127.0.0.1..8) to get
    // a fresh ephemeral-port space per source IP.
    localAddress: opts.localAddress ?? undefined,
  };
}
export default { Client, Pool, Batch, connect, connectWithBackoff, subscribe, cmd, kind, dialRetryable, BeatError, ServerError };
