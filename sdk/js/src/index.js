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
//
// Ownership and bounds (public contract): the caller owns every
// command/batch object and may mutate it between calls — cached
// payloads are snapshot-compared, never trusted by identity or
// version, so a mutation is always seen. The SDK owns in-flight
// entries until they settle. In-flight work is bounded by
// maxPending slots (default 16384; a pipeline counts one slot per
// sub-command): excess calls reject immediately with kind
// "overloaded" and send nothing, instead of queueing unbounded
// promises. maxPending: 0 opts out explicitly. Subscription
// iterator queues are bounded by maxQueue (default 1024).

import net from "node:net";
import tls from "node:tls";

// ---------------------------------------------------------------- errors
// Taxonomy in lockstep with the Python SDK's kind strings.
export class BeatError extends Error {
  constructor(kind, message, cause) {
    super(message);
    this.name = "BeatError";
    this.kind = kind; // invalid_token|server|io|timeout|closed|protocol|pool_exhausted|overloaded|tls|canceled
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
  if (typeof t === "number") {
    if (!Number.isFinite(t)) return false; // NaN/Infinity are not tokens
    t = String(t);
  }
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
      if (Buffer.isBuffer(x)) return x.toString("utf8");
      throw err("protocol", `beat: unexpected MEMBERS reply ${JSON.stringify(v)}`);
    });
  }
  if (typeof v === "string") return v === "" ? [] : v.split(/[ ,]+/).filter(Boolean);
  throw err("protocol", `beat: unexpected MEMBERS reply ${JSON.stringify(v)}`);
};
// One entry shape everywhere (single hidden class): the reply loop
// touches resolve/reject/map/arrayLeft on every op.
function makeEntry(resolve, reject, map, line, slots = 1) {
  return { resolve, reject, map, line, written: false, arrayLeft: 0, arrayItems: null, cleanup: null, deadline: 0, onAbort: null, pipe: null, slots };
}
const overloadedErr = (max) =>
  err("overloaded", `beat: maxPending ${max} reached; call rejected, nothing sent (retry after in-flight work settles, or raise maxPending)`);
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
  // Buffer/Uint8Array args pass through (rejected by v1 line validation).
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
  // Caller-owned and freely mutable, including batch.cmds and
  // cmds[i].args in place: pipelineBatch snapshot-compares the
  // cached payload against the current commands on every call, so
  // no mutation can resend a stale payload. version bumps on
  // add/reset and is kept as a change hint for callers; it is
  // never trusted as a cache key on its own.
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
    let a = c.args[i];
    if (typeof a === "number") {
      if (!Number.isFinite(a)) throw invalidToken();
      a = String(a);
    }
    // SET value / PUBLISH message may be 1-4096 bytes (docs/protocol.md);
    // every other token is 1-256.
    const max = (c.name === "SET" || c.name === "PUBLISH" || c.name === "HSET") && i === c.args.length - 1 ? 4096 : 256;
    if (!validToken(a, max)) throw invalidToken();
    line += " " + a;
  }
  return line + "\n";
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
  #maxPending;
  #pendingSlots = 0; // admitted in-flight slots (pipeline = sub-op count)
  #reconnecting = null; #closePromise = null;

  constructor(opts) { this.#opts = opts; this.#timeoutMs = opts.timeoutMs; this.#maxPending = opts.maxPending; }
  get #idle() { return !this.#single && !this.#bulk && !this.#pending?.count; }
  get closed() { return this.#closed || this.#closing; }
  /** In-flight slots admitted against maxPending (0 when idle). */
  get pendingCount() { return this.#pendingSlots; }
  // Admission is the backpressure gate: reserve n slots or reject
  // before anything is queued or written. Release is idempotent
  // per holder (slots zeroed) so settle/teardown races cannot
  // double-release and silently raise the effective cap.
  #admit(n) {
    if (this.#maxPending > 0 && this.#pendingSlots + n > this.#maxPending) return false;
    this.#pendingSlots += n;
    return true;
  }
  #release(holder) {
    if (holder?.slots) { this.#pendingSlots -= holder.slots; holder.slots = 0; }
  }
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
        signal?.removeEventListener("abort", onAbort);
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
        sock.on("data", (d) => this.#onData(d));
        sock.on("error", (e) => this.#failAll(err("io", `beat: io error: ${e.message}`, e)));
        sock.on("close", () => {
          if (!this.#closed) this.#failAll(err("io", "beat: connection closed by peer"));
        });

          settled = true;
          clearTimeout(timer);
          signal?.removeEventListener("abort", onAbort);
          resolve();
      });
    });
  }

  // Redial in place with the original options, bounded dial backoff.
  // Does NOT replay the failed operation: re-issuing is the caller's
  // call (idempotent SET/GET yes; INCR/DEL need a check first).
  reconnect(backoff = defaultBackoff()) {
    // Concurrent reconnects share one redial; two racing dials
    // would leak a socket and split the pending queue.
    if (this.#reconnecting) return this.#reconnecting;
    this.#closePromise = null;
    this.#reconnecting = (async () => {
      this.#teardown(err("closed", "beat: client closed"));
      this.#sock?.destroy();
      this.#sock = null;
      await dialWithBackoff(this.#opts, backoff, async () => { await this.#dial(); return this; });
      return this;
    })().finally(() => { this.#reconnecting = null; });
    return this.#reconnecting;
  }

  close() {
    if (this.#closePromise) return this.#closePromise; // concurrent close shares
    this.#closePromise = this.#closeOnce();
    return this.#closePromise;
  }
  async #closeOnce() {
    if (this.#reconnecting) await this.#reconnecting.catch(() => {});
    if (this.#closed) { this.#sock?.destroy(); return; }
    this.#closing = true; // closed immediately, like Go; QUIT is internal
    try {
      // Best-effort QUIT, bounded so close() never hangs on a dead peer.
      await Promise.race([
        this.#enqueue("QUIT\n", null, true).catch(() => {}),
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
    this.#pendingSlots = 0; // every holder below is settled here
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
        if (n < -1 || n > 1000000) throw err("protocol", `beat: bad array reply ${JSON.stringify(s.slice(start, end))}`);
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
        if (n < -1 || n > 1000000) throw err("protocol", `beat: bad array reply ${JSON.stringify(s.slice(start, end))}`);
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
        if (n < -1 || n > 1000000) throw err("protocol", `beat: bad array reply ${JSON.stringify(s.slice(start, end))}`);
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
    if (this.#single) this.#pendingSlots--; // the single slot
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
          if (n < -1 || n > 1000000) throw err("protocol", `beat: bad array reply ${JSON.stringify(s.slice(start, end))}`);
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
          this.#release(b);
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
    this.#release(b);
    b.resolve(b.results);
  }

  #settle(p, e, value) {
    this.#release(p);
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
    if (!internal && !opts?.signal && this.#idle) return this.#singleOp(line, opts, null);
    return new Promise((resolve, reject) => {
      // Internal control traffic (QUIT) bypasses admission: close()
      // must work precisely when the client is saturated.
      const entry = makeEntry(resolve, reject, null, line, internal ? 0 : 1);
      if (!internal && !this.#admit(1)) return reject(overloadedErr(this.#maxPending));
      this.#pushEntry(entry, opts);
    });
  }

  // Seq fast path: idle connection, no abort signal. One write,
  // no outbox/queue/flush machinery. A deadline (if any) rides
  // the shared timer; expiry kills the connection like the
  // general path (reply stream can no longer be trusted in sync).
  #singleOp(line, opts, map) {
    if (!this.#admit(1)) return Promise.reject(overloadedErr(this.#maxPending));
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
          this.#release(p);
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
    else {
      payload = "";
      for (const p of batch) payload += p.line;
    }
    for (const p of batch) p.written = true;
    if (batch.length > 512) this.#outbox = []; // release burst backing store
    else batch.length = 0; // reuse the outbox array
    this.#sock.write(payload); // write errors surface via socket 'error'
  }

  #lineFor(c) {
    const last = this.#lastLine;
    if (last && last.name === c.name && last.args.length === c.args.length) {
      let same = true;
      for (let i = 0; i < c.args.length; i++)
        if (last.args[i] !== c.args[i]) { same = false; break; }
      if (same) return last.line; // already validated when built
    }
    const line = buildLine(c); // validates; throws invalid_token
    this.#lastLine = { name: c.name, args: c.args.slice(), line }; // copy: caller may mutate c.args in place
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
   * pipeline (idle bulk, or queued/signal general FIFO), replies
   * filling results in place. A repeated shape reuses the prebuilt
   * payload only after a flat snapshot compare against the current
   * commands — Batch objects included — so mutating a Batch, its
   * cmds array, or a cmd's args between calls is always honored.
   * The pipeline reserves cmds.length maxPending slots; if they do
   * not fit it rejects "overloaded" before encoding or sending.
   */
  pipeline(cmds, opts) { return this.#pipeline(cmds, opts, null); }
  pipelineBatch(batch, opts) { return this.#pipeline(batch.cmds, opts, batch); }
  #pipeline(cmds, opts, batch) {
    // Shed load before encoding: admission is checked now and
    // reserved below in the same tick (no await in between, so the
    // check cannot go stale). Empty pipelines reserve nothing.
    if (cmds.length && this.#maxPending > 0 &&
        this.#pendingSlots + cmds.length > this.#maxPending)
      return Promise.reject(overloadedErr(this.#maxPending));
    let payload;
    const cached = this.#pipeCache;
    if (cached && cached.count === cmds.length && flatEqual(cached.flat, cmds)) {
      // Snapshot compare, never identity/version: a caller may have
      // mutated batch.cmds or cmds[i].args in place since caching.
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
        payload = parts.join("");
        // Cap retained cache: a 100k-op pipeline payload held per
        // idle client is memory that scales with connection count.
        this.#pipeCache = payload.length <= 65536 ? {
          flat, count: cmds.length, payload,
          batch: batch ?? null, version: batch ? batch.version : -1,
        } : null;
      } catch (e) { return Promise.reject(e); }
    }
    if (this.#closed || this.#closing) return Promise.reject(err("closed", "beat: client closed"));
    if (opts?.signal?.aborted) return Promise.reject(err("canceled", "beat: canceled"));
    if (cmds.length === 0) return Promise.resolve([]);
    if (!this.#admit(cmds.length)) return Promise.reject(overloadedErr(this.#maxPending));
    if (!opts?.signal && this.#idle) {
      // Bulk fast path: one collector object, one write, replies
      // parsed straight into the results array in a chunk loop.
      return new Promise((resolve, reject) => {
        const b = { resolve, reject, results: new Array(cmds.length), idx: 0, arrayLeft: 0, arrayItems: null, deadline: 0, slots: cmds.length };
        this.#bulk = b;
        const timeoutMs = opts?.timeoutMs ?? this.#timeoutMs;
        if (timeoutMs > 0) {
          b.deadline = Date.now() + timeoutMs;
          this.#armTimer(b.deadline);
        }
        this.#sock.write(payload);
      });
    }
    // General path (queued behind in-flight ops,
    // or abort signal): still ONE pending entry for the whole
    // pipeline — replies fill results[idx++] in place
    // (#onPipeLine / #onPipeFrame), one deadline, one abort
    // listener, no per-command entry/closure.
    return new Promise((done, fail) => {
      const entry = makeEntry(done, fail, null, "", cmds.length);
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
    return this.#enqueueMapped(`${name}\n`, opts, map);
  }
  #op3(name, a, b, c, opts, map) {
    // Three-arg verbs (hash): generic path.
    const p = this.commandOpts(cmd(name, a, b, c), opts);
    return map ? p.then(map) : p;
  }
  #op1(name, a, opts, map) {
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
    if (!opts?.signal && this.#idle) return this.#singleOp(line, opts, map ?? null);
    return new Promise((resolve, reject) => {
      if (!this.#admit(1)) return reject(overloadedErr(this.#maxPending));
      this.#pushEntry(makeEntry(resolve, reject, map ?? null, line), opts);
    });
  }

  ping(opts) { return this.#op0("PING", opts, TO_PONG); }
  /** -> string value, or null when missing. Counters read as decimal. */
  get(key, opts) {
    if (!opts && !this.#closed && !this.#closing && this.#idle) {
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
    if (!opts && !this.#closed && !this.#closing && this.#idle) {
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
    if (!Number.isSafeInteger(seconds)) return Promise.reject(invalidToken());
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
    if (!Number.isSafeInteger(delta)) return Promise.reject(invalidToken());
    return this.#op2("INCRBY", key, delta, opts);
  }
  /** DECR key -> new counter total. */
  decr(key, opts) { return this.#op1("DECR", key, opts); }
  /** HSET key field value -> true when the field is new. */
  hset(key, field, value, opts) { return this.#op3("HSET", key, field, value, opts, TO_BOOL); }
  /** HGET key field -> value or null. */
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
        if (f === "__proto__")
          Object.defineProperty(out, f, { value: items[i + 1], enumerable: true, writable: true, configurable: true });
        else out[f] = items[i + 1];
      }
    }
    return out;
  }
  /** HLEN key -> field count. */
  hlen(key, opts) { return this.#op1("HLEN", key, opts); }
  /** HINCRBY key field delta -> exact new field value. */
  hincrBy(key, field, delta, opts) {
    if (!Number.isSafeInteger(delta)) return Promise.reject(invalidToken());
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
 *
 * Queue contract: deliveries queue for the async iterator from
 * subscribe time (the handler, if any, also receives each one),
 * bounded by maxQueue messages (default 1024, 0 = unlimited). A
 * slower consumer than the publisher overflows explicitly — the
 * subscription closes and the iterator rejects kind "overloaded"
 * (a visible gap) instead of growing memory without bound.
 * Concurrent next() waiters are bounded by the same cap.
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
    const { host, port, timeoutMs, tls: tlsOpts, localAddress, signal } = this.#opts;
    return new Promise((resolve, reject) => {
      if (signal?.aborted) return reject(err("canceled", "beat: canceled"));
      const sock = tlsOpts
        ? tls.connect({ host, port, localAddress, servername: tlsOpts.servername ?? (net.isIP(host) ? undefined : host), ...tlsOpts })
        : net.connect({ host, port, localAddress });
      sock.setNoDelay(true);
      this.#sock = sock;
      // subscribe() resolves only on the server ack: a server without
      // SUBSCRIBE replies -ERR, and that must reject, not hand back a
      // dead subscription. The deadline covers connect + ack.
      const timer = timeoutMs > 0 ? setTimeout(() => { sock.destroy(); reject(err("timeout", "beat: subscribe timeout")); }, timeoutMs) : null;
      signal?.addEventListener("abort", () => {
        if (!this.#acked) { sock.destroy(); this.#ackReject?.(err("canceled", "beat: canceled")); }
        else { this.#end(); sock.destroy(); }
      }, { once: true });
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
        sock.write(`${this.#opts.pattern ? "PSUBSCRIBE" : "SUBSCRIBE"} ${this.#channel}\n`);
      });
      sock.on("data", (d) => {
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
        this.#buf = start < s.length ? flattenSlice(s, start, s.length) : "";
        if (this.#buf.length > 262144) { // no legit push line is this long
          this.#end(err("protocol", "beat: push line too long"));
          sock.destroy();
        }
      });
      sock.on("close", () => { if (!this.#acked) this.#ackReject?.(err("io", "beat: connection closed by peer")); this.#end(); });
    });
  }
  #onLine(line) {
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
    if (this.#closed) return; // overflow/close mid-chunk: drop the rest
    // Manual token scan, no regex. Shapes, in order:
    // "! chan msg", "+MSG chan msg" / "MSG chan msg",
    // "chan msg", "$msg" / "+msg", else the whole line as
    // message on the subscribed channel. The message is the
    // rest of the line and may itself contain spaces.
    let channel = this.#channel, message = line;
    const twoTokens = (from) => {
      const sp = line.indexOf(" ", from);
      if (sp <= from || sp === line.length - 1) return false;
      channel = line.slice(from, sp);
      message = line.slice(sp + 1);
      return true;
    };
    if (line.startsWith("! ")) { if (!twoTokens(2)) twoTokens(0); }
    else if (line.startsWith("+MSG ")) { if (!twoTokens(5)) twoTokens(0); }
    else if (line.startsWith("MSG ")) { if (!twoTokens(4)) twoTokens(0); }
    else if (line[0] === "$" || line[0] === "+")
      message = line.slice(1); // "$msg" / "+msg" on the subscribed channel
    else twoTokens(0);
    const item = { channel, message };
    // A throwing handler must not kill the subscription or crash
    // the process from inside the socket data handler.
    try { this.#onMessage?.(message, channel); }
    catch (e) { try { this.#opts.onError?.(e); } catch {} }
    const w = this.#nextWaiter();
    if (w) { w.resolve({ value: item, done: false }); return; }
    const maxQueue = this.#opts.maxQueue;
    if (maxQueue > 0 && this.#queue.length - this.#qHead >= maxQueue) {
      const e = err("overloaded",
        `beat: subscription iterator queue full (maxQueue ${maxQueue}); subscription closed, messages were dropped`);
      try { this.#opts.onError?.(e); } catch {}
      this.#end(e);
      this.#sock?.destroy();
      return;
    }
    this.#queue.push(item);
  }
  #end(e) {
    if (this.#closed) return;
    this.#closed = true; // buffered queue drains, then iterator ends/rejects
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
      this.#sock?.write(`${this.#opts.pattern ? "PUNSUBSCRIBE" : "UNSUBSCRIBE"} ${this.#channel}\n`);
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
          else if (this.#qHead >= 1024 && this.#qHead * 2 >= this.#queue.length) {
            this.#queue = this.#queue.slice(this.#qHead); this.#qHead = 0;
          }
          return Promise.resolve({ value, done: false });
        }
        if (this.#closed) {
          return this.#endError ? Promise.reject(this.#endError)
            : Promise.resolve({ value: undefined, done: true });
        }
        const maxQueue = this.#opts.maxQueue;
        if (maxQueue > 0 && this.#waiters.length - this.#wHead >= maxQueue)
          return Promise.reject(err("overloaded",
            `beat: too many concurrent iterator next() calls (maxQueue ${maxQueue})`));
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
    if (opts.size !== undefined && (!Number.isInteger(opts.size) || opts.size < 1))
      throw err("invalid_token", "beat: pool size must be an integer >= 1");
    if (opts.maxWaiters !== undefined &&
        (!Number.isInteger(opts.maxWaiters) || opts.maxWaiters < 0))
      throw err("invalid_token", "beat: pool maxWaiters must be an integer >= 0 (0 = unlimited)");
    this.#opts = {
      size: opts.size ?? 8,
      // Acquire waiters are pending work too: bound them (default
      // 1024) and reject pool_exhausted past the cap instead of
      // queueing promises without limit behind a saturated pool.
      maxWaiters: opts.maxWaiters ?? 1024,
      prewarm: !!opts.prewarm,
      pingOnAcquire: !!opts.pingOnAcquire,
      dial: opts.dial ?? null,
      clientOpts: normalizeOpts(opts),
    };
  }
  static async create(opts) {
    const p = new Pool(opts);
    if (p.#opts.prewarm) {
      const settled = await Promise.allSettled(
        Array.from({ length: p.#opts.size }, () => p.#dial()));
      for (const r of settled) if (r.status === "fulfilled") p.#idle.push(r.value);
      const bad = settled.find((r) => r.status === "rejected");
      if (bad) { await p.close(); throw bad.reason; }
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
    // Fast path: idle client or room to dial. timeoutMs/signal
    // bound the dial/ping too, not just the waiter queue; a
    // checkout that lands after the bound returns to the pool
    // instead of leaking as a phantom checkout.
    if (this.#idle.length || this.#checkedOut + this.#idle.length < this.#opts.size) {
      this.#checkedOut++;
      const checkout = this.#checkout();
      try {
        const c = await this.#bounded(checkout, opts);
        if (this.#closed) {
          this.#checkedOut--; c.close().catch(() => {});
          throw err("closed", "beat: pool closed");
        }
        this.#out.add(c); return c;
      } catch (e) {
        if (e.kind === "timeout" || e.kind === "canceled")
          checkout.then(
            (c) => { this.#checkedOut--;
              if (this.#closed || c.closed) c.close().catch(() => {});
              else this.#idle.push(c);
              this.#wake(); },
            () => { this.#checkedOut--; this.#wake(); });
        else { this.#checkedOut--; this.#wake(); }
        throw e;
      }
    }
    if (opts.tryOnly) throw err("pool_exhausted", "beat: pool exhausted");
    if (this.#opts.maxWaiters > 0 &&
        this.#waiters.length - this.#wHead >= this.#opts.maxWaiters)
      throw err("pool_exhausted",
        `beat: pool waiter queue full (maxWaiters ${this.#opts.maxWaiters})`);
    return new Promise((resolve, reject) => {
      const w = { resolve, reject, cleanup: () => {}, settled: false };
      if (opts.timeoutMs > 0) {
        w.timer = setTimeout(() => { w.settled = true; this.#removeWaiter(w); reject(err("timeout", "beat: pool acquire timeout")); }, opts.timeoutMs);
        w.timer.unref?.();
      }
      if (opts.signal) {
        w.onAbort = () => { w.settled = true; this.#removeWaiter(w); reject(err("canceled", "beat: canceled")); };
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
  #bounded(promise, opts) {
    if (!(opts.timeoutMs > 0) && !opts.signal) return promise;
    return new Promise((resolve, reject) => {
      const timer = opts.timeoutMs > 0
        ? setTimeout(() => { cleanup(); reject(err("timeout", "beat: pool acquire timeout")); }, opts.timeoutMs)
        : null;
      timer?.unref?.();
      const onAbort = () => { cleanup(); reject(err("canceled", "beat: canceled")); };
      const cleanup = () => {
        if (timer) clearTimeout(timer);
        opts.signal?.removeEventListener("abort", onAbort);
      };
      opts.signal?.addEventListener("abort", onAbort, { once: true });
      promise.then((c) => { cleanup(); resolve(c); },
                   (e) => { cleanup(); reject(e); });
    });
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
      // Keep w.timer/onAbort armed during checkout: the bound
      // covers dial/ping, and w.settled tells the landing
      // checkout to return the client instead of handing it out.
      this.#checkedOut++;
      this.#checkout().then(
        (c) => {
          w.cleanup();
          if (w.settled || this.#closed) {
            this.#checkedOut--;
            if (this.#closed || c.closed) c.close().catch(() => {});
            else this.#idle.push(c);
            if (!w.settled) w.reject(err("closed", "beat: pool closed"));
            this.#wake(); return;
          }
          w.settled = true;
          this.#out.add(c); w.resolve(c);
        },
        (e) => { w.cleanup(); this.#checkedOut--; this.#wake(); if (!w.settled) { w.settled = true; w.reject(e); } });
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
    maxAttempts: Math.max(1, Math.floor(b.maxAttempts ?? 1) || 1),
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
      await new Promise((resolve, reject) => {
        const timer = setTimeout(resolve, d);
        opts.signal?.addEventListener("abort", () => {
          clearTimeout(timer); reject(err("canceled", "beat: canceled"));
        }, { once: true });
      });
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
  if (opts.protocol === 2)
    // The interim HELLO 2 verb-frame protocol this client used to
    // speak is superseded and not served by the server (it replies
    // with a binary v2 HELLO frame): fail fast instead of hanging
    // until the connect timeout. Binary values live in beat-js/v2.
    throw err("protocol",
      "beat: protocol:2 (interim HELLO 2 framing) is not served; use ClientV2 from beat-js/v2");
  let { host = "127.0.0.1", port = 5555 } = opts;
  if (opts.addr) {
    const m = String(opts.addr).match(/^\[(.+)\]:(\d+)$/); // [::1]:5555
    if (m) { host = m[1]; port = Number(m[2]); }
    else {
      const i = String(opts.addr).lastIndexOf(":");
      if (i <= 0) throw err("invalid_token", `beat: addr must be host:port, got ${JSON.stringify(opts.addr)}`);
      host = String(opts.addr).slice(0, i);
      port = Number(String(opts.addr).slice(i + 1));
    }
  }
  if (typeof host !== "string" || !host ||
      !Number.isInteger(port) || port < 0 || port > 65535)
    throw err("invalid_token", `beat: invalid host/port ${JSON.stringify(host)}:${port}`);
  const timeoutMs = opts.timeoutMs ?? 0; // 0 = no timeout (Go parity)
  if (typeof timeoutMs !== "number" || Number.isNaN(timeoutMs) || timeoutMs < 0)
    throw err("invalid_token", "beat: timeoutMs must be a number >= 0");
  const maxPending = opts.maxPending ?? 16384;
  if (!Number.isInteger(maxPending) || maxPending < 0)
    throw err("invalid_token", "beat: maxPending must be an integer >= 0 (0 = unlimited)");
  const maxQueue = opts.maxQueue ?? 1024;
  if (!Number.isInteger(maxQueue) || maxQueue < 0)
    throw err("invalid_token", "beat: maxQueue must be an integer >= 0 (0 = unlimited)");
  return {
    host, port, timeoutMs, maxPending, maxQueue,
    tls: opts.tls ?? null, // {ca, cert, key, servername, rejectUnauthorized}
    signal: opts.signal ?? null,
    pattern: !!opts.pattern, // subscribe(): PSUBSCRIBE glob
    onError: opts.onError ?? null, // subscribe(): handler-throw sink
    // Source address to bind before connecting. Many-connection
    // clients spread across loopback aliases (127.0.0.1..8) to get
    // a fresh ephemeral-port space per source IP.
    localAddress: opts.localAddress ?? undefined,
  };
}
export default { Client, Pool, Batch, connect, connectWithBackoff, subscribe, cmd, kind, dialRetryable, BeatError, ServerError };
