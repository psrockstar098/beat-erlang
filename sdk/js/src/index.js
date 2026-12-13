// BEAT JS/TS SDK for Node >= 18 and Bun. Zero dependencies.
// Protocol + patterns: docs/sdk.md (in lockstep with sdk/c and sdk/go).
//
// One connection per Client. Unlike Go/C, a JS Client IS safe for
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
// Taxonomy in lockstep with C beat_status / Go ErrorKind strings.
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
const NOOP = () => {};
const TO_BOOL = (v) => v === 1;
const TO_VOID = () => undefined;
// Hoisted reply mappers: no per-call closure allocation.
const EXPIRE_MAP = (v) => v === 1 || v === "OK";
const PUBLISH_MAP = (v) => (typeof v === "number" ? v : 0);
const PING_MAP = (v) => {
  if (v !== "PONG") throw err("protocol", `beat: expected +PONG, got ${JSON.stringify(v)}`);
  return undefined;
};
const MEMBERS_MAP = (v) => {
  if (v === null) return [];
  if (Array.isArray(v)) {
    for (let i = 0; i < v.length; i++)
      if (typeof v[i] !== "string")
        throw err("protocol", `beat: unexpected MEMBERS reply ${JSON.stringify(v)}`);
    return v;
  }
  if (typeof v === "string") return v === "" ? [] : v.split(/[ ,]+/).filter(Boolean);
  throw err("protocol", `beat: unexpected MEMBERS reply ${JSON.stringify(v)}`);
};

// ------------------------------------------------------- command objects
// Extensible: cmd("ANYNAME", ...args) works for any current/future
// protocol command; typed constructors below are thin wrappers.
export function cmd(name, ...args) {
  for (let i = 0; i < args.length; i++)
    if (typeof args[i] !== "string") args[i] = String(args[i]);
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

/** Reusable pipeline builder (twin of Go Batch / C beat_cmd array). */
export class Batch {
  constructor() { this.cmds = []; }
  add(c) { this.cmds.push(c); return this; }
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
  command(name, ...args) { return this.add(cmd(name, ...args)); }
  get length() { return this.cmds.length; }
  reset() { this.cmds.length = 0; return this; }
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
    const max = (c.name === "SET" || c.name === "PUBLISH") && i === c.args.length - 1 ? 4096 : 256;
    if (!validToken(a, max)) throw invalidToken();
    line += " " + a;
  }
  return line + "\n";
}

// Parse one reply in s[start..end) into a generic value, without
// slicing the line out first (the old path sliced the line, then
// sliced it again here — two allocations per reply):
//   +PONG/+OK -> "PONG"/"OK"   $value -> "value"   $-1 -> null
//   :123 -> 123                 -ERR msg -> throws ServerError
// (*n array replies are assembled by the connection state machine.)
// Only the returned string value (or an error message) is sliced.
function parseIntRange(s, start, end) {
  let i = start, sign = 1, n = 0, digits = 0;
  if (s.charCodeAt(i) === 45) { sign = -1; i++; } // -
  for (; i < end; i++) {
    const c = s.charCodeAt(i) - 48;
    if (c < 0 || c > 9)
      throw err("protocol", `beat: bad integer reply ${JSON.stringify(s.slice(start - 1, end))}`);
    n = n * 10 + c;
    digits++;
  }
  if (digits === 0)
    throw err("protocol", `beat: bad integer reply ${JSON.stringify(s.slice(start - 1, end))}`);
  return sign * n;
}
function parseRange(s, start, end) {
  const t = s.charCodeAt(start);
  if (t === 43) return s.slice(start + 1, end); // +
  if (t === 36) // $
    return end - start === 3 && s.charCodeAt(start + 1) === 45 && s.charCodeAt(start + 2) === 49
      ? null : s.slice(start + 1, end);
  if (t === 58) return parseIntRange(s, start + 1, end); // :
  if (t === 45 && s.startsWith("-ERR", start)) { // -
    let m = start + 4;
    if (s.charCodeAt(m) === 32) m++;
    throw new ServerError(s.slice(m, end));
  }
  throw err("protocol", `beat: reply did not match the protocol spec: ${JSON.stringify(s.slice(start, end))}`);
}

// ---------------------------------------------------------------- client
export class Client {
  #sock = null;
  #buf = ""; // leftover partial line (replies are ASCII, <= 8192+)
  #pending = []; // FIFO of entries; a pipeline is ONE entry (pipe:true)
  #head = 0;
  #outbox = []; // entries queued, not yet written (concurrent bursts)
  #flushScheduled = false;
  #closed = true;
  #closing = false;
  #timer = null; // single shared deadline timer for all pending ops
  #timerAt = 0;
  #lastLine = null; // {name, args, line} prepared-line cache (1 entry)
  #fastCache = Object.create(null); // verb -> {a, b, line}
  #pipeCache = null; // {flat, count, payload} snapshot-compared, no closures
  #opts;

  constructor(opts) { this.#opts = opts; }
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
        settled = true;
        clearTimeout(timer);
        signal?.removeEventListener("abort", onAbort);
        this.#sock = sock;
        this.#closed = false;
        this.#buf = "";
        sock.on("data", (d) => this.#onData(d));
        sock.on("error", (e) => this.#failAll(err("io", `beat: io error: ${e.message}`, e)));
        sock.on("close", () => {
          if (!this.#closed) this.#failAll(err("io", "beat: connection closed by peer"));
        });
        resolve();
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
    this.#closing = true; // closed immediately, like Go/C; QUIT is internal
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
    if (this.#timer) { clearTimeout(this.#timer); this.#timer = null; this.#timerAt = 0; }
    this.#outbox.length = 0;
    const pending = this.#pending.slice(this.#head);
    this.#pending.length = 0;
    this.#head = 0;
    for (const p of pending) {
      if (p.cleanup !== NOOP) p.cleanup();
      if (p.pipe) p.fail(e); else p.reject(e);
    }
  }
  #failAll(e) {
    if (this.#closed && this.#pending.length === this.#head) return;
    this.#teardown(e);
    this.#sock?.destroy();
  }

  // One shared deadline timer per client instead of a
  // setTimeout/clearTimeout pair per operation: entries carry a
  // deadline timestamp; the timer is armed for the earliest one
  // and rechecked when it fires. Sequential ops with a timeout
  // armed therefore pay no timer syscalls in the common case.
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
    for (let i = this.#head; i < this.#pending.length; i++) {
      const d = this.#pending[i].deadline;
      if (d > 0) {
        if (d <= now) { // reply stream can no longer be trusted in sync
          this.#failAll(err("timeout", "beat: operation timeout"));
          return;
        }
        if (d < next) next = d;
      }
    }
    if (next !== Infinity) this.#armTimer(next);
  }

  #onData(d) {
    // Replies are printable ASCII; latin1 keeps byte==char.
    // No concat when there is no leftover, no line slicing:
    // replies are parsed in place by range.
    const chunk = d.toString("latin1");
    const s = this.#buf ? this.#buf + chunk : chunk;
    let start = 0;
    for (;;) {
      const nl = s.indexOf("\n", start);
      if (nl < 0) break;
      let end = nl;
      if (end > start && s.charCodeAt(end - 1) === 13) end--; // \r\n
      const lineStart = start;
      start = nl + 1;
      this.#onRange(s, lineStart, end);
      if (this.#closed) { this.#buf = ""; return; }
    }
    this.#buf = start < s.length ? s.slice(start) : "";
    if (this.#buf.length > 65536) // no legit reply is this long without \n
      this.#failAll(err("protocol", "beat: reply line too long"));
  }

  #onRange(s, start, end) {
    const p = this.#pending[this.#head];
    if (!p) {
      this.#failAll(err("protocol", `beat: unsolicited reply ${JSON.stringify(s.slice(start, end))}`));
      return;
    }
    try {
      if (p.arrayLeft > 0) {
        p.arrayItems.push(parseRange(s, start, end));
        if (--p.arrayLeft === 0) {
          const items = p.arrayItems;
          p.arrayItems = null;
          this.#complete(p, null, items);
        }
        return;
      }
      if (s.charCodeAt(start) === 42) { // *n array reply (e.g. MEMBERS)
        const n = parseIntRange(s, start + 1, end);
        if (n < -1) throw err("protocol", `beat: bad array reply ${JSON.stringify(s.slice(start, end))}`);
        if (n <= 0) { this.#complete(p, null, n === -1 ? null : []); return; }
        p.arrayLeft = n;
        p.arrayItems = [];
        return;
      }
      this.#complete(p, null, parseRange(s, start, end));
    } catch (e) {
      // -ERR is per-command: connection stays usable. Protocol
      // garbage means the stream is desynced: kill the connection.
      if (e.kind === "server") this.#complete(p, e);
      else { this.#failEntry(p, e); this.#failAll(err("protocol", "beat: reply stream desynced")); }
    }
  }

  #advanceHead() {
    this.#head++;
    if (this.#head === this.#pending.length) { this.#pending.length = 0; this.#head = 0; }
    else if (this.#head > 1024) { this.#pending = this.#pending.slice(this.#head); this.#head = 0; }
  }

  // One reply consumed for entry p (a pipeline entry consumes
  // one reply per command and only leaves the FIFO at the end).
  #complete(p, e, value) {
    if (!p.pipe) { this.#settle(p, e, value); return; }
    p.results[p.idx++] = e ? { ok: false, error: e } : { ok: true, value };
    if (p.idx === p.results.length) {
      this.#advanceHead();
      if (p.cleanup !== NOOP) p.cleanup();
      p.done(p.results);
    }
  }
  #failEntry(p, e) {
    this.#advanceHead();
    if (p.cleanup !== NOOP) p.cleanup();
    if (p.pipe) p.fail(e); else p.reject(e);
  }
  #settle(p, e, value) {
    this.#advanceHead();
    if (p.cleanup !== NOOP) p.cleanup();
    if (e) { p.reject(e); return; }
    if (p.map) {
      try { value = p.map(value); }
      catch (me) { p.reject(me); return; }
    }
    p.resolve(value);
  }

  #enqueue(line, opts, internal = false, map = undefined) {
    if (this.#closed || (this.#closing && !internal))
      return Promise.reject(err("closed", "beat: client closed"));
    if (opts?.signal?.aborted) return Promise.reject(err("canceled", "beat: canceled")); // sends nothing
    return new Promise((resolve, reject) => {
      this.#pushEntry({
        resolve, reject, map, line, written: false,
        arrayLeft: 0, arrayItems: null, deadline: 0,
        cleanup: NOOP, onAbort: null, pipe: false,
      }, opts, false);
    });
  }

  // Shared entry wiring: deadline, abort handling, write queue.
  #pushEntry(p, opts, skipOutbox) {
    const timeoutMs = opts?.timeoutMs ?? this.#opts.timeoutMs;
    if (timeoutMs > 0) {
      p.deadline = Date.now() + timeoutMs;
      this.#armTimer(p.deadline);
    }
    const signal = opts?.signal;
    if (signal) {
      p.onAbort = () => {
        if (!p.written) {
          // Still in outbox: remove, connection stays usable.
          const i = this.#pending.indexOf(p);
          if (i >= this.#head) this.#pending.splice(i, 1);
          const j = this.#outbox.indexOf(p);
          if (j >= 0) this.#outbox.splice(j, 1);
          if (p.cleanup !== NOOP) p.cleanup();
          const e = err("canceled", "beat: canceled");
          if (p.pipe) p.fail(e); else p.reject(e);
        } else {
          this.#failAll(err("canceled", "beat: canceled"));
        }
      };
      signal.addEventListener("abort", p.onAbort, { once: true });
      p.cleanup = () => signal.removeEventListener("abort", p.onAbort);
    }
    this.#pending.push(p);
    if (skipOutbox) return;
    if (this.#pending.length - this.#head === 1) {
      // Idle connection (the sequential shape): write directly,
      // no outbox round-trip.
      p.written = true;
      this.#sock.write(p.line); // write errors surface via socket 'error'
    } else {
      this.#outbox.push(p);
      if (!this.#flushScheduled) {
        this.#flushScheduled = true;
        queueMicrotask(() => this.#flush()); // coalesce concurrent burst
      }
    }
  }

  #flush() {
    this.#flushScheduled = false;
    const batch = this.#outbox;
    if (this.#closed || batch.length === 0) return;
    this.#outbox = [];
    let payload;
    if (batch.length === 1) {
      batch[0].written = true;
      payload = batch[0].line;
    } else {
      payload = "";
      for (const p of batch) { p.written = true; payload += p.line; }
    }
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
    this.#lastLine = { name: c.name, args: c.args, line };
    return line;
  }

  /** Generic command: any protocol verb, typed reply (+/$/:/*). */
  command(name, ...args) {
    // Opts go through commandOpts; keep this signature clean for speed.
    for (let i = 0; i < args.length; i++)
      if (typeof args[i] !== "string") args[i] = String(args[i]);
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
   *
   * One pending entry for the whole pipeline (not one entry + two
   * closures per command): replies fill results[idx++] in place.
   * Repeated shapes reuse the prebuilt payload after a flat
   * snapshot compare (plain loop, no every()/closures) — compare
   * against a snapshot, never array identity: a Batch is
   * reset()+refilled in place and callers may mutate a cmds array,
   * so identity alone would resend the previous pipeline's lines.
   */
  pipeline(cmds, opts) {
    let payload;
    try {
      const cached = this.#pipeCache;
      let hit = false;
      if (cached && cached.count === cmds.length) {
        const flat = cached.flat;
        let fi = 0;
        hit = true;
        for (let i = 0; i < cmds.length && hit; i++) {
          const c = cmds[i];
          if (flat[fi++] !== c.name || flat[fi++] !== c.args.length) { hit = false; break; }
          for (let j = 0; j < c.args.length; j++)
            if (flat[fi++] !== c.args[j]) { hit = false; break; }
        }
        if (hit) payload = cached.payload;
      }
      if (!hit) {
        // Validate all before sending; build payload + flat snapshot
        // [name, argc, args...] in one pass.
        payload = "";
        const flat = [];
        for (let i = 0; i < cmds.length; i++) {
          const c = cmds[i];
          payload += this.#lineFor(c); // throws invalid_token
          flat.push(c.name, c.args.length);
          for (let j = 0; j < c.args.length; j++) flat.push(c.args[j]);
        }
        this.#pipeCache = { flat, count: cmds.length, payload };
      }
    } catch (e) { return Promise.reject(e); }
    if (this.#closed || this.#closing) return Promise.reject(err("closed", "beat: client closed"));
    if (opts?.signal?.aborted) return Promise.reject(err("canceled", "beat: canceled"));
    if (cmds.length === 0) return Promise.resolve([]);
    return new Promise((done, fail) => {
      this.#pushEntry({
        done, fail, results: new Array(cmds.length), idx: 0,
        line: "", written: true, arrayLeft: 0, arrayItems: null,
        deadline: 0, cleanup: NOOP, onAbort: null, pipe: true,
      }, opts, true);
      this.#flush(); // queued concurrent ops first: wire order = pending order
      this.#sock.write(payload); // one write, prebuilt for repeated shapes
    });
  }
  pipelineBatch(batch, opts) { return this.pipeline(batch.cmds, opts); }

  // ------------------------------------------------------ typed helpers
  // Fast paths: per-verb prepared-line cache, no cmd object, reply
  // mapped in settle (no extra promise layer).
  #op1(name, a, opts, map) {
    const slot = this.#fastCache[name];
    let line;
    if (slot && slot.a === a && slot.b === undefined) line = slot.line;
    else {
      if (!validToken(a)) return Promise.reject(invalidToken());
      line = `${name} ${a}\n`;
      this.#fastCache[name] = { a, b: undefined, line };
    }
    return this.#enqueue(line, opts, false, map);
  }
  #op2(name, a, b, opts, map) {
    if (typeof b !== "string") b = String(b);
    const slot = this.#fastCache[name];
    let line;
    if (slot && slot.a === a && slot.b === b) line = slot.line;
    else {
      if (!validToken(a) || !validToken(b, name === "SET" || name === "PUBLISH" ? 4096 : 256)) return Promise.reject(invalidToken());
      line = `${name} ${a} ${b}\n`;
      this.#fastCache[name] = { a, b, line };
    }
    return this.#enqueue(line, opts, false, map);
  }
  ping(opts) { return this.#enqueue("PING\n", opts, false, PING_MAP); }
  /** -> string value, or null when missing. Counters read as decimal. */
  get(key, opts) { return this.#op1("GET", key, opts); }
  set(key, value, opts) { return this.#op2("SET", key, value, opts, TO_VOID); }
  /** -> true when the key existed. */
  del(key, opts) { return this.#op1("DEL", key, opts, TO_BOOL); }
  /** -> new counter total (number; exact up to 2^53). */
  incr(key, opts) { return this.#op1("INCR", key, opts); }
  addSet(key, member, opts) { return this.#op2("ADDSET", key, member, opts, TO_VOID); }
  hasSet(key, member, opts) { return this.#op2("HASSET", key, member, opts, TO_BOOL); }
  // Newer commands. If the server build lacks one it replies -ERR,
  // surfaced as ServerError (kind "server") — never faked locally.
  delSet(key, member, opts) { return this.#op2("DELSET", key, member, opts, TO_BOOL); }
  /** EXPIRE key seconds -> true when the key existed (accepts :0/:1 or +OK). */
  expire(key, seconds, opts) {
    if (!Number.isInteger(seconds)) return Promise.reject(invalidToken());
    return this.#op2("EXPIRE", key, seconds, opts, EXPIRE_MAP);
  }
  /** PUBLISH channel message -> receiver count (0 when server replies +OK). */
  publish(channel, message, opts) { return this.#op2("PUBLISH", channel, message, opts, PUBLISH_MAP); }
  /** CARD key -> set cardinality. */
  card(key, opts) { return this.#op1("CARD", key, opts); }
  /** MEMBERS key -> string[]. Accepts *n array, $-1 (empty), or a
   *  space/comma-joined $ reply, so either wire shape works. */
  members(key, opts) { return this.#op1("MEMBERS", key, opts, MEMBERS_MAP); }
  /** INCRBY key delta -> new total. Delta may be negative. */
  incrBy(key, delta, opts) {
    // NaN/Infinity/floats are valid *tokens* but not valid deltas:
    // sending one earns a non-integer reply and desyncs the client.
    if (!Number.isInteger(delta)) return Promise.reject(invalidToken());
    return this.#op2("INCRBY", key, delta, opts);
  }
  /** DECR key -> new counter total. */
  decr(key, opts) { return this.#op1("DECR", key, opts); }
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
  #ackResolve = null; #ackReject = null; #ackTimer = null;
  #waiters = []; #queue = []; #opts; #channel; #onMessage; #endError = null;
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
        sock.write(`SUBSCRIBE ${this.#channel}\n`);
      });
      sock.on("data", (d) => {
        const chunk = d.toString("latin1");
        const s = this.#buf ? this.#buf + chunk : chunk;
        let start = 0;
        for (;;) {
          const nl = s.indexOf("\n", start);
          if (nl < 0) break;
          let end = nl;
          if (end > start && s.charCodeAt(end - 1) === 13) end--;
          const line = s.slice(start, end);
          start = nl + 1;
          this.#onLine(line);
        }
        this.#buf = start < s.length ? s.slice(start) : "";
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
    let channel = this.#channel, message = line;
    const m = line.match(/^! (\S+) (\S+)$/) || line.match(/^\+?MSG (\S+) (\S+)$/) || line.match(/^(\S+) (\S+)$/);
    if (m) { channel = m[1]; message = m[2]; }
    else if (line.startsWith("$")) message = line.slice(1);
    else if (line.startsWith("+")) message = line.slice(1);
    const item = { channel, message };
    this.#onMessage?.(message, channel);
    const w = this.#waiters.shift();
    if (w) w.resolve({ value: item, done: false });
    else this.#queue.push(item);
  }
  #end(e) {
    if (this.#closed) return;
    this.#closed = true;
    for (const w of this.#waiters.splice(0)) {
      if (e) w.reject(e); else w.resolve({ value: undefined, done: true });
    }
    this.#endError = e;
  }
  async close() {
    if (this.#closed) return;
    if (!this.#acked) this.#ackReject?.(err("closed", "beat: subscription closed"));
    try { this.#sock?.write(`UNSUBSCRIBE ${this.#channel}\n`); } catch {}
    this.#end();
    this.#sock?.destroy();
  }
  [Symbol.asyncIterator]() {
    return {
      next: () => {
        if (this.#queue.length) return Promise.resolve({ value: this.#queue.shift(), done: false });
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
 * Bounded pool, exclusive checkout (twin of Go Pool / C beat_pool).
 * Broken clients are discarded on release and replaced lazily;
 * the pool never retries an operation.
 */
export class Pool {
  #idle = []; #waiters = []; #checkedOut = 0; #out = new Set(); #closed = false; #opts;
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
    const i = this.#waiters.indexOf(w);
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
    while (!this.#closed && this.#waiters.length &&
           (this.#idle.length || this.#checkedOut + this.#idle.length < this.#opts.size)) {
      const w = this.#waiters.shift();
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
    for (const w of this.#waiters.splice(0)) { w.cleanup(); w.reject(err("closed", "beat: pool closed")); }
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
    timeoutMs: opts.timeoutMs ?? 0, // 0 = no timeout (Go/C parity)
    tls: opts.tls ?? null, // {ca, cert, key, servername, rejectUnauthorized}
    signal: opts.signal ?? null,
    // Bind source address (e.g. 127.0.0.2): each source IP gets its
    // own ephemeral-port pool, which is how one host opens >28k
    // connections to a single server port.
    localAddress: opts.localAddress ?? undefined,
  };
}
export default { Client, Pool, Batch, connect, connectWithBackoff, subscribe, cmd, kind, dialRetryable, BeatError, ServerError };
