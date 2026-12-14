// @beat/socket.io-adapter — Socket.IO cluster adapter backed by BEAT.
//
// Transport: one beat-js v2 connection per namespace adapter.
//   publish  -> BEAT PUBLISH on "<key>#<nsp>#" (all nodes)
//   response -> BEAT PUBLISH on "<key>-response#<nsp>#<uid>#" (requester only)
//   presence -> BEAT set "<key>:presence#<nsp>" member=uid, TTL refreshed
//               (addSetEx), so a killed node disappears on its own.
// Cluster semantics (broadcast, broadcastWithAck, fetchSockets,
// serverSideEmit, socketsJoin/Leave, disconnectSockets, heartbeat
// serverCount) come from socket.io-adapter's ClusterAdapterWithHeartbeat;
// this file only moves bytes, like the Postgres adapter does.
//
// Encoding: msgpack (same family as the Redis adapter) so binary
// payloads survive. BEAT v2 frames are binary, no base64 tax.
//
// Publish mode: fire-and-forget by default, matching the Redis
// adapter (pubClient.publish() is not awaited there either). Wire
// order is still FIFO per connection. Errors are counted in
// adapter.stats and reported via opts.onError, never silently
// dropped. opts.awaitPublish=true awaits the BEAT ack instead
// (backpressure + error visibility, at one broker RTT per broadcast
// before local delivery, because ClusterAdapter.broadcast awaits
// doPublish before delivering locally).
//
// Burst pacing: opts.publishPacing = { maxInFlight: N } bounds
// unacked publishes; doPublish waits for a slot past N, so a
// broadcast burst cannot outrun subscriber drain and overflow
// the server's per-connection push queue (default 16 MiB/conn,
// 256 MiB global; overflow = GAP push + close, counted in
// stats.gaps, reported via onError). Off by default (Redis
// adapter parity); N=1000 saved most of a 50k burst in probes
// even against the old 1 MiB cap.
//
// Known limits, stated plainly:
// - connectionStateRecovery offsets are NOT supported (BEAT publish
//   replies with a receiver count, not a stream offset). Same limit
//   as the Redis adapter.
// - Sticky sessions are still required for polling transport, same
//   as every Socket.IO cluster adapter.
// - One BEAT connection per namespace; namespaces do not share.

import { ClusterAdapterWithHeartbeat } from "socket.io-adapter";
import msgpack from "msgpack-lite";
import { connectV2 } from "beat-js/v2";

export class BeatAdapter extends ClusterAdapterWithHeartbeat {
  #client = null;
  #ready;
  #opts;
  #presenceTimer = null;
  #closed = false;
  stats = { published: 0, publishErrors: 0, received: 0, decodeErrors: 0, responses: 0, gaps: 0, gapLost: 0 };
  #inFlight = 0;
  #paceWaiters = [];
  #lastSeq = new Map();

  constructor(nsp, opts = {}) {
    super(nsp, {
      heartbeatInterval: opts.heartbeatInterval ?? 5000,
      heartbeatTimeout: opts.heartbeatTimeout ?? 10000,
    });
    this.#opts = opts;
    const key = opts.key ?? "socket.io";
    this.channel = `${key}#${nsp.name}#`;
    this.responseChannel = `${key}-response#${nsp.name}#${this.uid}#`;
    this.responsePrefix = `${key}-response#${nsp.name}#`;
    this.presenceKey = `${key}:presence#${nsp.name}`;
    this.#ready = this.#connect();
    // Avoid unhandled rejection if nobody publishes before a failed
    // connect; the failure still surfaces on first publish/ready().
    this.#ready.catch(() => {});
  }

  async #connect() {
    const o = this.#opts;
    const client = o.client ?? await connectV2({
      addr: o.addr, host: o.host, port: o.port,
      autoReconnect: true,
      maxPending: o.maxPending ?? 0, // 0 = unlimited; socket.io already bounds by clients
      onPushError: (err) => this.#reportError(err),
      onGap: (msg) => {
        // Slow-consumer overflow at the broker: messages were
        // dropped for this node and the connection closes;
        // auto-reconnect resubscribes. Counted + reported,
        // never silent. gapLost is a lower bound (seq delta).
        this.stats.gaps++;
        const last = this.#lastSeq.get(msg.channel);
        if (last !== undefined && typeof msg.seq === "number")
          this.stats.gapLost += Math.max(0, msg.seq - last - 1);
        this.#reportError(new Error(
          `beat push gap on ${msg.channel} at seq ${msg.seq}: ` +
          `subscriber overflow, broadcasts lost for this node`));
      },
    });
    this.#client = client;
    const onPush = (msg) => {
      // GAP marker (old SDKs deliver it to handlers): not data.
      const m = msg.message;
      if (m && m.length >= 10 && m[0] === 0 && m[1] === 0x62 &&
          m[5] === 0x2d && m[9] === 0) return;
      if (typeof msg.seq === "number") this.#lastSeq.set(msg.channel, msg.seq);
      this.stats.received++;
      let decoded;
      try {
        decoded = msgpack.decode(msg.message);
      } catch (err) {
        this.stats.decodeErrors++;
        this.#reportError(err);
        return;
      }
      // Response channels carry ClusterResponse, main channel carries
      // ClusterMessage. onMessage() also routes response types, but
      // keep the split explicit.
      if (msg.channel === this.responseChannel) this.onResponse(decoded);
      else this.onMessage(decoded);
    };
    await client.subscribe(this.channel, onPush, { maxQueue: 0 });
    await client.subscribe(this.responseChannel, onPush, { maxQueue: 0 });
    if (o.presence !== false) this.#startPresence();
    this.init(); // INITIAL_HEARTBEAT, discovers peers
    return client;
  }

  /** Resolves once connected + subscribed. Await before serving if
   *  the first broadcasts must not race the subscription. */
  ready() { return this.#ready; }

  #reportError(err) {
    if (this.#opts.onError) this.#opts.onError(err);
    else console.error("[beat-adapter]", err?.message ?? err);
  }

  #startPresence() {
    const ttlMs = this.#opts.presenceTtlMs ?? 6000;
    const refresh = () => {
      this.#client?.addSetEx(this.presenceKey, ttlMs, this.uid)
        .catch((err) => this.#reportError(err));
    };
    refresh();
    this.#presenceTimer = setInterval(refresh, Math.max(500, ttlMs / 3));
    this.#presenceTimer.unref?.();
  }

  /** Node uids currently present in BEAT (TTL set). A killed node
   *  drops out within presenceTtlMs without any cleanup. */
  async presence() {
    const client = await this.#ready;
    const members = await client.members(this.presenceKey);
    return members.map((m) => m.toString());
  }

  async #pace() {
    const max = this.#opts.publishPacing?.maxInFlight ?? 0;
    if (!max || this.#inFlight < max) return;
    await new Promise((res) => this.#paceWaiters.push(res));
  }

  #paceDone() {
    this.#inFlight--;
    const next = this.#paceWaiters.shift();
    if (next) next();
  }

  async #publishTo(channel, message) {
    const payload = msgpack.encode(message);
    if (!this.#client) await this.#ready;
    await this.#pace();
    this.#inFlight++;
    const p = this.#client.publish(channel, payload);
    this.stats.published++;
    if (this.#opts.awaitPublish) {
      try { await p; } finally { this.#paceDone(); }
    } else {
      p.then(() => this.#paceDone(), (err) => {
        this.#paceDone();
        this.stats.publishErrors++;
        this.#reportError(err);
      });
    }
    return ""; // no stream offset: connectionStateRecovery unsupported
  }

  async doPublish(message) {
    return this.#publishTo(this.channel, message);
  }

  async doPublishResponse(requesterUid, response) {
    this.stats.responses++;
    await this.#publishTo(`${this.responsePrefix}${requesterUid}#`, response);
  }

  close() {
    if (this.#closed) return;
    this.#closed = true;
    super.close(); // ADAPTER_CLOSE heartbeat message
    if (this.#presenceTimer) clearInterval(this.#presenceTimer);
    const client = this.#client;
    if (client) {
      // Best effort: drop presence, then close. Fire-and-forget so
      // io.close() never hangs on a dead broker.
      client.delSet(this.presenceKey, this.uid)
        .catch(() => {})
        .finally(() => client.close().catch(() => {}));
    }
  }
}

/**
 * Usage:
 *   import { createAdapter } from "@beat/socket.io-adapter";
 *   io.adapter(createAdapter({ addr: "127.0.0.1:5555" }));
 * Or pass a pre-connected beat-js v2 client: createAdapter({ client }).
 */
export function createAdapter(opts = {}) {
  return function (nsp) { return new BeatAdapter(nsp, opts); }; // socket.io does `new adapter(nsp)`
}

export default createAdapter;
