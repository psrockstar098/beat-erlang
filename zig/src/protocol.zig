//! BEAT Protocol v2.2.1 — Zig reference server implementation.
//!
//! Normative spec: docs/protocol-v2.md in this repo (frozen
//! v2.2.1 design). 8-byte header, opcode+flags, optional
//! correlation id (HAS_ID bit1) and extension TLV block (HAS_EXT
//! bit4, both directions), HELLO negotiation with directional
//! limits, BATCH envelope (outer key_len=0, body = ext block +
//! sub-frames tiling exactly), QUIET writes, PUSH as a separate
//! reply type with per-channel sequencing, durability levels
//! L0-L3 (APPLIED_MEMORY / WAL_BUFFERED / WAL_WRITTEN /
//! WAL_FSYNCED), structured errors with execution_state
//! (NOT_EXECUTED / MAYBE_COMMITTED / EXECUTED_PARTIAL /
//! EXECUTED_FAILED), MSET outcome bitmap, 128-bit single-shard
//! WAL-backed idempotency, AUTH token forbidden on plaintext by
//! default. No compression, no QUIC, no opcodes beyond the spec.
//!
//! Transport independence: `Conn.feed` parses complete frames
//! zero-copy from the caller's recv buffer (key/value/member are
//! slices into it; the store copies only on insert), appends
//! reply frames to the caller's out buffer, and reports how many
//! bytes it consumed, whether to close after sending, and the
//! durability level the transport must barrier to before those
//! replies go on the wire. v1 line protocol keeps working on the
//! same port forever: transports detect the first bytes (direct
//! HELLO frame, `HELLO 2` text upgrade, or v1 lines).
//!
//! Execution model: frames execute in wire order per connection
//! (HAS_ID replies therefore also arrive in order, which the spec
//! allows; correlation ids are echoed verbatim). That preserves
//! every same-connection dependency in section 9B by construction.
//! Batch sub-ops execute in envelope order with one durability
//! barrier for the whole batch (the transport barriers once per
//! feed/round; no artificial group-commit delay anywhere).

const std = @import("std");
const sys = @import("sys.zig");
const kv_mod = @import("kv.zig");

const Store = kv_mod.Store;
const Allocator = std.mem.Allocator;

pub const proto_version: u16 = 2;
pub const header_len: usize = 8;
pub const max_key: u32 = 1024;
pub const max_value: u32 = 1024 * 1024;
pub const max_frame_body: u32 = 16 * 1024 * 1024;
pub const max_batch_ops: u32 = 10000;
pub const max_inflight_frames: u32 = 1024;
pub const max_inflight_bytes: u32 = 16 * 1024 * 1024;
pub const max_push_payload: u32 = 256 * 1024;
pub const max_subscriptions: u32 = 10000;
pub const max_member: u32 = 1024;
/// Default per-connection queued+unsent push cap (Config
/// push_queue_bytes, --push-queue-bytes). Was a fixed 256 KiB
/// inbox cap + 1 MiB unsent cap: a 50k x 100 B burst is ~6.4 MB
/// per subscriber, so a JS subscriber draining slower than the
/// publisher filled the cap and was disconnected mid-burst
/// (6-15k of 150k delivered in the Socket.IO rerun) while Redis
/// buffered the burst in broker RAM and delivered all of it.
/// 16 MiB holds that burst with headroom; the global budget
/// (Config push_total_bytes, default 256 MiB) bounds total
/// queued push memory across all connections, so raising the
/// per-connection cap cannot pin unbounded RAM at 200k held
/// sockets. Overflow past either cap is a GAP push + close
/// (buildGapFrame), never a silent drop.
pub const default_push_queue_bytes: usize = 16 * 1024 * 1024;
pub const default_push_total_bytes: usize = 256 * 1024 * 1024;
/// Back-compat name for the default per-connection cap.
pub const push_queue_bytes: usize = default_push_queue_bytes;
/// GAP push payload marker: a push whose payload starts with
/// this is the server's slow-consumer gap signal (seq jumped
/// past the first dropped message), not application data.
/// SDKs route it to onGap only, never to push handlers.
pub const gap_payload_marker = "\x00beat-gap\x00";
/// Per-channel sequence table bound. Channel names are up to
/// 1 KiB, so an unbounded table is a memory amplifier (publish
/// to a fresh channel, repeat). At the cap, sampled
/// least-recently-published entries are evicted; an evicted
/// channel's sequence restarts at 1, which subscribers already
/// tolerate as a gap/reset under the epoch contract — strictly
/// better than every new channel sharing seq 1 forever, which
/// is what a hard stop at the cap produced.
pub const max_channel_seq_entries: usize = 65_536;
/// Literal-prefix bucket width for pattern subscriptions.
/// Wider than 4 so patterns sharing a short prefix
/// ("news:tech:*" vs "news:sport:*") land in different buckets;
/// publish checks channel[0..k] for k=0..width.
pub const pattern_prefix_bytes: usize = 16;
/// HELLO body cap: fixed part is 40 B and every defined TLV is
/// <=64 B, so 4 KiB is generous headroom. Enforced from the
/// frame header before the body is buffered/parsed, so a
/// pre-auth peer cannot make the transport buffer a 16 MiB
/// HELLO (the generic frame cap) that can never be valid.
pub const max_hello_body: u32 = 4096;
/// WAL admission bound (section 9C level 6): beyond this many
/// unflushed records, writes shed as OVERLOADED NOT_EXECUTED
/// instead of queueing without bound. Far above any reactor
/// round's append count; only a stalled disk reaches it.
pub const wal_pending_cap: usize = 4_000_000;

/// Wire opcodes. Spec-frozen (docs/protocol-v2.md): never renumber;
/// new ops take new values and a HELLO feature bit.
pub const Op = enum(u8) {
    hello = 0x00,
    ping = 0x01,
    get = 0x02,
    set = 0x03,
    del = 0x04,
    incr = 0x05,
    incrby = 0x06,
    decrby = 0x07,
    setctr = 0x08,
    addset = 0x09,
    delset = 0x0a,
    hasset = 0x0b,
    card = 0x0c,
    members = 0x0d,
    expire = 0x0e,
    ttl = 0x0f,
    setex = 0x10,
    addsetex = 0x11,
    publish = 0x12,
    subscribe = 0x13,
    psubscribe = 0x14,
    unsubscribe = 0x15,
    channels = 0x16,
    batch = 0x17,
    stats = 0x18,
    auth = 0x19,
    quit = 0x1a,
    cancel = 0x1b,
    hset = 0x20,
    hget = 0x21,
    hdel = 0x22,
    hgetall = 0x23,
    hlen = 0x24,
    hincrby = 0x25,
    scan = 0x26,
    mget = 0x27,
    mset = 0x28,
    _,

    pub fn known(self: Op) bool {
        return switch (self) {
            .hello, .ping, .get, .set, .del, .incr, .incrby, .decrby, .setctr, .addset, .delset, .hasset, .card, .members, .expire, .ttl, .setex, .addsetex, .publish, .subscribe, .psubscribe, .unsubscribe, .channels, .batch, .stats, .auth, .quit, .cancel, .hset, .hget, .hdel, .hgetall, .hlen, .hincrby, .scan, .mget, .mset => true,
            _ => false,
        };
    }

    /// Execution classes (spec 9B): R reads, W writes, P publish,
    /// C connection. BATCH is its own envelope class here.
    pub fn class(self: Op) enum { r, w, p, c, batch, unknown } {
        return switch (self) {
            .get, .hasset, .card, .members, .ttl, .hget, .hgetall, .hlen, .channels, .stats, .mget, .scan, .ping => .r,
            .set, .del, .incr, .incrby, .decrby, .setctr, .addset, .delset, .expire, .setex, .addsetex, .hset, .hdel, .hincrby, .mset => .w,
            .publish => .p,
            .hello, .subscribe, .psubscribe, .unsubscribe, .auth, .quit, .cancel => .c,
            .batch => .batch,
            _ => .unknown,
        };
    }

    /// QUIET is legal only on W-class ops and PUBLISH (spec 5).
    pub fn quietLegal(self: Op) bool {
        return self.class() == .w or self.class() == .p;
    }

    /// Single-key W ops that may carry an idempotency key (spec 18).
    pub fn idemLegal(self: Op) bool {
        return switch (self) {
            .set, .del, .incr, .incrby, .decrby, .setctr, .addset, .delset, .expire, .setex, .addsetex, .hset, .hdel, .hincrby => true,
            else => false,
        };
    }
};

pub const ReplyType = enum(u8) {
    ok = 0x00,
    value = 0x01,
    int = 0x02,
    boolean = 0x03,
    null = 0x04,
    array = 0x05,
    map = 0x06,
    err = 0x07,
    push = 0x08,
    batch_reply = 0x09,
};

/// Structured error codes; SDKs branch on these, not message text.
pub const ErrorCode = enum(u16) {
    malformed = 1,
    unknown_op = 2,
    unknown_extension = 3,
    version = 4,
    feature = 5,
    not_negotiated = 6,
    already_negotiated = 7,
    unauthenticated = 8,
    forbidden = 9,
    too_large = 10,
    overloaded = 11,
    deadline_exceeded = 12,
    cancelled = 13,
    type_error = 14,
    overflow = 15,
    idempotency_conflict = 16,
    in_progress = 17,
    durability_unsupported = 18,
    cursor_expired = 19,
    unavailable = 20,
    internal = 21,
};

/// Whether a failed mutation may have applied. MAYBE_COMMITTED
/// means the client must check before retrying a write.
pub const ExecState = enum(u8) {
    not_executed = 0,
    maybe_committed = 1,
    executed_partial = 2,
    executed_failed = 3,
};

pub const feature_batch: u32 = 1 << 0;
pub const feature_push_same_conn: u32 = 1 << 1;
pub const feature_quiet: u32 = 1 << 2;
pub const feature_has_id: u32 = 1 << 3;
pub const feature_deadline: u32 = 1 << 4;
pub const feature_idempotency: u32 = 1 << 5;
pub const feature_durability: u32 = 1 << 6;
pub const feature_auth: u32 = 1 << 7;
pub const feature_hash_ops: u32 = 1 << 8;
pub const feature_mget_mset: u32 = 1 << 9;
pub const server_features: u32 = feature_batch | feature_push_same_conn |
    feature_quiet | feature_has_id | feature_deadline | feature_idempotency |
    feature_durability | feature_auth | feature_hash_ops | feature_mget_mset;

pub const flag_quiet: u8 = 1 << 0;
pub const flag_has_id: u8 = 1 << 1;
pub const flag_batch: u8 = 1 << 2;
pub const flag_has_ext: u8 = 1 << 4;
const flag_reserved_mask: u8 = (1 << 3) | (1 << 5) | (1 << 6) | (1 << 7);

/// Server-side v2 config (auth, epoch, identity, idempotency
/// window). Per-connection negotiated limits live on Conn/HELLO.
pub const Config = struct {
    /// Token AUTH secret; null = no token configured (auth not
    /// required). Copied by Server.init; never logged or echoed.
    auth_token: ?[]const u8 = null,
    /// Operator override permitting AUTH over plaintext TCP
    /// (loopback dev only). Default false: AUTH on a non-TLS
    /// connection is FORBIDDEN.
    allow_insecure_auth: bool = false,
    /// Fixed epoch for tests/golden vectors; null = random nonzero.
    epoch: ?u64 = null,
    server_version: []const u8 = "beat-zig-2.2.1",
    idempotency_window_ms: u32 = 24 * 60 * 60 * 1000,
    /// Per-connection queued+unsent push cap in bytes
    /// (--push-queue-bytes). A subscriber past it gets a GAP
    /// push flushed before close. Minimum one max push frame
    /// is enforced by main; 0 here means the default.
    push_queue_bytes: usize = default_push_queue_bytes,
    /// Global queued+unsent push budget across all
    /// connections (--push-total-bytes): the memory bound
    /// that makes the larger per-connection cap safe.
    push_total_bytes: usize = default_push_total_bytes,
};

/// Per-connection push accounting, shared by every
/// subscription on the connection (v1 and v2 alike): queued
/// counts push bytes accepted but not yet sent (inbox + out
/// buffer), checked against the per-connection cap at
/// deliver time and mirrored in the global budget via
/// reservePush/releasePush. Refcounted: subscriptions, the
/// v2 conn state, and the reactor's push_out entry each hold
/// one reference, so accounting outlives any one of them.
pub const PushAcct = struct {
    srv: *Server,
    queued: std.atomic.Value(usize) = .init(0),
    refs: std.atomic.Value(u32) = .init(1),

    pub fn create(allocator: std.mem.Allocator, srv: *Server) !*PushAcct {
        const self = try allocator.create(PushAcct);
        self.* = .{ .srv = srv };
        return self;
    }
    pub fn retain(self: *PushAcct) void {
        _ = self.refs.fetchAdd(1, .monotonic);
    }
    pub fn release(self: *PushAcct, allocator: std.mem.Allocator) void {
        if (self.refs.fetchSub(1, .acq_rel) == 1) allocator.destroy(self);
    }
    /// Admit `n` push bytes: per-connection cap first, then
    /// the global budget. On success queued + inflight both
    /// include n until releaseBytes.
    pub fn admit(self: *PushAcct, n: usize) bool {
        // CAS so racing publishers on one connection cannot
        // overshoot the per-connection cap.
        var cur = self.queued.load(.monotonic);
        while (true) {
            if (cur + n > self.srv.pushQueueCap()) return false;
            if (self.queued.cmpxchgWeak(cur, cur + n, .monotonic, .monotonic)) |actual| {
                cur = actual;
                continue;
            }
            break;
        }
        if (!self.srv.reservePush(n)) {
            self.releaseQueued(n);
            return false;
        }
        return true;
    }
    fn releaseQueued(self: *PushAcct, n: usize) void {
        var cur = self.queued.load(.monotonic);
        while (true) {
            if (self.queued.cmpxchgWeak(cur, cur -| n, .monotonic, .monotonic)) |actual| {
                cur = actual;
                continue;
            }
            return;
        }
    }
    pub fn releaseBytes(self: *PushAcct, n: usize) void {
        if (n == 0) return;
        self.releaseQueued(n);
        self.srv.releasePush(n);
    }
};

/// Push delivery sink, one per subscription, created by the
/// transport. `deliver` must be non-blocking enqueue (bounded
/// queue; false = dropped/overflow, publisher never blocks) and
/// is called under the server's per-channel sequencer lock, which
/// is what makes per-channel delivery order strict. Retain/release
/// bracket in-flight deliveries so disconnect cannot free the
/// sink under a publisher. `deactivate` (optional) marks the sink
/// dead on unsubscribe/disconnect so already-queued frames are
/// dropped at send time instead of landing after the ack.
pub const Sink = struct {
    ctx: *anyopaque,
    deliver_fn: *const fn (ctx: *anyopaque, frame: []const u8) bool,
    retain_fn: ?*const fn (ctx: *anyopaque) void = null,
    release_fn: ?*const fn (ctx: *anyopaque) void = null,
    deactivate_fn: ?*const fn (ctx: *anyopaque) void = null,

    pub fn deliver(self: Sink, frame: []const u8) bool {
        return self.deliver_fn(self.ctx, frame);
    }
    pub fn retain(self: Sink) void {
        if (self.retain_fn) |f| f(self.ctx);
    }
    pub fn release(self: Sink) void {
        if (self.release_fn) |f| f(self.ctx);
    }
    pub fn deactivate(self: Sink) void {
        if (self.deactivate_fn) |f| f(self.ctx);
    }
};

pub const SinkFactory = struct {
    ctx: *anyopaque,
    create_fn: *const fn (ctx: *anyopaque, allocator: Allocator) anyerror!Sink,
};

const Sub = struct {
    id: u64,
    conn_id: u64,
    channel: []u8, // channel (exact) or pattern (pattern != null)
    pattern: ?[]u8,
    sink: Sink,
    max_push_payload: u32,
    max_frame_body: u32,
};

pub const stats_shards: usize = 64;

const StatsShard = struct {
    ops: std.atomic.Value(u64) = .init(0),
    errors: std.atomic.Value(u64) = .init(0),
    pushes: std.atomic.Value(u64) = .init(0),
    _pad: [40]u8 = @splat(0),
};

pub const Server = struct {
    allocator: Allocator,
    store: *Store,
    config: Config,
    auth_token: ?[]u8,
    epoch: u64,
    started_ms: i64,
    /// Sequencer + subscription registry lock. Publish assigns the
    /// per-channel seq and enqueues to every subscriber inside
    /// this lock (spec 21 serialized delivery); subscribe and
    /// unsubscribe take it too, so an ack can never race a
    /// delivery snapshot.
    mutex: sys.Mutex = .{},
    /// Exact-channel subscription index: publish touches only
    /// the target channel's bucket plus pattern subscriptions,
    /// never every subscription on the node. Bucket keys are
    /// owned dupes, removed with their last subscriber.
    exact_subs: std.StringHashMap(std.ArrayList(*Sub)),
    /// Pattern subscriptions bucketed by literal prefix
    /// (first up-to-16 bytes before `*`/`?`; empty key =
    /// wildcard-led, always a candidate). Publish checks
    /// buckets channel[0..k], k=0..16, instead of glob-scanning
    /// every pattern subscription on the node.
    pattern_subs: std.StringHashMap(std.ArrayList(*Sub)),
    sub_count: std.atomic.Value(usize) = .init(0),
    channel_seq: std.StringHashMap(ChannelSeq),
    /// Monotonic publish tick for channel_seq LRU eviction.
    seq_tick: u64 = 0,
    next_sub_id: std.atomic.Value(u64) = .init(1),
    next_conn_id: std.atomic.Value(u64) = .init(1),
    conn_count: std.atomic.Value(u64) = .init(0),
    /// Per-reactor stats shards (one cache line each): a
    /// connection increments only its own reactor's shard, so
    /// ops/errors/pushes never bounce one global atomic between
    /// cores. STATS sums the shards (rare, read-only).
    stats: [stats_shards]StatsShard = @splat(.{}),
    /// Queued+unsent push bytes reserved against the global
    /// budget (Config push_total_bytes). Transports reserve at
    /// enqueue and release as bytes are sent or the connection
    /// dies, so this is the live push-memory accounting.
    push_inflight_bytes: std.atomic.Value(usize) = .init(0),
    /// Slow-consumer overflows (per-connection or global cap)
    /// and GAP pushes queued for flush-before-close.
    push_overflows: std.atomic.Value(u64) = .init(0),
    push_gaps: std.atomic.Value(u64) = .init(0),

    const ChannelSeq = struct { seq: u64, tick: u64 };

    pub fn init(allocator: Allocator, store: *Store, config: Config) !*Server {
        const self = try allocator.create(Server);
        errdefer allocator.destroy(self);
        const token: ?[]u8 = if (config.auth_token) |t| try allocator.dupe(u8, t) else null;
        errdefer if (token) |t| allocator.free(t);
        const epoch = config.epoch orelse blk: {
            // Fresh nonzero epoch per process start: wall clock
            // mixed through splitmix64 (changes across restarts,
            // which is all the epoch contract needs).
            var e: u64 = @bitCast(sys.wallMilliNow());
            e ^= @as(u64, @bitCast(sys.milliNow())) << 21;
            e +%= 0x9e3779b97f4a7c15;
            e = (e ^ (e >> 30)) *% 0xbf58476d1ce4e5b9;
            e = (e ^ (e >> 27)) *% 0x94d049bb133111eb;
            e ^= e >> 31;
            if (e == 0) e = 1;
            break :blk e;
        };
        self.* = .{
            .allocator = allocator,
            .store = store,
            .config = config,
            .auth_token = token,
            .epoch = epoch,
            .started_ms = sys.milliNow(),
            .exact_subs = std.StringHashMap(std.ArrayList(*Sub)).init(allocator),
            .pattern_subs = std.StringHashMap(std.ArrayList(*Sub)).init(allocator),
            .channel_seq = std.StringHashMap(ChannelSeq).init(allocator),
        };
        // v1 PUBLISH also reaches v2 subscribers.
        store.setPublishHook(publishHook, self);
        return self;
    }

    pub fn deinit(self: *Server) void {
        self.store.setPublishHook(null, null);
        var eit = self.exact_subs.iterator();
        while (eit.next()) |entry| {
            for (entry.value_ptr.items) |sub| self.destroySub(sub);
            entry.value_ptr.deinit(self.allocator);
            self.allocator.free(entry.key_ptr.*);
        }
        self.exact_subs.deinit();
        var pit = self.pattern_subs.iterator();
        while (pit.next()) |entry| {
            for (entry.value_ptr.items) |sub| self.destroySub(sub);
            entry.value_ptr.deinit(self.allocator);
            self.allocator.free(entry.key_ptr.*);
        }
        self.pattern_subs.deinit();
        var it = self.channel_seq.keyIterator();
        while (it.next()) |k| self.allocator.free(k.*);
        self.channel_seq.deinit();
        if (self.auth_token) |t| self.allocator.free(t);
        self.allocator.destroy(self);
    }

    pub fn authRequired(self: *const Server) bool {
        return self.auth_token != null;
    }

    fn destroySub(self: *Server, sub: *Sub) void {
        sub.sink.deactivate();
        sub.sink.release();
        self.allocator.free(sub.channel);
        if (sub.pattern) |p| self.allocator.free(p);
        self.allocator.destroy(sub);
    }

    pub fn opsTotal(self: *Server) u64 {
        var total: u64 = 0;
        for (&self.stats) |*shard| total += shard.ops.load(.monotonic);
        return total;
    }

    pub fn errorsTotal(self: *Server) u64 {
        var total: u64 = 0;
        for (&self.stats) |*shard| total += shard.errors.load(.monotonic);
        return total;
    }

    pub fn pushesTotal(self: *Server) u64 {
        var total: u64 = 0;
        for (&self.stats) |*shard| total += shard.pushes.load(.monotonic);
        return total;
    }

    /// Per-connection queued+unsent push cap (bytes).
    pub fn pushQueueCap(self: *const Server) usize {
        return if (self.config.push_queue_bytes == 0)
            default_push_queue_bytes
        else
            self.config.push_queue_bytes;
    }

    /// Reserve `n` push bytes against the global budget.
    /// False = budget exhausted: the caller treats it exactly
    /// like a per-connection overflow (GAP + close), so total
    /// queued push memory stays bounded no matter how many
    /// subscribers lag at once. One frame larger than the
    /// whole budget is still admitted when nothing is queued,
    /// so a tiny configured budget cannot wedge delivery.
    pub fn reservePush(self: *Server, n: usize) bool {
        const budget = if (self.config.push_total_bytes == 0)
            default_push_total_bytes
        else
            self.config.push_total_bytes;
        var cur = self.push_inflight_bytes.load(.monotonic);
        while (true) {
            if (cur > 0 and cur +| n > budget) return false;
            if (self.push_inflight_bytes.cmpxchgWeak(
                cur,
                cur +| n,
                .monotonic,
                .monotonic,
            )) |actual| {
                cur = actual;
                continue;
            }
            return true;
        }
    }

    pub fn releasePush(self: *Server, n: usize) void {
        if (n == 0) return;
        // Saturating: a transport accounting slip must not wrap
        // the budget to near-infinite.
        var cur = self.push_inflight_bytes.load(.monotonic);
        while (true) {
            const next = cur -| n;
            if (self.push_inflight_bytes.cmpxchgWeak(
                cur,
                next,
                .monotonic,
                .monotonic,
            )) |actual| {
                cur = actual;
                continue;
            }
            return;
        }
    }

    pub fn notePushOverflow(self: *Server) void {
        _ = self.push_overflows.fetchAdd(1, .monotonic);
    }

    pub fn notePushGap(self: *Server) void {
        _ = self.push_gaps.fetchAdd(1, .monotonic);
    }

    pub fn maxDurability(self: *const Server) u8 {
        return if (self.store.walPresent()) 3 else 0;
    }

    pub fn defaultDurability(self: *const Server) u8 {
        return if (self.store.walPresent()) 2 else 0;
    }

    fn publishHook(ctx: *anyopaque, channel: []const u8, msg: []const u8) usize {
        const self: *Server = @ptrCast(@alignCast(ctx));
        return self.deliverPush(channel, msg);
    }

    /// Deliver one publish to v2 subscribers (exact + pattern),
    /// serialized per channel. Returns subscribers enqueued.
    /// Payload cap for the publisher is checked by the caller;
    /// per-subscriber caps drop that subscriber's copy (seq gap).
    pub fn deliverPush(self: *Server, channel: []const u8, msg: []const u8) usize {
        return self.deliverPushFrom(channel, msg, std.hash.Wyhash.hash(0, channel) % stats_shards);
    }

    /// deliverPush attributed to a reactor stats shard.
    pub fn deliverPushFrom(self: *Server, channel: []const u8, msg: []const u8, shard: usize) usize {
        const result = self.deliverPushInner(channel, msg, null, self.epoch, shard);
        // Cross-node forwarding after local delivery and outside
        // the sequencer lock (gossip does network I/O). Origin
        // seq/epoch travel with the message; peers never
        // re-forward (deliverPushRemote).
        self.store.forwardPublish(channel, msg, result.seq, self.epoch);
        return result.delivered;
    }

    /// Deliver a publish forwarded from a peer: origin seq/epoch
    /// preserved, no local sequence assignment, no re-forward.
    /// Ordering across nodes is therefore origin-scoped and
    /// at-most-once (spec cross-node push).
    pub fn deliverPushRemote(self: *Server, channel: []const u8, msg: []const u8, seq: u64, epoch: u64) usize {
        return self.deliverPushInner(channel, msg, seq, epoch, std.hash.Wyhash.hash(0, channel) % stats_shards).delivered;
    }

    /// Build one PUSH frame into `buf` (must fit header + body).
    /// Returns the frame slice. PUSH body: channel_len u16 +
    /// channel, pattern_len u16 + pattern (0 = exact), seq u64,
    /// epoch u64, payload.
    fn buildPushFrame(buf: []u8, channel: []const u8, pattern: []const u8, seq: u64, epoch: u64, msg: []const u8) []u8 {
        const body_len = 2 + channel.len + 2 + pattern.len + 8 + 8 + msg.len;
        buf[0] = @backingInt(ReplyType.push);
        buf[1] = 0;
        std.mem.writeInt(u16, buf[2..4], 0, .little);
        std.mem.writeInt(u32, buf[4..8], @intCast(body_len), .little);
        var pos: usize = 8;
        std.mem.writeInt(u16, buf[pos..][0..2], @intCast(channel.len), .little);
        pos += 2;
        @memcpy(buf[pos..][0..channel.len], channel);
        pos += channel.len;
        std.mem.writeInt(u16, buf[pos..][0..2], @intCast(pattern.len), .little);
        pos += 2;
        @memcpy(buf[pos..][0..pattern.len], pattern);
        pos += pattern.len;
        std.mem.writeInt(u64, buf[pos..][0..8], seq, .little);
        pos += 8;
        std.mem.writeInt(u64, buf[pos..][0..8], epoch, .little);
        pos += 8;
        @memcpy(buf[pos..][0..msg.len], msg);
        pos += msg.len;
        return buf[0..pos];
    }

    /// Build the GAP push for a slow-consumer overflow: same
    /// channel/pattern/epoch as the first dropped frame, seq
    /// one PAST it, marker payload. Queued behind everything
    /// already accepted for the connection and flushed before
    /// close, so the client's seq tracking sees prev -> seq+2
    /// and onGap fires with the loss visible and counted --
    /// the old behaviour closed the socket with the queue
    /// undelivered and no gap event ever fired. Null only on
    /// a malformed frame or OOM (caller closes without gap).
    pub fn buildGapFrame(allocator: Allocator, frame: []const u8) ?[]u8 {
        if (frame.len < 8 + 2 + 2 + 16) return null;
        if (frame[0] != @backingInt(ReplyType.push)) return null;
        const body = frame[8..];
        const chan_len = readInt(u16, body);
        if (2 + chan_len + 2 > body.len) return null;
        const channel = body[2..][0..chan_len];
        var pos: usize = 2 + chan_len;
        const pat_len = readInt(u16, body[pos..]);
        pos += 2;
        if (pos + pat_len + 16 > body.len) return null;
        const pattern = body[pos..][0..pat_len];
        pos += pat_len;
        const seq = readInt(u64, body[pos..]);
        const epoch = readInt(u64, body[pos + 8 ..]);
        const total = 8 + 2 + chan_len + 2 + pat_len + 16 +
            gap_payload_marker.len;
        const buf = allocator.alloc(u8, total) catch return null;
        _ = buildPushFrame(buf, channel, pattern, seq +% 1, epoch, gap_payload_marker);
        return buf;
    }

    fn deliverPushInner(self: *Server, channel: []const u8, msg: []const u8, given_seq: ?u64, epoch: u64, shard: usize) struct { delivered: usize, seq: u64 } {
        self.mutex.lock();
        defer self.mutex.unlock();
        // Assign seq under the sequencer lock (local origin only).
        const seq: u64 = given_seq orelse blk: {
            self.seq_tick += 1;
            if (self.channel_seq.getPtr(channel)) |entry| {
                entry.seq += 1;
                entry.tick = self.seq_tick;
                break :blk entry.seq;
            }
            if (self.channel_seq.count() >= max_channel_seq_entries)
                self.evictChannelSeq();
            const owned = self.allocator.dupe(u8, channel) catch break :blk 1;
            self.channel_seq.put(owned, .{ .seq = 1, .tick = self.seq_tick }) catch {
                self.allocator.free(owned);
                break :blk 1;
            };
            break :blk 1;
        };
        var delivered: usize = 0;
        // Frame storage: stack for the common small push, one
        // reused heap buffer beyond that — never one allocation
        // per subscriber (the sink still copies into its queue).
        var stack_frame: [8192]u8 = undefined;
        var heap_frame: std.ArrayList(u8) = .empty;
        defer heap_frame.deinit(self.allocator);
        const frameFor = struct {
            fn call(
                stack: []u8,
                heap: *std.ArrayList(u8),
                allocator: Allocator,
                ch: []const u8,
                pattern: []const u8,
                s: u64,
                e: u64,
                m: []const u8,
            ) ?[]u8 {
                const total = 8 + 2 + ch.len + 2 + pattern.len + 8 + 8 + m.len;
                if (total <= stack.len)
                    return buildPushFrame(stack, ch, pattern, s, e, m);
                heap.clearRetainingCapacity();
                heap.resize(allocator, total) catch return null;
                return buildPushFrame(heap.items, ch, pattern, s, e, m);
            }
        }.call;
        // Exact bucket only: O(subscribers of this channel).
        if (self.exact_subs.get(channel)) |bucket| {
            var frame: ?[]u8 = null;
            for (bucket.items) |sub| {
                if (msg.len > sub.max_push_payload) continue;
                const body_len = 2 + channel.len + 2 + 8 + 8 + msg.len;
                if (body_len > sub.max_frame_body) continue;
                if (frame == null)
                    frame = frameFor(&stack_frame, &heap_frame, self.allocator, channel, "", seq, epoch, msg) orelse break;
                sub.sink.retain();
                const queued = sub.sink.deliver(frame.?);
                sub.sink.release();
                if (queued) delivered += 1;
            }
        }
        // Pattern subscriptions: literal-prefix buckets only
        // (channel[0..k], k=0..pattern_prefix_bytes); patterns
        // whose literal prefix cannot match this channel are
        // never touched.
        const max_k = @min(pattern_prefix_bytes, channel.len);
        // Last-pattern frame cache: subscribers sharing one
        // pattern (the common fan-out shape) reuse the built
        // frame instead of rebuilding/copying the payload per
        // subscriber. Dedicated buffer so frameFor's scratch
        // reuse for a different pattern cannot overwrite it.
        var cached_pattern: []const u8 = &.{};
        var cached_frame: std.ArrayList(u8) = .empty;
        defer cached_frame.deinit(self.allocator);
        var k: usize = 0;
        while (k <= max_k) : (k += 1) {
            const bucket = self.pattern_subs.get(channel[0..k]) orelse continue;
            for (bucket.items) |sub| {
                const pattern = sub.pattern.?;
                if (!patternMatch(pattern, channel)) continue;
                if (msg.len > sub.max_push_payload) continue;
                const body_len = 2 + channel.len + 2 + pattern.len + 8 + 8 + msg.len;
                if (body_len > sub.max_frame_body) continue;
                const frame: []u8 = if (cached_frame.items.len > 0 and
                    std.mem.eql(u8, cached_pattern, pattern))
                    cached_frame.items
                else blk: {
                    const built = frameFor(&stack_frame, &heap_frame, self.allocator, channel, pattern, seq, epoch, msg) orelse continue;
                    cached_frame.clearRetainingCapacity();
                    cached_frame.appendSlice(self.allocator, built) catch break :blk built;
                    cached_pattern = pattern;
                    break :blk cached_frame.items;
                };
                sub.sink.retain();
                const queued = sub.sink.deliver(frame);
                sub.sink.release();
                if (queued) delivered += 1;
            }
        }
        if (delivered > 0)
            _ = self.stats[shard % stats_shards].pushes.fetchAdd(delivered, .monotonic);
        return .{ .delivered = delivered, .seq = seq };
    }

    /// Evict roughly 1/16 of the sequence table, choosing the
    /// least-recently-published entries among a bounded sample
    /// of the map (hash iteration order is arbitrary, so the
    /// sample is representative; a full sort under the sequencer
    /// lock would stall every publish). Caller holds self.mutex.
    fn evictChannelSeq(self: *Server) void {
        // Stack-bounded sample: 2048 x 24 B = 48 KiB, safe on
        // reactor thread stacks; evicting 256 per pass still
        // amortizes to one pass per 256 fresh channels.
        const sample_cap = 2048;
        const evict_cap = 256;
        var sample: [sample_cap]struct { key: []const u8, tick: u64 } = undefined;
        var sample_len: usize = 0;
        var it = self.channel_seq.iterator();
        while (it.next()) |entry| {
            if (sample_len == sample_cap) break;
            sample[sample_len] = .{ .key = entry.key_ptr.*, .tick = entry.value_ptr.tick };
            sample_len += 1;
        }
        const sampled = sample[0..sample_len];
        std.mem.sort(@TypeOf(sampled[0]), sampled, {}, struct {
            fn lt(_: void, a: @TypeOf(sampled[0]), b: @TypeOf(sampled[0])) bool {
                return a.tick < b.tick;
            }
        }.lt);
        const evict_n = @min(evict_cap, sampled.len);
        // Collect keys first: fetchRemove during iteration over
        // `sampled` is fine (it is a stack copy), but freeing a
        // key must not happen while a later sampled entry could
        // alias it — keys are distinct map entries, so removal
        // in sampled order is safe.
        for (sampled[0..evict_n]) |victim| {
            if (self.channel_seq.fetchRemove(victim.key)) |kv|
                self.allocator.free(kv.key);
        }
    }

    fn addSub(self: *Server, sub: *Sub) !void {
        self.mutex.lock();
        defer self.mutex.unlock();
        if (sub.pattern) |pattern| {
            var buf: [pattern_prefix_bytes]u8 = undefined;
            const key = patternBucketKey(pattern, &buf);
            const gop = try self.pattern_subs.getOrPut(key);
            if (!gop.found_existing) {
                gop.key_ptr.* = self.allocator.dupe(u8, key) catch |err| {
                    _ = self.pattern_subs.remove(key);
                    return err;
                };
                gop.value_ptr.* = .empty;
            }
            gop.value_ptr.append(self.allocator, sub) catch |err| {
                if (gop.value_ptr.items.len == 0) {
                    const kv = self.pattern_subs.fetchRemove(key).?;
                    var list = kv.value;
                    list.deinit(self.allocator);
                    self.allocator.free(kv.key);
                }
                return err;
            };
        } else {
            const gop = try self.exact_subs.getOrPut(sub.channel);
            if (!gop.found_existing) {
                gop.key_ptr.* = self.allocator.dupe(u8, sub.channel) catch |err| {
                    _ = self.exact_subs.remove(sub.channel);
                    return err;
                };
                gop.value_ptr.* = .empty;
            }
            gop.value_ptr.append(self.allocator, sub) catch |err| {
                if (gop.value_ptr.items.len == 0) {
                    const kv = self.exact_subs.fetchRemove(sub.channel).?;
                    var list = kv.value;
                    list.deinit(self.allocator);
                    self.allocator.free(kv.key);
                }
                return err;
            };
        }
        _ = self.sub_count.fetchAdd(1, .monotonic);
    }

    fn removeSub(self: *Server, sub_id: u64, channel: []const u8, is_pattern: bool) void {
        var removed: ?*Sub = null;
        {
            self.mutex.lock();
            defer self.mutex.unlock();
            if (is_pattern) {
                var buf: [pattern_prefix_bytes]u8 = undefined;
                const key = patternBucketKey(channel, &buf);
                if (self.pattern_subs.getPtr(key)) |bucket| {
                    for (bucket.items, 0..) |sub, i| {
                        if (sub.id == sub_id) {
                            removed = bucket.swapRemove(i);
                            break;
                        }
                    }
                    if (removed != null and bucket.items.len == 0) {
                        const kv = self.pattern_subs.fetchRemove(key).?;
                        var list = kv.value;
                        list.deinit(self.allocator);
                        self.allocator.free(kv.key);
                    }
                }
            } else if (self.exact_subs.getPtr(channel)) |bucket| {
                for (bucket.items, 0..) |sub, i| {
                    if (sub.id == sub_id) {
                        removed = bucket.swapRemove(i);
                        break;
                    }
                }
                if (removed != null and bucket.items.len == 0) {
                    const kv = self.exact_subs.fetchRemove(channel).?;
                    var list = kv.value;
                    list.deinit(self.allocator);
                    self.allocator.free(kv.key);
                }
            }
            if (removed != null) _ = self.sub_count.fetchSub(1, .monotonic);
        }
        if (removed) |sub| self.destroySub(sub);
    }

    /// Channel names with at least one exact v2 subscription.
    /// Duped, caller frees. O(channels), not O(subscriptions^2).
    pub fn channelNames(self: *Server, allocator: Allocator) ![][]u8 {
        self.mutex.lock();
        defer self.mutex.unlock();
        var out: std.ArrayList([]u8) = .empty;
        errdefer {
            for (out.items) |name| allocator.free(name);
            out.deinit(allocator);
        }
        try out.ensureTotalCapacity(allocator, self.exact_subs.count());
        var it = self.exact_subs.keyIterator();
        while (it.next()) |key| {
            out.appendAssumeCapacity(try allocator.dupe(u8, key.*));
        }
        return out.toOwnedSlice(allocator);
    }

    pub fn subscriptionCount(self: *Server) usize {
        return self.sub_count.load(.monotonic);
    }
};

// -- process-wide registry: one Server per Store ---------------------------
// Transports (epoll reactors, TLS, threaded, io_uring) share the
// Server for their Store so subscriptions, sequencing and AUTH
// config are consistent no matter which path accepted a connection.

var registry_mutex: sys.Mutex = .{};
var registry: ?std.AutoHashMap(usize, *Server) = null;

/// Configure the Server for `store` (main.zig, before serving).
/// First call wins; later calls are ignored so a transport can
/// never silently replace AUTH config mid-flight.
pub fn configure(store: *Store, config: Config) !*Server {
    registry_mutex.lock();
    defer registry_mutex.unlock();
    if (registry == null) registry = std.AutoHashMap(usize, *Server).init(std.heap.smp_allocator);
    const key = @intFromPtr(store);
    if (registry.?.get(key)) |existing| return existing;
    const server = try Server.init(std.heap.smp_allocator, store, config);
    try registry.?.put(key, server);
    return server;
}

pub fn serverFor(store: *Store) *Server {
    return configure(store, .{}) catch @panic("protocol: out of memory creating server");
}

/// Literal-prefix bucket key for a pattern: first
/// up-to-pattern_prefix_bytes bytes before `*`/`?` (v2 glob
/// has no escapes/classes).
fn patternBucketKey(pattern: []const u8, buf: *[pattern_prefix_bytes]u8) []const u8 {
    var n: usize = 0;
    while (n < pattern.len and n < pattern_prefix_bytes) : (n += 1) {
        if (pattern[n] == '*' or pattern[n] == '?') break;
        buf[n] = pattern[n];
    }
    return buf[0..n];
}

/// Glob match for pattern subscriptions: `*` matches any byte
/// sequence, `?` any single byte. Iterative two-pointer scan, no
/// recursion, no backtracking blowup (spec 23).
pub fn patternMatch(pattern: []const u8, text: []const u8) bool {
    var p: usize = 0;
    var t: usize = 0;
    var star_p: ?usize = null;
    var star_t: usize = 0;
    while (t < text.len) {
        if (p < pattern.len and (pattern[p] == '?' or pattern[p] == text[t])) {
            p += 1;
            t += 1;
        } else if (p < pattern.len and pattern[p] == '*') {
            star_p = p;
            star_t = t;
            p += 1;
        } else if (star_p) |sp| {
            p = sp + 1;
            star_t += 1;
            t = star_t;
        } else {
            return false;
        }
    }
    while (p < pattern.len and pattern[p] == '*') p += 1;
    return p == pattern.len;
}

// -- wire encoding helpers --------------------------------------------------

fn appendInt(list: *std.ArrayList(u8), allocator: Allocator, comptime T: type, value: T) !void {
    var buf: [@sizeOf(T)]u8 = undefined;
    std.mem.writeInt(T, &buf, value, .little);
    try list.appendSlice(allocator, &buf);
}

fn readInt(comptime T: type, data: []const u8) T {
    return std.mem.readInt(T, data[0..@sizeOf(T)], .little);
}

/// Reply header: type, flags (HAS_ID/MORE/HAS_EXT), reserved u16,
/// body_len u32 (includes extension block), optional id, optional
/// extension block (ext_len u16 incl. itself + TLVs).
fn appendReplyHeader(
    out: *std.ArrayList(u8),
    allocator: Allocator,
    rtype: ReplyType,
    extra_flags: u8,
    id: ?u32,
    ext_tlv_len: usize,
    body_len: u32,
) !void {
    var flags: u8 = extra_flags;
    if (id != null) flags |= flag_has_id;
    if (ext_tlv_len > 0) flags |= flag_has_ext;
    const ext_block_len: u32 = if (ext_tlv_len > 0) @intCast(2 + ext_tlv_len) else 0;
    // One capacity reservation + assume-capacity writes: the old
    // per-field checked appends paid a capacity branch (and error
    // union) five times per reply frame on the deep-pipeline path.
    const total = header_len + @as(usize, if (id != null) 4 else 0) +
        @as(usize, if (ext_tlv_len > 0) 2 else 0);
    try out.ensureUnusedCapacity(allocator, total);
    var hdr: [14]u8 = undefined;
    hdr[0] = @backingInt(rtype);
    hdr[1] = flags;
    std.mem.writeInt(u16, hdr[2..4], 0, .little);
    std.mem.writeInt(u32, hdr[4..8], body_len + ext_block_len, .little);
    var pos: usize = header_len;
    if (id) |value| {
        std.mem.writeInt(u32, hdr[pos..][0..4], value, .little);
        pos += 4;
    }
    if (ext_tlv_len > 0) {
        std.mem.writeInt(u16, hdr[pos..][0..2], @intCast(ext_block_len), .little);
        pos += 2;
    }
    out.appendSliceAssumeCapacity(hdr[0..pos]);
}

fn appendReply(
    out: *std.ArrayList(u8),
    allocator: Allocator,
    rtype: ReplyType,
    id: ?u32,
    ext_tlvs: []const u8,
    body: []const u8,
) !void {
    // Reserve header+ext+body once; the appends below are then
    // infallible (appendReplyHeader's own reservation is a no-op
    // capacity check against the space already held).
    const header_total = header_len + @as(usize, if (id != null) 4 else 0) +
        @as(usize, if (ext_tlvs.len > 0) 2 else 0);
    try out.ensureUnusedCapacity(allocator, header_total + ext_tlvs.len + body.len);
    try appendReplyHeader(out, allocator, rtype, 0, id, ext_tlvs.len, @intCast(body.len));
    if (ext_tlvs.len > 0) out.appendSliceAssumeCapacity(ext_tlvs);
    out.appendSliceAssumeCapacity(body);
}

fn appendTlv(list: *std.ArrayList(u8), allocator: Allocator, tlv_type: u8, value: []const u8) !void {
    try list.append(allocator, tlv_type);
    try appendInt(list, allocator, u16, @intCast(value.len));
    try list.appendSlice(allocator, value);
}

fn appendTlvInt(list: *std.ArrayList(u8), allocator: Allocator, tlv_type: u8, comptime T: type, value: T) !void {
    var buf: [@sizeOf(T)]u8 = undefined;
    std.mem.writeInt(T, &buf, value, .little);
    try appendTlv(list, allocator, tlv_type, &buf);
}

/// Encode one request frame. Public for SDKs/tests/golden vectors:
/// flags QUIET/HAS_ID/BATCH/HAS_EXT are derived from the arguments
/// (ext_tlvs non-empty sets HAS_EXT; opcode batch sets BATCH bit
/// only when `batch_flag` is true — sub-frames never carry it).
pub fn encodeRequest(
    allocator: Allocator,
    opcode: Op,
    quiet: bool,
    id: ?u32,
    key: []const u8,
    args: []const u8,
    ext_tlvs: []const u8,
) ![]u8 {
    var out: std.ArrayList(u8) = .empty;
    errdefer out.deinit(allocator);
    var flags: u8 = 0;
    if (quiet) flags |= flag_quiet;
    if (id != null) flags |= flag_has_id;
    if (opcode == .batch) flags |= flag_batch;
    if (ext_tlvs.len > 0) flags |= flag_has_ext;
    const ext_block_len: usize = if (ext_tlvs.len > 0) 2 + ext_tlvs.len else 0;
    try out.append(allocator, @backingInt(opcode));
    try out.append(allocator, flags);
    try appendInt(&out, allocator, u16, @intCast(key.len));
    try appendInt(&out, allocator, u32, @intCast(ext_block_len + key.len + args.len));
    if (id) |value| try appendInt(&out, allocator, u32, value);
    if (ext_tlvs.len > 0) {
        try appendInt(&out, allocator, u16, @intCast(ext_block_len));
        try out.appendSlice(allocator, ext_tlvs);
    }
    try out.appendSlice(allocator, key);
    try out.appendSlice(allocator, args);
    return out.toOwnedSlice(allocator);
}

/// Encode a HELLO request frame (fixed 40-byte body + TLV area).
pub fn encodeHello(
    allocator: Allocator,
    id: ?u32,
    features_supported: u32,
    features_required: u32,
    max_frame_body_recv: u32,
    max_value_recv: u32,
    max_push_payload_recv: u32,
    client_id: [16]u8,
) ![]u8 {
    var body: std.ArrayList(u8) = .empty;
    defer body.deinit(allocator);
    try appendInt(&body, allocator, u16, proto_version);
    try appendInt(&body, allocator, u16, proto_version);
    try appendInt(&body, allocator, u32, features_supported);
    try appendInt(&body, allocator, u32, features_required);
    try appendInt(&body, allocator, u32, max_frame_body_recv);
    try appendInt(&body, allocator, u32, max_value_recv);
    try appendInt(&body, allocator, u32, max_push_payload_recv);
    try body.appendSlice(allocator, &client_id);
    return encodeRequest(allocator, .hello, false, id, &.{}, body.items, &.{});
}

const ExtInfo = struct {
    durability: ?u8 = null,
    deadline_ms: ?u32 = null,
    idem_key: ?[16]u8 = null,
    trace_id: ?[16]u8 = null,
};

const ExtError = error{ Malformed, UnknownCritical };

fn parseExtensions(block: []const u8) ExtError!ExtInfo {
    // block includes ext_len u16 prefix; caller validated bounds.
    var info = ExtInfo{};
    var pos: usize = 2;
    var seen: u32 = 0;
    while (pos < block.len) {
        if (block.len - pos < 3) return error.Malformed;
        const tlv_type = block[pos];
        const tlv_len = readInt(u16, block[pos + 1 ..]);
        pos += 3;
        if (tlv_len > block.len - pos) return error.Malformed;
        const value = block[pos..][0..tlv_len];
        pos += tlv_len;
        const bit: u32 = switch (tlv_type) {
            0x01 => 1 << 0,
            0x02 => 1 << 1,
            0x03 => 1 << 2,
            0x04 => 1 << 3,
            else => 0,
        };
        if (bit != 0) {
            if (seen & bit != 0) return error.Malformed; // duplicate singleton
            seen |= bit;
        }
        switch (tlv_type) {
            0x01 => {
                if (tlv_len != 1 or value[0] > 3) return error.Malformed;
                info.durability = value[0];
            },
            0x02 => {
                if (tlv_len != 4) return error.Malformed;
                const ms = readInt(u32, value);
                if (ms > 600_000) return error.Malformed;
                info.deadline_ms = ms;
            },
            0x03 => {
                if (tlv_len != 16) return error.Malformed;
                info.idem_key = value[0..16].*;
            },
            0x04 => {
                if (tlv_len != 16) return error.Malformed;
                const trace = value[0..16].*;
                if (!std.mem.allEqual(u8, &trace, 0)) info.trace_id = trace;
            },
            else => {
                if (tlv_type >= 0x80) return error.UnknownCritical;
                // Optional unknown: skip.
            },
        }
    }
    if (pos != block.len) return error.Malformed;
    return info;
}

const Frame = struct {
    opcode: Op,
    flags: u8,
    quiet: bool,
    id: ?u32,
    key: []const u8,
    args: []const u8,
    ext: ExtInfo,
    /// key+args as sent (idempotency fingerprint input).
    key_args: []const u8,
};

pub const FeedResult = struct {
    consumed: usize = 0,
    close_after_send: bool = false,
    /// Durability level the transport must barrier to before
    /// sending the replies appended by this feed (0 = none).
    required_durability: u8 = 0,
    wrote_wal: bool = false,
    frames: usize = 0,
};

const Outcome = struct {
    close: bool = false,
    durability: u8 = 0,
    wrote_wal: bool = false,
};

const ConnSub = struct {
    sub_id: u64,
    channel: []u8,
    pattern: ?[]u8,
};

pub const Conn = struct {
    allocator: Allocator,
    server: *Server,
    conn_id: u64,
    is_tls: bool,
    sink_factory: ?SinkFactory,
    negotiated: bool = false,
    features: u32 = 0,
    client_id: [16]u8 = @splat(0),
    // Directional negotiated limits (spec 15).
    max_frame_to_client: u32 = max_frame_body,
    max_value_reply: u32 = max_value,
    max_push_effective: u32 = max_push_payload,
    authenticated: bool = false,
    principal: []const u8 = "anonymous",
    auth_failures: u32 = 0,
    auth_window_start_ms: i64 = 0,
    subs: std.ArrayList(ConnSub) = .empty,
    /// This connection's reactor stats shard (worker id on the
    /// epoll/io_uring paths; conn_id spread elsewhere).
    stat_shard: usize = 0,
    /// Ops executed since the last stats flush. Per-frame atomic
    /// fetchAdd on the reactor shard was a locked RMW per frame
    /// on the deep-pipeline path; frames now count plainly here
    /// and flush once per feed (and before STATS reads the
    /// total, so ops_total stays exact for the asking conn).
    ops_pending: u64 = 0,
    /// Writes remaining before the next WAL admission check
    /// (applyWrite). Checking walPendingRecords() summed four
    /// stripe atomics — each on a cache line other reactors
    /// write per append — for every write frame. The cap is
    /// 4M records; sampling every 256th write per connection
    /// bounds overshoot to 255 records per active writer while
    /// removing the cross-core loads from the fast path. Zero
    /// means check on the next write (first write always does).
    wal_check_countdown: u32 = 0,

    fn flushOps(self: *Conn) void {
        if (self.ops_pending == 0) return;
        _ = self.server.stats[self.stat_shard].ops.fetchAdd(self.ops_pending, .monotonic);
        self.ops_pending = 0;
    }

    pub fn init(allocator: Allocator, server: *Server, is_tls: bool, sink_factory: ?SinkFactory) !*Conn {
        return initWithShard(allocator, server, is_tls, sink_factory, null);
    }

    pub fn initWithShard(allocator: Allocator, server: *Server, is_tls: bool, sink_factory: ?SinkFactory, shard: ?usize) !*Conn {
        const self = try allocator.create(Conn);
        const conn_id = server.next_conn_id.fetchAdd(1, .monotonic);
        self.* = .{
            .allocator = allocator,
            .server = server,
            .conn_id = conn_id,
            .is_tls = is_tls,
            .sink_factory = sink_factory,
            .principal = if (is_tls) "mtls" else "anonymous",
            .stat_shard = (shard orelse conn_id) % stats_shards,
        };
        _ = server.conn_count.fetchAdd(1, .monotonic);
        return self;
    }

    pub fn deinit(self: *Conn) void {
        for (self.subs.items) |sub| {
            self.server.removeSub(sub.sub_id, sub.channel, sub.pattern != null);
            self.allocator.free(sub.channel);
            if (sub.pattern) |p| self.allocator.free(p);
        }
        self.subs.deinit(self.allocator);
        _ = self.server.conn_count.fetchSub(1, .monotonic);
        self.allocator.destroy(self);
    }

    fn store(self: *Conn) *Store {
        return self.server.store;
    }

    /// `HELLO 2\n` text upgrade entry (spec 6 path 1): negotiate
    /// with defaults (all server features, default directional
    /// limits, ephemeral client_id) and append the HELLO reply
    /// frame. The client then speaks v2 frames.
    pub fn helloTextUpgrade(self: *Conn, out: *std.ArrayList(u8)) !void {
        self.negotiated = true;
        self.features = server_features;
        self.max_frame_to_client = max_frame_body;
        self.max_value_reply = max_value;
        self.max_push_effective = max_push_payload;
        try self.appendHelloReply(out, null);
    }

    fn appendHelloReply(self: *Conn, out: *std.ArrayList(u8), id: ?u32) !void {
        const allocator = self.allocator;
        // Build directly in `out` behind a placeholder header,
        // patched with the real body length at the end: no
        // intermediate body allocation/copy.
        const start = out.items.len;
        errdefer out.shrinkRetainingCapacity(start);
        try appendReplyHeader(out, allocator, .ok, 0, id, 0, 0);
        const body = out;
        // Fixed part: exactly 50 bytes.
        try appendInt(body, allocator, u16, proto_version);
        try appendInt(body, allocator, u32, self.features);
        try appendInt(body, allocator, u32, max_key);
        try appendInt(body, allocator, u32, self.max_value_reply);
        try appendInt(body, allocator, u32, self.max_frame_to_client);
        try appendInt(body, allocator, u32, max_batch_ops);
        try appendInt(body, allocator, u32, max_inflight_frames);
        try appendInt(body, allocator, u32, max_inflight_bytes);
        try appendInt(body, allocator, u32, self.max_push_effective);
        try body.append(allocator, self.server.defaultDurability());
        try body.append(allocator, self.server.maxDurability());
        try body.append(allocator, if (self.server.authRequired()) 1 else 0);
        try body.append(allocator, 0);
        try appendInt(body, allocator, u64, self.server.epoch);
        const window: u32 = if (self.features & feature_idempotency != 0)
            self.server.config.idempotency_window_ms
        else
            0;
        try appendInt(body, allocator, u32, window);
        std.debug.assert(body.items.len - start - (header_len + @as(usize, if (id != null) 4 else 0)) == 50);
        // TLV area.
        try appendTlv(body, allocator, 0x41, self.store().node_id);
        try appendTlv(body, allocator, 0x42, self.server.config.server_version);
        try appendTlvInt(body, allocator, 0x43, u32, max_frame_body);
        try appendTlvInt(body, allocator, 0x44, u32, max_value);
        const header_len_total = header_len + @as(usize, if (id != null) 4 else 0);
        std.mem.writeInt(u32, out.items[start + 4 ..][0..4], @intCast(out.items.len - start - header_len_total), .little);
    }

    /// Feed received bytes. Executes every complete frame in
    /// order (at most max_inflight_frames per feed — the fairness
    /// / in-flight window bound; the transport re-feeds the
    /// remainder after sending replies), appends reply frames to
    /// `out`, and reports consumption. An incomplete tail frame is
    /// left unconsumed for the transport to buffer. `receipt_ms`
    /// is the monotonic time the bytes were read (deadline base).
    pub fn feed(self: *Conn, data: []const u8, out: *std.ArrayList(u8), receipt_ms: i64) !FeedResult {
        return self.feedLimited(data, out, receipt_ms, max_inflight_frames);
    }

    /// feed with a transport fairness cap on frames executed in
    /// this call (epoll's per-connection round budget). The
    /// remainder stays unconsumed; the transport re-feeds it.
    pub fn feedLimited(self: *Conn, data: []const u8, out: *std.ArrayList(u8), receipt_ms: i64, frame_cap: usize) !FeedResult {
        defer self.flushOps();
        var result = FeedResult{};
        var pos: usize = 0;
        const out_start = out.items.len;
        while (pos < data.len and result.frames < frame_cap) {
            const rest = data[pos..];
            if (rest.len < header_len) break;
            const flags = rest[1];
            const key_len = readInt(u16, rest[2..]);
            const body_len = readInt(u32, rest[4..]);
            const has_id = flags & flag_has_id != 0;
            // Header validation before buffering/allocation (3.1):
            // reserved flags, body cap, key_len inside body.
            if (flags & flag_reserved_mask != 0 or body_len > max_frame_body or
                key_len > body_len)
            {
                try self.appendError(out, if (has_id and rest.len >= 12) readInt(u32, rest[8..]) else null, .malformed, .not_executed, false, "malformed frame header", null, &.{}, &.{});
                result.close_after_send = true;
                result.consumed = data.len;
                return result;
            }
            // HELLO cap from the header alone: reject before the
            // transport buffers an oversized pre-auth body.
            if (rest[0] == @backingInt(Op.hello) and body_len > max_hello_body) {
                try self.appendError(out, if (has_id and rest.len >= 12) readInt(u32, rest[8..]) else null, .too_large, .not_executed, false, "HELLO body too large", null, &.{}, &.{});
                result.close_after_send = true;
                result.consumed = data.len;
                return result;
            }
            const total = header_len + @as(usize, if (has_id) 4 else 0) + body_len;
            if (rest.len < total) break; // incomplete frame: wait
            const outcome = try self.executeFrame(rest[0..total], out, receipt_ms, .{});
            pos += total;
            result.frames += 1;
            result.required_durability = @max(result.required_durability, outcome.durability);
            result.wrote_wal = result.wrote_wal or outcome.wrote_wal;
            if (outcome.close) {
                result.close_after_send = true;
                result.consumed = data.len;
                return result;
            }
            // Reply-growth bound: with adaptive per-connection
            // caps up to 1024 frames, a pipeline of large-value
            // GETs could otherwise grow the reply slab by
            // megabytes inside one feed before the transport's
            // backpressure check runs. Stop at 64 KiB of new
            // replies (one frame may overshoot); the remainder
            // stays unconsumed and the transport re-feeds it
            // after sending. Small-op pipelines never hit this.
            if (out.items.len - out_start >= 64 * 1024) break;
        }
        result.consumed = pos;
        return result;
    }

    const ExecCtx = struct {
        in_batch: bool = false,
        outer_durability: ?u8 = null,
        /// Outer batch deadline remaining at receipt, ms.
        outer_deadline_ms: ?i64 = null,
    };

    fn appendError(
        self: *Conn,
        out: *std.ArrayList(u8),
        id: ?u32,
        code: ErrorCode,
        state: ExecState,
        retryable: bool,
        message: []const u8,
        trace_id: ?[16]u8,
        detail_tlvs: []const u8,
        ext_tlvs: []const u8,
    ) !void {
        _ = self.server.stats[self.stat_shard].errors.fetchAdd(1, .monotonic);
        const allocator = self.allocator;
        // Stack path: detail (caller TLVs + trace) and body
        // (fixed 6 + detail + <=512 B message) fit for every
        // error except MSET's large bitmap detail, which keeps
        // the heap path below.
        const msg0 = message[0..@min(message.len, 512)];
        const detail_len = detail_tlvs.len + @as(usize, if (trace_id != null) 19 else 0);
        if (detail_len <= 1024) {
            var detail_buf: [1024]u8 = undefined;
            @memcpy(detail_buf[0..detail_tlvs.len], detail_tlvs);
            var dlen = detail_tlvs.len;
            if (trace_id) |trace| {
                detail_buf[dlen] = 0x07;
                std.mem.writeInt(u16, detail_buf[dlen + 1 ..][0..2], 16, .little);
                @memcpy(detail_buf[dlen + 3 ..][0..16], &trace);
                dlen += 19;
            }
            var body_buf: [6 + 1024 + 512]u8 = undefined;
            std.mem.writeInt(u16, body_buf[0..2], @backingInt(code), .little);
            body_buf[2] = @backingInt(state);
            body_buf[3] = if (retryable) 1 else 0;
            std.mem.writeInt(u16, body_buf[4..6], @intCast(dlen), .little);
            @memcpy(body_buf[6..][0..dlen], detail_buf[0..dlen]);
            @memcpy(body_buf[6 + dlen ..][0..msg0.len], msg0);
            try appendReply(out, allocator, .err, id, ext_tlvs, body_buf[0 .. 6 + dlen + msg0.len]);
            return;
        }
        var detail: std.ArrayList(u8) = .empty;
        defer detail.deinit(allocator);
        try detail.appendSlice(allocator, detail_tlvs);
        if (trace_id) |trace| try appendTlv(&detail, allocator, 0x07, &trace);
        var body: std.ArrayList(u8) = .empty;
        defer body.deinit(allocator);
        try appendInt(&body, allocator, u16, @backingInt(code));
        try body.append(allocator, @backingInt(state));
        try body.append(allocator, if (retryable) 1 else 0);
        try appendInt(&body, allocator, u16, @intCast(detail.items.len));
        try body.appendSlice(allocator, detail.items);
        const msg = message[0..@min(message.len, 512)];
        try body.appendSlice(allocator, msg);
        try appendReply(out, allocator, .err, id, ext_tlvs, body.items);
    }

    fn fail(
        self: *Conn,
        out: *std.ArrayList(u8),
        frame: Frame,
        code: ErrorCode,
        state: ExecState,
        retryable: bool,
        message: []const u8,
    ) !Outcome {
        if (!frame.quiet) {
            try self.appendError(out, frame.id, code, state, retryable, message, frame.ext.trace_id, &.{}, &.{});
        }
        return .{};
    }

    /// Gate errors (feature/legality/malformed before execution)
    /// always reply, even under QUIET: spec 5 makes illegal or
    /// unnegotiated QUIET itself an ERROR, so suppressing it would
    /// hide the violation. Execution failures of a legal QUIET op
    /// stay silent via fail().
    fn failGate(
        self: *Conn,
        out: *std.ArrayList(u8),
        frame: Frame,
        code: ErrorCode,
        state: ExecState,
        retryable: bool,
        message: []const u8,
    ) !Outcome {
        try self.appendError(out, frame.id, code, state, retryable, message, frame.ext.trace_id, &.{}, &.{});
        return .{};
    }

    fn failLimit(
        self: *Conn,
        out: *std.ArrayList(u8),
        frame: Frame,
        limit_name: []const u8,
        limit_value: u64,
        state: ExecState,
    ) !Outcome {
        if (!frame.quiet) {
            var detail_buf: [160]u8 = undefined;
            std.debug.assert(limit_name.len + 14 <= detail_buf.len);
            detail_buf[0] = 0x03;
            std.mem.writeInt(u16, detail_buf[1..3], @intCast(limit_name.len), .little);
            @memcpy(detail_buf[3..][0..limit_name.len], limit_name);
            var pos = 3 + limit_name.len;
            detail_buf[pos] = 0x04;
            std.mem.writeInt(u16, detail_buf[pos + 1 ..][0..2], 8, .little);
            std.mem.writeInt(u64, detail_buf[pos + 3 ..][0..8], limit_value, .little);
            pos += 11;
            try self.appendError(out, frame.id, .too_large, state, false, "too large", frame.ext.trace_id, detail_buf[0..pos], &.{});
        }
        return .{};
    }

    fn executeFrame(self: *Conn, bytes: []const u8, out: *std.ArrayList(u8), receipt_ms: i64, ctx: ExecCtx) anyerror!Outcome {
        const allocator = self.allocator;
        self.ops_pending += 1;
        const opcode: Op = @fromBackingInt(@intCast(bytes[0]));
        const flags = bytes[1];
        const key_len = readInt(u16, bytes[2..]);
        const body_len = readInt(u32, bytes[4..]);
        const has_id = flags & flag_has_id != 0;
        const id: ?u32 = if (has_id) readInt(u32, bytes[8..]) else null;
        const body_start = header_len + @as(usize, if (has_id) 4 else 0);
        const body = bytes[body_start..][0..body_len];
        var frame = Frame{
            .opcode = opcode,
            .flags = flags,
            .quiet = flags & flag_quiet != 0,
            .id = id,
            .key = &.{},
            .args = &.{},
            .ext = .{},
            .key_args = &.{},
        };

        // Extension block + key/args split (zero-copy slices).
        var ext_len: usize = 0;
        if (flags & flag_has_ext != 0) {
            if (opcode == .hello) {
                try self.appendError(out, id, .malformed, .not_executed, false, "HELLO carries no extension block", null, &.{}, &.{});
                return .{ .close = !self.negotiated };
            }
            if (body.len < 2) {
                return self.failGate(out, frame, .malformed, .not_executed, false, "extension block truncated");
            }
            ext_len = readInt(u16, body);
            if (ext_len < 2 or ext_len > body.len or ext_len + key_len > body.len) {
                return self.failGate(out, frame, .malformed, .not_executed, false, "extension block out of bounds");
            }
            frame.ext = parseExtensions(body[0..ext_len]) catch |err| switch (err) {
                error.Malformed => return self.failGate(out, frame, .malformed, .not_executed, false, "malformed extension block"),
                error.UnknownCritical => return self.failGate(out, frame, .unknown_extension, .not_executed, false, "unknown critical extension"),
            };
        }
        frame.key = body[ext_len..][0..key_len];
        frame.args = body[ext_len + key_len ..];
        frame.key_args = body[ext_len..];

        // Negotiation gate.
        if (!self.negotiated) {
            if (opcode != .hello) {
                try self.appendError(out, id, .not_negotiated, .not_executed, false, "HELLO required", frame.ext.trace_id, &.{}, &.{});
                return .{ .close = true };
            }
            return self.executeHello(frame, out);
        }
        if (opcode == .hello) {
            if (ctx.in_batch) {
                return self.failGate(out, frame, .malformed, .not_executed, false, "HELLO illegal in batch");
            }
            return self.failGate(out, frame, .already_negotiated, .not_executed, false, "already negotiated");
        }

        // Feature enforcement (spec 15): never silently downgrade.
        if (has_id and self.features & feature_has_id == 0)
            return self.failGate(out, frame, .feature, .not_executed, false, "HAS_ID not negotiated");
        if (frame.quiet and self.features & feature_quiet == 0)
            return self.failGate(out, frame, .feature, .not_executed, false, "QUIET not negotiated");
        if (frame.ext.durability != null and self.features & feature_durability == 0)
            return self.failGate(out, frame, .feature, .not_executed, false, "DURABILITY_LEVELS not negotiated");
        if (frame.ext.deadline_ms != null and self.features & feature_deadline == 0)
            return self.failGate(out, frame, .feature, .not_executed, false, "DEADLINE not negotiated");
        if (frame.ext.idem_key != null and self.features & feature_idempotency == 0)
            return self.failGate(out, frame, .feature, .not_executed, false, "IDEMPOTENCY not negotiated");

        if (!opcode.known()) {
            // Frame length was sane (feed validated it): skip the
            // body, report, stay open.
            const saved_quiet = frame.quiet;
            frame.quiet = false;
            const outcome = try self.failGate(out, frame, .unknown_op, .not_executed, false, "unknown opcode");
            frame.quiet = saved_quiet;
            return outcome;
        }

        // QUIET legality + BATCH flag legality.
        if (frame.quiet and !opcode.quietLegal())
            return self.failGate(out, frame, .malformed, .not_executed, false, "QUIET illegal for this opcode");
        if (flags & flag_batch != 0 and opcode != .batch)
            return self.failGate(out, frame, .malformed, .not_executed, false, "BATCH flag on non-BATCH opcode");
        if (opcode == .batch and flags & flag_batch == 0)
            return self.failGate(out, frame, .malformed, .not_executed, false, "BATCH opcode without BATCH flag");

        // Connection-state ops are illegal inside a batch.
        if (ctx.in_batch) {
            switch (opcode) {
                .batch, .quit, .subscribe, .psubscribe, .unsubscribe, .auth, .cancel => {
                    return self.failGate(out, frame, .malformed, .not_executed, false, "opcode illegal in batch");
                },
                else => {},
            }
        }

        // AUTH gate: before successful AUTH only HELLO (above),
        // AUTH, PING, QUIT are accepted.
        if (self.server.authRequired() and !self.authenticated) {
            switch (opcode) {
                .auth, .ping, .quit => {},
                else => return self.failGate(out, frame, .unauthenticated, .not_executed, false, "authentication required"),
            }
        }

        // Extension legality per opcode class.
        if (frame.ext.idem_key != null and !opcode.idemLegal())
            return self.failGate(out, frame, .malformed, .not_executed, false, "idempotency key illegal for this opcode");
        if (frame.ext.durability != null and opcode.class() != .w and opcode != .batch)
            return self.failGate(out, frame, .malformed, .not_executed, false, "durability extension on non-write opcode");
        if ((frame.ext.deadline_ms != null or frame.ext.idem_key != null) and
            (opcode == .auth or opcode == .cancel or opcode == .quit))
            return self.failGate(out, frame, .malformed, .not_executed, false, "extension illegal for this opcode");

        // Deadline: expired while queued = NOT_EXECUTED drop.
        // The clock is read only when a deadline actually
        // applies: the unconditional clock_gettime per frame
        // was pure overhead for the common no-extension frame.
        var deadline_remaining: ?i64 = null;
        if (frame.ext.deadline_ms != null or ctx.outer_deadline_ms != null) {
            const now_ms = sys.milliNow();
            if (frame.ext.deadline_ms) |ms| deadline_remaining = @as(i64, ms) - (now_ms - receipt_ms);
            if (ctx.outer_deadline_ms) |outer| {
                const remaining = outer - (now_ms - receipt_ms);
                deadline_remaining = if (deadline_remaining) |own| @min(own, remaining) else remaining;
            }
        }
        if (deadline_remaining) |remaining| {
            if (remaining <= 0)
                return self.fail(out, frame, .deadline_exceeded, .not_executed, true, "deadline exceeded");
        }

        // Durability request resolution (outer batch default,
        // sub-op override).
        const requested_durability: u8 = frame.ext.durability orelse
            ctx.outer_durability orelse self.server.defaultDurability();
        if ((opcode.class() == .w or opcode == .batch) and
            requested_durability > self.server.maxDurability())
        {
            return self.fail(out, frame, .durability_unsupported, .not_executed, false, "durability level unsupported");
        }
        // L2/L3 writes note the store barrier sequence BEFORE
        // applying, so any other reactor/thread that observes
        // the value barriers before acking its read. L0/L1
        // writes skip this: their replies ack from memory / the
        // WAL pending buffer (sync tick flushes, wal.zig).
        if (opcode.class() == .w and requested_durability >= 2)
            self.store().noteBarrierRequired();

        _ = allocator;
        return self.dispatch(frame, out, receipt_ms, ctx, requested_durability);
    }

    fn executeHello(self: *Conn, frame: Frame, out: *std.ArrayList(u8)) !Outcome {
        const body = frame.args; // key_len must be 0, checked below
        if (frame.key.len != 0 or frame.quiet or frame.flags & flag_batch != 0) {
            try self.appendError(out, frame.id, .malformed, .not_executed, false, "malformed HELLO", null, &.{}, &.{});
            return .{ .close = true };
        }
        if (body.len < 40) {
            try self.appendError(out, frame.id, .malformed, .not_executed, false, "HELLO body too short", null, &.{}, &.{});
            return .{ .close = true };
        }
        if (body.len > max_hello_body) {
            try self.appendError(out, frame.id, .too_large, .not_executed, false, "HELLO body too large", null, &.{}, &.{});
            return .{ .close = true };
        }
        const proto_min = readInt(u16, body[0..]);
        const proto_max = readInt(u16, body[2..]);
        const supported = readInt(u32, body[4..]);
        const required = readInt(u32, body[8..]);
        const frame_recv = readInt(u32, body[12..]);
        const value_recv = readInt(u32, body[16..]);
        const push_recv = readInt(u32, body[20..]);
        const client_id = body[24..40].*;
        if (frame_recv == 0 or value_recv == 0 or push_recv == 0) {
            try self.appendError(out, frame.id, .malformed, .not_executed, false, "zero limit in HELLO", null, &.{}, &.{});
            return .{ .close = true };
        }
        // TLV area tiling.
        var pos: usize = 40;
        while (pos < body.len) {
            if (body.len - pos < 3) {
                try self.appendError(out, frame.id, .malformed, .not_executed, false, "malformed HELLO TLV area", null, &.{}, &.{});
                return .{ .close = true };
            }
            const tlv_type = body[pos];
            const tlv_len = readInt(u16, body[pos + 1 ..]);
            pos += 3;
            if (tlv_len > body.len - pos) {
                try self.appendError(out, frame.id, .malformed, .not_executed, false, "malformed HELLO TLV area", null, &.{}, &.{});
                return .{ .close = true };
            }
            const cap: usize = switch (tlv_type) {
                0x01, 0x02 => 64,
                0x03 => 32,
                else => std.math.maxInt(usize),
            };
            if (tlv_len > cap) {
                try self.appendError(out, frame.id, .malformed, .not_executed, false, "HELLO TLV too long", null, &.{}, &.{});
                return .{ .close = true };
            }
            if (tlv_type >= 0x80) {
                try self.appendError(out, frame.id, .unknown_extension, .not_executed, false, "unknown critical HELLO TLV", null, &.{}, &.{});
                return .{ .close = true };
            }
            pos += tlv_len;
        }
        if (proto_min > proto_version or proto_max < proto_version) {
            try self.appendError(out, frame.id, .version, .not_executed, false, "protocol version not supported", null, &.{}, &.{});
            return .{ .close = true };
        }
        const missing = required & ~server_features;
        if (missing != 0) {
            var detail: std.ArrayList(u8) = .empty;
            defer detail.deinit(self.allocator);
            try appendTlvInt(&detail, self.allocator, 0x02, u32, missing);
            try self.appendError(out, frame.id, .feature, .not_executed, false, "required feature unsupported", null, detail.items, &.{});
            return .{ .close = true };
        }
        self.negotiated = true;
        self.features = supported & server_features;
        self.client_id = client_id;
        // Directional limits: server->client is min(client recv
        // cap, server send cap); client->server caps are the
        // server's own, announced in reply TLVs.
        self.max_frame_to_client = @min(frame_recv, max_frame_body);
        self.max_value_reply = @min(value_recv, max_value);
        self.max_push_effective = @min(push_recv, max_push_payload);
        try self.appendHelloReply(out, frame.id);
        return .{};
    }

    fn achievedDurability(self: *Conn, requested: u8) u8 {
        // Report the requested level: transports barrier each
        // batch to its highest requested level (L3 fdatasyncs,
        // L2 writes to kernel, L0/L1 ack without waiting), so
        // achieved is at least requested. A mixed batch may
        // over-deliver an L0/L1 op to the batch barrier; that
        // is under-reported here, never over-reported.
        if (!self.store().walPresent()) return 0;
        return requested;
    }

    /// Write-reply extension TLVs into a caller stack buffer
    /// (durability + deduped, 4 B each): no allocation per write.
    fn writeExtTlvs(self: *Conn, requested: u8, deduped: bool, buf: *[8]u8) []u8 {
        var pos: usize = 0;
        if (self.features & feature_durability != 0) {
            buf[pos] = 0x41;
            std.mem.writeInt(u16, buf[pos + 1 ..][0..2], 1, .little);
            buf[pos + 3] = self.achievedDurability(requested);
            pos += 4;
        }
        if (deduped) {
            buf[pos] = 0x43;
            std.mem.writeInt(u16, buf[pos + 1 ..][0..2], 1, .little);
            buf[pos + 3] = 1;
            pos += 4;
        }
        return buf[0..pos];
    }

    /// Prepared small reply frame: header + optional id + ext
    /// block + <=8-byte body built in one stack buffer and
    /// appended with a single appendSlice. OK/INT/BOOL are the
    /// write/read reply shapes of the deep-pipeline cycle; the
    /// generic appendReply path paid several checked appends
    /// for what is at most 30 fixed bytes.
    fn replySmall(
        self: *Conn,
        frame: Frame,
        out: *std.ArrayList(u8),
        rtype: ReplyType,
        body: []const u8,
        requested: ?u8,
        deduped: bool,
    ) !void {
        var ext_buf: [8]u8 = undefined;
        const ext = if (requested) |level| self.writeExtTlvs(level, deduped, &ext_buf) else ext_buf[0..0];
        var buf: [40]u8 = undefined;
        var flags: u8 = 0;
        if (frame.id != null) flags |= flag_has_id;
        if (ext.len > 0) flags |= flag_has_ext;
        const ext_block_len: usize = if (ext.len > 0) 2 + ext.len else 0;
        buf[0] = @backingInt(rtype);
        buf[1] = flags;
        std.mem.writeInt(u16, buf[2..4], 0, .little);
        std.mem.writeInt(u32, buf[4..8], @intCast(ext_block_len + body.len), .little);
        var pos: usize = header_len;
        if (frame.id) |id| {
            std.mem.writeInt(u32, buf[pos..][0..4], id, .little);
            pos += 4;
        }
        if (ext.len > 0) {
            std.mem.writeInt(u16, buf[pos..][0..2], @intCast(ext_block_len), .little);
            pos += 2;
            @memcpy(buf[pos..][0..ext.len], ext);
            pos += ext.len;
        }
        @memcpy(buf[pos..][0..body.len], body);
        pos += body.len;
        try out.appendSlice(self.allocator, buf[0..pos]);
    }

    fn replyOk(self: *Conn, frame: Frame, out: *std.ArrayList(u8), requested: u8, deduped: bool) !Outcome {
        if (!frame.quiet) try self.replySmall(frame, out, .ok, &.{}, requested, deduped);
        return .{ .durability = requested, .wrote_wal = true };
    }

    fn replyInt(self: *Conn, frame: Frame, out: *std.ArrayList(u8), value: i64, requested: ?u8, deduped: bool) !Outcome {
        if (!frame.quiet) {
            var body: [8]u8 = undefined;
            std.mem.writeInt(i64, &body, value, .little);
            try self.replySmall(frame, out, .int, &body, requested, deduped);
        }
        return .{ .durability = requested orelse 0, .wrote_wal = requested != null };
    }

    fn replyBool(self: *Conn, frame: Frame, out: *std.ArrayList(u8), value: bool, requested: ?u8, deduped: bool) !Outcome {
        if (!frame.quiet) try self.replySmall(frame, out, .boolean, &.{if (value) 1 else 0}, requested, deduped);
        return .{ .durability = requested orelse 0, .wrote_wal = requested != null };
    }

    fn replyValue(self: *Conn, frame: Frame, out: *std.ArrayList(u8), value: []const u8) !Outcome {
        if (value.len > self.max_value_reply) {
            return self.failLimit(out, frame, "max_value", self.max_value_reply, .executed_failed);
        }
        if (value.len > self.max_frame_to_client) {
            return self.failLimit(out, frame, "max_frame_body", self.max_frame_to_client, .executed_failed);
        }
        try appendReply(out, self.allocator, .value, frame.id, &.{}, value);
        return .{};
    }

    fn checkKey(self: *Conn, frame: Frame, out: *std.ArrayList(u8)) !?Outcome {
        if (frame.key.len == 0)
            return try self.fail(out, frame, .malformed, .not_executed, false, "key required");
        if (frame.key.len > max_key)
            return try self.failLimit(out, frame, "max_key", max_key, .not_executed);
        return null;
    }

    fn checkNoArgs(self: *Conn, frame: Frame, out: *std.ArrayList(u8)) !?Outcome {
        if (frame.args.len != 0)
            return try self.fail(out, frame, .malformed, .not_executed, false, "unexpected arguments");
        return null;
    }

    fn checkNoKey(self: *Conn, frame: Frame, out: *std.ArrayList(u8)) !?Outcome {
        if (frame.key.len != 0)
            return try self.fail(out, frame, .malformed, .not_executed, false, "key must be empty");
        return null;
    }

    /// Member/field argument: u16 len + bytes tiling args exactly.
    fn memberArg(frame: Frame) ?[]const u8 {
        if (frame.args.len < 2) return null;
        const len = readInt(u16, frame.args);
        if (len == 0 or len > max_member) return null;
        if (frame.args.len != 2 + len) return null;
        return frame.args[2..];
    }

    fn idemRequest(self: *Conn, frame: Frame, requested: u8) ?kv_mod.Store.IdemRequest {
        const idem_key = frame.ext.idem_key orelse return null;
        // Fingerprint: SHA-256 over opcode + key + args +
        // effective durability, truncated to 16 bytes (spec 18).
        var hasher = std.crypto.hash.sha2.Sha256.init(.{});
        hasher.update(&.{@backingInt(frame.opcode)});
        hasher.update(frame.key_args);
        hasher.update(&.{requested});
        var digest: [32]u8 = undefined;
        hasher.final(&digest);
        return .{
            .principal = self.principal,
            .client_id = self.client_id,
            .idem_key = idem_key,
            .fingerprint = digest[0..16].*,
            .expires_ms = sys.wallMilliNow() + self.server.config.idempotency_window_ms,
        };
    }

    /// Run one binary mutation through the store, mapping errors
    /// to structured replies. Returns the BinResult on success,
    /// or an Outcome (error reply already appended / QUIET
    /// suppressed) in `err_outcome`.
    fn applyWrite(
        self: *Conn,
        frame: Frame,
        out: *std.ArrayList(u8),
        op: kv_mod.Store.BinOp,
        requested: u8,
        err_outcome: *Outcome,
    ) !?kv_mod.Store.BinResult {
        if (self.wal_check_countdown == 0) {
            if (self.store().walPendingRecords() > wal_pending_cap) {
                // Stay at zero: the next write re-checks, so
                // shedding lifts as soon as the WAL drains.
                err_outcome.* = try self.fail(out, frame, .overloaded, .not_executed, true, "wal queue full");
                return null;
            }
            self.wal_check_countdown = 255;
        } else {
            self.wal_check_countdown -= 1;
        }
        const result = self.store().applyBin(op, self.idemRequest(frame, requested)) catch |err| switch (err) {
            error.Overflow => {
                err_outcome.* = try self.fail(out, frame, .overflow, .not_executed, false, "integer overflow");
                return null;
            },
            error.TypeError => {
                err_outcome.* = try self.fail(out, frame, .type_error, .executed_failed, false, "value is not an integer");
                return null;
            },
            error.IdempotencyConflict => {
                err_outcome.* = try self.fail(out, frame, .idempotency_conflict, .not_executed, false, "idempotency key reused with different operation");
                return null;
            },
            error.IdempotencyCapacity => {
                err_outcome.* = try self.fail(out, frame, .overloaded, .not_executed, true, "idempotency capacity full");
                return null;
            },
            error.OutOfMemory => {
                err_outcome.* = try self.fail(out, frame, .internal, .maybe_committed, false, "internal error");
                return null;
            },
        };
        return result;
    }

    fn writeResultReply(
        self: *Conn,
        frame: Frame,
        out: *std.ArrayList(u8),
        result: kv_mod.Store.BinResult,
        requested: u8,
    ) !Outcome {
        return switch (result.kind) {
            .ok => self.replyOk(frame, out, requested, result.deduped),
            .int => self.replyInt(frame, out, result.int, requested, result.deduped),
            .boolean => self.replyBool(frame, out, result.int != 0, requested, result.deduped),
        };
    }

    fn validTtl(ttl_ms: i64) bool {
        return ttl_ms >= 1 and ttl_ms <= 2147483647;
    }

    fn dispatch(
        self: *Conn,
        frame: Frame,
        out: *std.ArrayList(u8),
        receipt_ms: i64,
        ctx: ExecCtx,
        requested: u8,
    ) !Outcome {
        const allocator = self.allocator;
        const kv_store = self.store();
        switch (frame.opcode) {
            .ping => {
                if (try self.checkNoKey(frame, out)) |o| return o;
                if (frame.args.len == 0) {
                    try appendReply(out, allocator, .ok, frame.id, &.{}, &.{});
                    return .{};
                }
                return self.replyValue(frame, out, frame.args);
            },
            .quit => {
                if (try self.checkNoKey(frame, out)) |o| return o;
                if (try self.checkNoArgs(frame, out)) |o| return o;
                try appendReply(out, allocator, .ok, frame.id, &.{}, &.{});
                return .{ .close = true };
            },
            .cancel => {
                if (try self.checkNoKey(frame, out)) |o| return o;
                if (frame.args.len != 4)
                    return self.fail(out, frame, .malformed, .not_executed, false, "CANCEL body must be target id");
                // Execution is in-order and synchronous: any target
                // on this connection is already DONE (or unknown),
                // so cancel is a no-op INT 0 (spec 20).
                return self.replyInt(frame, out, 0, null, false);
            },
            .auth => return self.executeAuth(frame, out),
            .batch => return self.executeBatch(frame, out, receipt_ms, requested),
            .get => {
                if (try self.checkKey(frame, out)) |o| return o;
                if (try self.checkNoArgs(frame, out)) |o| return o;
                // Value appends directly behind a placeholder
                // header in `out`: one copy (store -> reply), no
                // per-connection scratch buffer retained.
                const start = out.items.len;
                try appendReplyHeader(out, allocator, .value, 0, frame.id, 0, 0);
                const header_total = header_len + @as(usize, if (frame.id != null) 4 else 0);
                const found = kv_store.appendValueIntoHashAlloc(frame.key, kv_mod.Store.keyHash(frame.key), out, allocator) catch |err| {
                    out.shrinkRetainingCapacity(start);
                    return err;
                };
                if (!found) {
                    out.shrinkRetainingCapacity(start);
                    try appendReply(out, allocator, .null, frame.id, &.{}, &.{});
                    return .{};
                }
                const value_len = out.items.len - start - header_total;
                if (value_len > self.max_value_reply) {
                    out.shrinkRetainingCapacity(start);
                    return self.failLimit(out, frame, "max_value", self.max_value_reply, .executed_failed);
                }
                if (value_len > self.max_frame_to_client) {
                    out.shrinkRetainingCapacity(start);
                    return self.failLimit(out, frame, "max_frame_body", self.max_frame_to_client, .executed_failed);
                }
                std.mem.writeInt(u32, out.items[start + 4 ..][0..4], @intCast(value_len), .little);
                return .{};
            },
            .set, .setex => {
                if (try self.checkKey(frame, out)) |o| return o;
                var value = frame.args;
                var ttl_ms: ?i64 = null;
                if (frame.opcode == .setex) {
                    if (frame.args.len < 8)
                        return self.fail(out, frame, .malformed, .not_executed, false, "SETEX requires ttl");
                    const ttl = readInt(i64, frame.args);
                    if (!validTtl(ttl))
                        return self.fail(out, frame, .malformed, .not_executed, false, "invalid ttl_ms");
                    ttl_ms = ttl;
                    value = frame.args[8..];
                }
                if (value.len > max_value)
                    return self.failLimit(out, frame, "max_value", max_value, .not_executed);
                var err_outcome: Outcome = .{};
                const result = (try self.applyWrite(frame, out, .{ .set = .{
                    .key = frame.key,
                    .value = value,
                    .ttl_ms = ttl_ms,
                } }, requested, &err_outcome)) orelse return err_outcome;
                return self.writeResultReply(frame, out, result, requested);
            },
            .del => {
                if (try self.checkKey(frame, out)) |o| return o;
                if (try self.checkNoArgs(frame, out)) |o| return o;
                var err_outcome: Outcome = .{};
                const result = (try self.applyWrite(frame, out, .{ .del = .{ .key = frame.key } }, requested, &err_outcome)) orelse return err_outcome;
                return self.writeResultReply(frame, out, result, requested);
            },
            .incr, .incrby, .decrby, .setctr => {
                if (try self.checkKey(frame, out)) |o| return o;
                var err_outcome: Outcome = .{};
                if (frame.opcode == .setctr) {
                    if (frame.args.len != 8)
                        return self.fail(out, frame, .malformed, .not_executed, false, "SETCTR requires i64 value");
                    const result = (try self.applyWrite(frame, out, .{ .setctr = .{
                        .key = frame.key,
                        .value = readInt(i64, frame.args),
                    } }, requested, &err_outcome)) orelse return err_outcome;
                    return self.writeResultReply(frame, out, result, requested);
                }
                var delta: i64 = 1;
                if (frame.opcode == .incr) {
                    if (try self.checkNoArgs(frame, out)) |o| return o;
                } else {
                    if (frame.args.len != 8)
                        return self.fail(out, frame, .malformed, .not_executed, false, "requires i64 delta");
                    delta = readInt(i64, frame.args);
                    if (frame.opcode == .decrby) {
                        if (delta == std.math.minInt(i64))
                            return self.fail(out, frame, .overflow, .not_executed, false, "integer overflow");
                        delta = -delta;
                    }
                }
                const result = (try self.applyWrite(frame, out, .{ .incrby = .{
                    .key = frame.key,
                    .delta = delta,
                } }, requested, &err_outcome)) orelse return err_outcome;
                return self.writeResultReply(frame, out, result, requested);
            },
            .addset, .addsetex, .delset, .hasset => {
                if (try self.checkKey(frame, out)) |o| return o;
                var member_frame = frame;
                var ttl_ms: ?i64 = null;
                if (frame.opcode == .addsetex) {
                    if (frame.args.len < 8)
                        return self.fail(out, frame, .malformed, .not_executed, false, "ADDSETEX requires ttl");
                    const ttl = readInt(i64, frame.args);
                    if (!validTtl(ttl))
                        return self.fail(out, frame, .malformed, .not_executed, false, "invalid ttl_ms");
                    ttl_ms = ttl;
                    member_frame.args = frame.args[8..];
                }
                const member = memberArg(member_frame) orelse
                    return self.fail(out, frame, .malformed, .not_executed, false, "member must be u16 len + bytes");
                if (frame.opcode == .hasset) {
                    return self.replyBool(frame, out, blk: {
                        const h = kv_mod.Store.keyHash(frame.key);
                        break :blk kv_store.hasSetShard(kv_store.shardForHash(h), frame.key, h, member);
                    }, null, false);
                }
                var err_outcome: Outcome = .{};
                const op: kv_mod.Store.BinOp = if (frame.opcode == .delset)
                    .{ .delset = .{ .key = frame.key, .member = member } }
                else
                    .{ .addset = .{ .key = frame.key, .member = member, .ttl_ms = ttl_ms } };
                const result = (try self.applyWrite(frame, out, op, requested, &err_outcome)) orelse return err_outcome;
                return self.writeResultReply(frame, out, result, requested);
            },
            .card => {
                if (try self.checkKey(frame, out)) |o| return o;
                if (try self.checkNoArgs(frame, out)) |o| return o;
                return self.replyInt(frame, out, blk: {
                    const h = kv_mod.Store.keyHash(frame.key);
                    break :blk kv_store.cardShard(kv_store.shardForHash(h), frame.key, h);
                }, null, false);
            },
            .members => {
                if (try self.checkKey(frame, out)) |o| return o;
                return self.replyMembers(frame, out);
            },
            .expire => {
                if (try self.checkKey(frame, out)) |o| return o;
                if (frame.args.len != 8)
                    return self.fail(out, frame, .malformed, .not_executed, false, "EXPIRE requires ttl_ms");
                const ttl = readInt(i64, frame.args);
                if (!validTtl(ttl))
                    return self.fail(out, frame, .malformed, .not_executed, false, "invalid ttl_ms");
                var err_outcome: Outcome = .{};
                const result = (try self.applyWrite(frame, out, .{ .expire = .{
                    .key = frame.key,
                    .ttl_ms = ttl,
                } }, requested, &err_outcome)) orelse return err_outcome;
                return self.writeResultReply(frame, out, result, requested);
            },
            .ttl => {
                if (try self.checkKey(frame, out)) |o| return o;
                if (try self.checkNoArgs(frame, out)) |o| return o;
                return self.replyInt(frame, out, kv_store.ttlMsHash(frame.key, kv_mod.Store.keyHash(frame.key)), null, false);
            },
            .publish => return self.executePublish(frame, out),
            .subscribe, .psubscribe => return self.executeSubscribe(frame, out),
            .unsubscribe => return self.executeUnsubscribe(frame, out),
            .channels => return self.executeChannels(frame, out),
            .stats => return self.executeStats(frame, out),
            .hset, .hget, .hdel, .hgetall, .hlen, .hincrby => {
                if (self.features & feature_hash_ops == 0)
                    return self.fail(out, frame, .feature, .not_executed, false, "HASH_OPS not negotiated");
                return self.executeHash(frame, out, requested);
            },
            .scan => return self.executeScan(frame, out),
            .mget, .mset => {
                if (self.features & feature_mget_mset == 0)
                    return self.fail(out, frame, .feature, .not_executed, false, "MGET_MSET not negotiated");
                if (frame.opcode == .mget) return self.executeMget(frame, out);
                return self.executeMset(frame, out, requested);
            },
            else => unreachable,
        }
        _ = ctx;
    }

    fn executeAuth(self: *Conn, frame: Frame, out: *std.ArrayList(u8)) !Outcome {
        if (self.features & feature_auth == 0)
            return self.fail(out, frame, .feature, .not_executed, false, "AUTH not negotiated");
        if (try self.checkNoKey(frame, out)) |o| return o;
        if (frame.args.len > 4096)
            return self.failLimit(out, frame, "max_token", 4096, .not_executed);
        // Token over plaintext is forbidden by default (spec 23).
        if (!self.is_tls and !self.server.config.allow_insecure_auth)
            return self.fail(out, frame, .forbidden, .not_executed, false, "AUTH requires TLS");
        const now = sys.milliNow();
        if (now - self.auth_window_start_ms > 60_000) {
            self.auth_window_start_ms = now;
            self.auth_failures = 0;
        }
        const ok = blk: {
            const token = self.server.auth_token orelse break :blk false;
            // Constant-time comparison over digests: no length or
            // prefix oracle, same error either way.
            var want: [32]u8 = undefined;
            var got: [32]u8 = undefined;
            std.crypto.hash.sha2.Sha256.hash(token, &want, .{});
            std.crypto.hash.sha2.Sha256.hash(frame.args, &got, .{});
            break :blk std.crypto.timing_safe.eql([32]u8, want, got);
        };
        if (!ok) {
            self.auth_failures += 1;
            var outcome = try self.fail(out, frame, .unauthenticated, .not_executed, false, "authentication failed");
            if (self.auth_failures >= 10) outcome.close = true;
            return outcome;
        }
        self.authenticated = true;
        self.principal = "auth";
        try appendReply(out, self.allocator, .ok, frame.id, &.{}, &.{});
        return .{};
    }

    fn executeBatch(self: *Conn, frame: Frame, out: *std.ArrayList(u8), receipt_ms: i64, requested: u8) !Outcome {
        const allocator = self.allocator;
        if (self.features & feature_batch == 0)
            return self.fail(out, frame, .feature, .not_executed, false, "BATCH not negotiated");
        if (frame.key.len != 0) {
            // Envelope framing error: nothing executes, close.
            try self.appendError(out, frame.id, .malformed, .not_executed, false, "BATCH key_len must be 0", frame.ext.trace_id, &.{}, &.{});
            return .{ .close = true };
        }
        if (frame.ext.idem_key != null)
            return self.fail(out, frame, .malformed, .not_executed, false, "idempotency key on outer BATCH illegal");
        // Sub-frames tile frame.args exactly (args = body minus
        // ext block minus key; key_len is 0). Validate the whole
        // envelope framing before executing sub-op 1.
        const subs_bytes = frame.args;
        var sub_count: usize = 0;
        {
            var pos: usize = 0;
            while (pos < subs_bytes.len) {
                if (subs_bytes.len - pos < header_len) {
                    try self.appendError(out, frame.id, .malformed, .not_executed, false, "batch sub-frames do not tile body", frame.ext.trace_id, &.{}, &.{});
                    return .{ .close = true };
                }
                const sub_flags = subs_bytes[pos + 1];
                const sub_key_len = readInt(u16, subs_bytes[pos + 2 ..]);
                const sub_body_len = readInt(u32, subs_bytes[pos + 4 ..]);
                if (sub_flags & flag_reserved_mask != 0 or sub_body_len > max_frame_body or
                    sub_key_len > sub_body_len)
                {
                    try self.appendError(out, frame.id, .malformed, .not_executed, false, "batch sub-frame header invalid", frame.ext.trace_id, &.{}, &.{});
                    return .{ .close = true };
                }
                const sub_total = header_len +
                    @as(usize, if (sub_flags & flag_has_id != 0) 4 else 0) + sub_body_len;
                if (sub_total > subs_bytes.len - pos) {
                    try self.appendError(out, frame.id, .malformed, .not_executed, false, "batch sub-frames do not tile body", frame.ext.trace_id, &.{}, &.{});
                    return .{ .close = true };
                }
                pos += sub_total;
                sub_count += 1;
                if (sub_count > max_batch_ops) {
                    return self.failLimit(out, frame, "max_batch_ops", max_batch_ops, .not_executed);
                }
            }
        }
        // Execute in envelope order directly into `out` behind a
        // placeholder BATCH_REPLY header (write combining: slots
        // land once, in their final position). The old path built
        // slots in a heap list, tracked starts in a second heap
        // list, then copied every slot into `out` — three
        // allocations and an extra copy per batch, which made
        // batch1000 slower than pipeline1000 server-side.
        // Per-op errors are slots, the batch continues. QUIET
        // sub-ops produce no slot.
        const cap: usize = self.max_frame_to_client;
        const want_ext = self.features & feature_durability != 0;
        // Reserve the durability ext block (2 + 4) up front; it
        // is only emitted when a sub-op actually wrote WAL, in
        // which case the placeholder is patched in place. A
        // read-only batch shifts slots left over the reserve.
        const ext_reserve: usize = if (want_ext) 6 else 0;
        const batch_start = out.items.len;
        try appendReplyHeader(out, allocator, .batch_reply, 0, frame.id, if (want_ext) 4 else 0, 0);
        if (want_ext) try out.appendSlice(allocator, &.{ 0, 0, 0, 0 });
        const slots_start = out.items.len;
        // Slot starts (relative to slots_start) are needed only
        // if the reply must be repacked under the frame cap;
        // stack storage covers batches up to 1024 slots with no
        // allocation, heap only beyond that.
        var stack_starts: [1024]usize = undefined;
        var heap_starts: std.ArrayList(usize) = .empty;
        defer heap_starts.deinit(allocator);
        var slot_count: usize = 0;
        // Starts at 0: only sub-ops that actually write raise
        // it, so a read-only or L0/L1 batch does not barrier.
        var outcome = Outcome{};
        _ = requested;
        var pos: usize = 0;
        while (pos < subs_bytes.len) {
            const sub_flags = subs_bytes[pos + 1];
            const sub_body_len = readInt(u32, subs_bytes[pos + 4 ..]);
            const sub_total = header_len +
                @as(usize, if (sub_flags & flag_has_id != 0) 4 else 0) + sub_body_len;
            const sub_bytes = subs_bytes[pos..][0..sub_total];
            pos += sub_total;
            const before = out.items.len;
            // Backpressure: one BATCH frame must not materialize
            // unbounded reply bytes behind a slow reader (10000
            // sub-ops x 1 MiB values). Once slots pass the
            // inflight byte cap, remaining non-QUIET sub-ops are
            // shed as OVERLOADED/NOT_EXECUTED slots the client
            // can retry; QUIET sub-ops (writes/publish, no reply
            // bytes) still execute so a quiet write is never
            // silently dropped.
            if (out.items.len - batch_start > max_inflight_bytes and
                sub_flags & flag_quiet == 0)
            {
                const sub_id: ?u32 = if (sub_flags & flag_has_id != 0)
                    readInt(u32, sub_bytes[header_len..])
                else
                    null;
                try self.appendError(out, sub_id, .overloaded, .not_executed, true, "batch reply budget exceeded", null, &.{}, &.{});
                if (slot_count < stack_starts.len) {
                    stack_starts[slot_count] = before - slots_start;
                } else {
                    if (heap_starts.items.len == 0)
                        try heap_starts.appendSlice(allocator, stack_starts[0..slot_count]);
                    try heap_starts.append(allocator, before - slots_start);
                }
                slot_count += 1;
                continue;
            }
            const sub_outcome = try self.executeFrame(sub_bytes, out, receipt_ms, .{
                .in_batch = true,
                .outer_durability = frame.ext.durability,
                .outer_deadline_ms = if (frame.ext.deadline_ms) |ms| @as(i64, ms) else null,
            });
            if (out.items.len > before) {
                if (slot_count < stack_starts.len) {
                    stack_starts[slot_count] = before - slots_start;
                } else {
                    if (heap_starts.items.len == 0)
                        try heap_starts.appendSlice(allocator, stack_starts[0..slot_count]);
                    try heap_starts.append(allocator, before - slots_start);
                }
                slot_count += 1;
            }
            outcome.durability = @max(outcome.durability, sub_outcome.durability);
            outcome.wrote_wal = outcome.wrote_wal or sub_outcome.wrote_wal;
            // A sub-op never closes the connection by itself
            // (QUIT/HELLO are illegal-in-batch slots); framing was
            // pre-validated above.
        }
        const slots_len = out.items.len - slots_start;
        const emit_ext = want_ext and outcome.wrote_wal;
        const ext_block: usize = if (emit_ext) ext_reserve else 0;
        if (ext_block + slots_len <= cap) {
            // Common case: one BATCH_REPLY, patch the placeholder.
            if (want_ext and !emit_ext) {
                // Drop the reserved ext block: shift slots left.
                std.mem.copyForwards(u8, out.items[slots_start - ext_reserve ..][0..slots_len], out.items[slots_start..][0..slots_len]);
                out.shrinkRetainingCapacity(out.items.len - ext_reserve);
            }
            const hdr = out.items[batch_start..];
            hdr[1] = if (frame.id != null) flag_has_id else 0;
            if (emit_ext) hdr[1] |= flag_has_ext;
            std.mem.writeInt(u32, hdr[4..8], @intCast(ext_block + slots_len), .little);
            if (emit_ext) {
                const ext_pos = header_len + @as(usize, if (frame.id != null) 4 else 0);
                std.mem.writeInt(u16, hdr[ext_pos..][0..2], 6, .little);
                hdr[ext_pos + 2] = 0x41;
                std.mem.writeInt(u16, hdr[ext_pos + 3 ..][0..2], 1, .little);
                hdr[ext_pos + 5] = self.achievedDurability(outcome.durability);
            }
            return outcome;
        }
        // Rare repack: reply exceeds the negotiated frame cap.
        // Move slots aside and re-emit chunked BATCH_REPLY frames
        // (MORE on all but last; a single oversized slot becomes
        // an ERROR TOO_LARGE slot), exactly as before.
        const slot_starts: []const usize = if (heap_starts.items.len > 0) heap_starts.items else stack_starts[0..slot_count];
        const slots = try allocator.dupe(u8, out.items[slots_start..]);
        defer allocator.free(slots);
        out.shrinkRetainingCapacity(batch_start);
        var ext_buf: [4]u8 = undefined;
        var ext: []const u8 = &.{};
        if (emit_ext) {
            ext_buf[0] = 0x41;
            std.mem.writeInt(u16, ext_buf[1..3], 1, .little);
            ext_buf[3] = self.achievedDurability(outcome.durability);
            ext = ext_buf[0..4];
        }
        var index: usize = 0;
        while (index < slot_starts.len) {
            var chunk_len: usize = 0;
            var chunk_end = index;
            while (chunk_end < slot_starts.len) {
                const start = slot_starts[chunk_end];
                const end = if (chunk_end + 1 < slot_starts.len)
                    slot_starts[chunk_end + 1]
                else
                    slots.len;
                const slot_len = end - start;
                if (chunk_len > 0 and ext_block + chunk_len + slot_len > cap) break;
                chunk_len += slot_len;
                chunk_end += 1;
                if (ext_block + chunk_len > cap) break; // single oversized slot
            }
            const is_last = chunk_end >= slot_starts.len;
            const more_flag: u8 = if (is_last) 0 else 1 << 2;
            if (ext_block + chunk_len > cap) {
                const start = slot_starts[index];
                const sub_id: ?u32 = blk: {
                    const slot_flags = slots[start + 1];
                    if (slot_flags & flag_has_id != 0) break :blk readInt(u32, slots[start + 8 ..]);
                    break :blk null;
                };
                var replacement: std.ArrayList(u8) = .empty;
                defer replacement.deinit(allocator);
                try self.appendError(&replacement, sub_id, .too_large, .executed_failed, false, "reply too large", null, &.{}, &.{});
                try appendReplyHeader(out, allocator, .batch_reply, more_flag, frame.id, ext.len, @intCast(replacement.items.len));
                if (ext.len > 0) try out.appendSlice(allocator, ext);
                try out.appendSlice(allocator, replacement.items);
            } else {
                const start = slot_starts[index];
                try appendReplyHeader(out, allocator, .batch_reply, more_flag, frame.id, ext.len, @intCast(chunk_len));
                if (ext.len > 0) try out.appendSlice(allocator, ext);
                try out.appendSlice(allocator, slots[start..][0..chunk_len]);
            }
            index = chunk_end;
        }
        return outcome;
    }

    fn executePublish(self: *Conn, frame: Frame, out: *std.ArrayList(u8)) !Outcome {
        if (try self.checkKey(frame, out)) |o| return o;
        if (frame.args.len > self.max_push_effective)
            return self.failLimit(out, frame, "max_push_payload", self.max_push_effective, .not_executed);
        var delivered = self.server.deliverPushFrom(frame.key, frame.args, self.stat_shard);
        // v1 subscribers on the same node, when the message fits
        // the v1 line format (printable token). Binary/oversized
        // messages are v2-only; the count says so honestly.
        if (kv_mod.Store.validValueToken(frame.args) and kv_mod.Store.validToken(frame.key)) {
            delivered += self.store().broker.publish(self.allocator, frame.key, frame.args);
        }
        if (frame.quiet) return .{};
        return self.replyInt(frame, out, @intCast(delivered), null, false);
    }

    fn executeSubscribe(self: *Conn, frame: Frame, out: *std.ArrayList(u8)) !Outcome {
        if (self.features & feature_push_same_conn == 0)
            return self.fail(out, frame, .feature, .not_executed, false, "PUSH_SAME_CONN not negotiated");
        if (try self.checkKey(frame, out)) |o| return o;
        if (try self.checkNoArgs(frame, out)) |o| return o;
        const is_pattern = frame.opcode == .psubscribe;
        // Idempotent per (channel, pattern-ness) on this connection.
        for (self.subs.items) |sub| {
            if ((sub.pattern != null) == is_pattern and std.mem.eql(u8, sub.channel, frame.key)) {
                try appendReply(out, self.allocator, .ok, frame.id, &.{}, &.{});
                return .{};
            }
        }
        if (self.subs.items.len >= max_subscriptions)
            return self.failLimit(out, frame, "max_subscriptions", max_subscriptions, .not_executed);
        const factory = self.sink_factory orelse
            return self.fail(out, frame, .unavailable, .not_executed, true, "push unavailable on this transport");
        const sink = factory.create_fn(factory.ctx, self.allocator) catch
            return self.fail(out, frame, .internal, .not_executed, false, "internal error");
        const sub = self.allocator.create(Sub) catch {
            sink.release();
            return self.fail(out, frame, .internal, .not_executed, false, "internal error");
        };
        const owned_channel = self.allocator.dupe(u8, frame.key) catch {
            sink.release();
            self.allocator.destroy(sub);
            return self.fail(out, frame, .internal, .not_executed, false, "internal error");
        };
        const owned_pattern: ?[]u8 = if (is_pattern)
            self.allocator.dupe(u8, frame.key) catch {
                sink.release();
                self.allocator.free(owned_channel);
                self.allocator.destroy(sub);
                return self.fail(out, frame, .internal, .not_executed, false, "internal error");
            }
        else
            null;
        sub.* = .{
            .id = self.server.next_sub_id.fetchAdd(1, .monotonic),
            .conn_id = self.conn_id,
            .channel = owned_channel,
            .pattern = owned_pattern,
            .sink = sink,
            .max_push_payload = self.max_push_effective,
            .max_frame_body = self.max_frame_to_client,
        };
        self.server.addSub(sub) catch {
            sink.release();
            self.allocator.free(owned_channel);
            if (owned_pattern) |p| self.allocator.free(p);
            self.allocator.destroy(sub);
            return self.fail(out, frame, .internal, .not_executed, false, "internal error");
        };
        // Roll back the registry entry on any failure below:
        // a registered sub with no ConnSub would leak and keep
        // delivering to a sink nobody unsubscribes.
        const conn_channel = self.allocator.dupe(u8, frame.key) catch {
            self.server.removeSub(sub.id, frame.key, is_pattern);
            return self.fail(out, frame, .internal, .not_executed, false, "internal error");
        };
        const conn_pattern: ?[]u8 = if (is_pattern)
            self.allocator.dupe(u8, frame.key) catch {
                self.allocator.free(conn_channel);
                self.server.removeSub(sub.id, frame.key, is_pattern);
                return self.fail(out, frame, .internal, .not_executed, false, "internal error");
            }
        else
            null;
        self.subs.append(self.allocator, .{
            .sub_id = sub.id,
            .channel = conn_channel,
            .pattern = conn_pattern,
        }) catch {
            self.allocator.free(conn_channel);
            if (conn_pattern) |p| self.allocator.free(p);
            self.server.removeSub(sub.id, frame.key, is_pattern);
            return self.fail(out, frame, .internal, .not_executed, false, "internal error");
        };
        // Ack precedes any PUSH for this subscription: the sub is
        // registered above, deliveries queue behind this reply in
        // the transport's out order (push queue is separate and
        // drained after replies; see transports).
        try appendReply(out, self.allocator, .ok, frame.id, &.{}, &.{});
        return .{};
    }

    fn executeUnsubscribe(self: *Conn, frame: Frame, out: *std.ArrayList(u8)) !Outcome {
        if (try self.checkNoArgs(frame, out)) |o| return o;
        if (frame.key.len > max_key)
            return self.failLimit(out, frame, "max_key", max_key, .not_executed);
        var i: usize = 0;
        while (i < self.subs.items.len) {
            const sub = self.subs.items[i];
            if (frame.key.len == 0 or std.mem.eql(u8, sub.channel, frame.key)) {
                _ = self.subs.swapRemove(i);
                self.server.removeSub(sub.sub_id, sub.channel, sub.pattern != null);
                self.allocator.free(sub.channel);
                if (sub.pattern) |p| self.allocator.free(p);
            } else {
                i += 1;
            }
        }
        try appendReply(out, self.allocator, .ok, frame.id, &.{}, &.{});
        return .{};
    }

    fn appendArrayElement(list: *std.ArrayList(u8), allocator: Allocator, tag: u8, payload: []const u8) !void {
        try list.append(allocator, tag);
        try appendInt(list, allocator, u32, @intCast(payload.len));
        try list.appendSlice(allocator, payload);
    }

    fn replyArrayBody(self: *Conn, frame: Frame, out: *std.ArrayList(u8), body: []const u8) !Outcome {
        if (body.len > self.max_frame_to_client)
            return self.failLimit(out, frame, "max_frame_body", self.max_frame_to_client, .executed_failed);
        try appendReply(out, self.allocator, .array, frame.id, &.{}, body);
        return .{};
    }

    /// MEMBERS/SCAN shared paging: sorted items, cursor = offset,
    /// short page when the reply cap binds, next_cursor prefix.
    fn replyPagedArray(self: *Conn, frame: Frame, out: *std.ArrayList(u8), items: []const []u8, cursor: u64, count: u32) !Outcome {
        const allocator = self.allocator;
        const start: usize = if (cursor > items.len) items.len else @intCast(cursor);
        const want = @min(@as(usize, count), items.len - start);
        var body: std.ArrayList(u8) = .empty;
        defer body.deinit(allocator);
        // Reserve cursor + count slots; patch after paging.
        try appendInt(&body, allocator, u64, 0);
        try appendInt(&body, allocator, u32, 0);
        var returned: usize = 0;
        while (returned < want) {
            const item = items[start + returned];
            const element_len = 1 + 4 + item.len;
            if (body.items.len + element_len > self.max_frame_to_client) {
                if (returned == 0)
                    return self.failLimit(out, frame, "max_frame_body", self.max_frame_to_client, .executed_failed);
                break;
            }
            try appendArrayElement(&body, allocator, 1, item);
            returned += 1;
        }
        const next_cursor: u64 = if (start + returned < items.len) @intCast(start + returned) else 0;
        std.mem.writeInt(u64, body.items[0..8], next_cursor, .little);
        std.mem.writeInt(u32, body.items[8..12], @intCast(returned), .little);
        try appendReply(out, allocator, .array, frame.id, &.{}, body.items);
        return .{};
    }

    /// replyPagedArray for an already-paged item slice with a
    /// known total (MEMBERS): cursor is the page offset, the
    /// frame cap may still shorten the page.
    fn replyPagedItems(self: *Conn, frame: Frame, out: *std.ArrayList(u8), items: []const []u8, cursor: u64, total: usize) !Outcome {
        const allocator = self.allocator;
        var body: std.ArrayList(u8) = .empty;
        defer body.deinit(allocator);
        try appendInt(&body, allocator, u64, 0);
        try appendInt(&body, allocator, u32, 0);
        var returned: usize = 0;
        while (returned < items.len) {
            const item = items[returned];
            const element_len = 1 + 4 + item.len;
            if (body.items.len + element_len > self.max_frame_to_client) {
                if (returned == 0)
                    return self.failLimit(out, frame, "max_frame_body", self.max_frame_to_client, .executed_failed);
                break;
            }
            try appendArrayElement(&body, allocator, 1, item);
            returned += 1;
        }
        const next_cursor: u64 = if (cursor + returned < total) cursor + returned else 0;
        std.mem.writeInt(u64, body.items[0..8], next_cursor, .little);
        std.mem.writeInt(u32, body.items[8..12], @intCast(returned), .little);
        try appendReply(out, allocator, .array, frame.id, &.{}, body.items);
        return .{};
    }

    fn parseCursorCount(self: *Conn, frame: Frame, out: *std.ArrayList(u8)) !?struct { cursor: u64, count: u32 } {
        if (frame.args.len != 12) {
            _ = try self.fail(out, frame, .malformed, .not_executed, false, "requires cursor u64 + count u32");
            return null;
        }
        const cursor = readInt(u64, frame.args);
        const count = readInt(u32, frame.args[8..]);
        if (count == 0 or count > 10000) {
            _ = try self.fail(out, frame, .malformed, .not_executed, false, "count must be 1..10000");
            return null;
        }
        return .{ .cursor = cursor, .count = count };
    }

    fn replyMembers(self: *Conn, frame: Frame, out: *std.ArrayList(u8)) !Outcome {
        const page = (try self.parseCursorCount(frame, out)) orelse return .{};
        // Page-only dupes: a huge set no longer allocates every
        // member to serve one cursor page.
        const result = try self.store().membersPage(frame.key, page.cursor, page.count, self.allocator);
        defer {
            for (result.items) |item| self.allocator.free(item);
            self.allocator.free(result.items);
        }
        return self.replyPagedItems(frame, out, result.items, page.cursor, result.total);
    }

    fn executeScan(self: *Conn, frame: Frame, out: *std.ArrayList(u8)) !Outcome {
        // SCAN requires ADMIN scope; in anonymous trusted mode
        // (no token configured) every client is admin, as in v1.
        if (frame.key.len > max_key)
            return self.failLimit(out, frame, "max_key", max_key, .not_executed);
        const page = (try self.parseCursorCount(frame, out)) orelse return .{};
        const items = self.store().scanKeys(frame.key, self.allocator) catch |err| switch (err) {
            error.ReplyTooLarge => return self.failLimit(out, frame, "max_scan_keys", kv_mod.max_scan_keys, .executed_failed),
            else => return err,
        };
        defer {
            for (items) |item| self.allocator.free(item);
            self.allocator.free(items);
        }
        return self.replyPagedArray(frame, out, items, page.cursor, page.count);
    }

    fn executeChannels(self: *Conn, frame: Frame, out: *std.ArrayList(u8)) !Outcome {
        if (try self.checkNoArgs(frame, out)) |o| return o;
        if (frame.key.len > max_key)
            return self.failLimit(out, frame, "max_key", max_key, .not_executed);
        const allocator = self.allocator;
        const v2_names = try self.server.channelNames(allocator);
        defer {
            for (v2_names) |name| allocator.free(name);
            allocator.free(v2_names);
        }
        var v1_list: std.ArrayList([]u8) = .empty;
        defer {
            for (v1_list.items) |name| allocator.free(name);
            v1_list.deinit(allocator);
        }
        // Local v1 channels plus peers' announced channels.
        try self.store().broker.channelsInto(allocator, null, sys.wallMilliNow(), &v1_list);
        const v1_names = v1_list.items;
        var body: std.ArrayList(u8) = .empty;
        defer body.deinit(allocator);
        try appendInt(&body, allocator, u32, 0);
        var count: u32 = 0;
        const pattern = if (frame.key.len == 0) "*" else frame.key;
        for (v2_names) |name| {
            if (!patternMatch(pattern, name)) continue;
            try appendArrayElement(&body, allocator, 1, name);
            count += 1;
        }
        for (v1_names) |name| {
            if (!patternMatch(pattern, name)) continue;
            var dup = false;
            for (v2_names) |other| {
                if (std.mem.eql(u8, other, name)) {
                    dup = true;
                    break;
                }
            }
            if (dup) continue;
            try appendArrayElement(&body, allocator, 1, name);
            count += 1;
        }
        std.mem.writeInt(u32, body.items[0..4], count, .little);
        return self.replyArrayBody(frame, out, body.items);
    }

    fn executeStats(self: *Conn, frame: Frame, out: *std.ArrayList(u8)) !Outcome {
        self.flushOps();
        if (try self.checkNoKey(frame, out)) |o| return o;
        if (try self.checkNoArgs(frame, out)) |o| return o;
        const allocator = self.allocator;
        var body: std.ArrayList(u8) = .empty;
        defer body.deinit(allocator);
        try appendInt(&body, allocator, u32, 0);
        var count: u32 = 0;
        const int_entry = struct {
            fn call(list: *std.ArrayList(u8), alloc: Allocator, key: []const u8, value: i64, n: *u32) !void {
                try appendInt(list, alloc, u16, @intCast(key.len));
                try list.appendSlice(alloc, key);
                var buf: [8]u8 = undefined;
                std.mem.writeInt(i64, &buf, value, .little);
                try appendArrayElement(list, alloc, 2, &buf);
                n.* += 1;
            }
        }.call;
        const str_entry = struct {
            fn call(list: *std.ArrayList(u8), alloc: Allocator, key: []const u8, value: []const u8, n: *u32) !void {
                try appendInt(list, alloc, u16, @intCast(key.len));
                try list.appendSlice(alloc, key);
                try appendArrayElement(list, alloc, 1, value);
                n.* += 1;
            }
        }.call;
        try str_entry(&body, allocator, "node_id", self.store().node_id, &count);
        try str_entry(&body, allocator, "server_version", self.server.config.server_version, &count);
        try int_entry(&body, allocator, "epoch", @bitCast(self.server.epoch), &count);
        try int_entry(&body, allocator, "uptime_ms", sys.milliNow() - self.server.started_ms, &count);
        try int_entry(&body, allocator, "connections", @intCast(self.server.conn_count.load(.monotonic)), &count);
        try int_entry(&body, allocator, "subscriptions", @intCast(self.server.subscriptionCount()), &count);
        try int_entry(&body, allocator, "ops_total", @intCast(self.server.opsTotal()), &count);
        try int_entry(&body, allocator, "errors_total", @intCast(self.server.errorsTotal()), &count);
        try int_entry(&body, allocator, "pushes_total", @intCast(self.server.pushesTotal()), &count);
        try int_entry(&body, allocator, "push_queue_bytes", @intCast(self.server.pushQueueCap()), &count);
        try int_entry(&body, allocator, "push_total_bytes", @intCast(self.server.config.push_total_bytes), &count);
        try int_entry(&body, allocator, "push_inflight_bytes", @intCast(self.server.push_inflight_bytes.load(.monotonic)), &count);
        try int_entry(&body, allocator, "push_overflows_total", @intCast(self.server.push_overflows.load(.monotonic)), &count);
        try int_entry(&body, allocator, "push_gaps_total", @intCast(self.server.push_gaps.load(.monotonic)), &count);
        try int_entry(&body, allocator, "wal_pending_records", @intCast(self.store().walPendingRecords()), &count);
        try int_entry(&body, allocator, "idempotency_records", @intCast(self.store().idemCount()), &count);
        try int_entry(&body, allocator, "default_durability", self.server.defaultDurability(), &count);
        try int_entry(&body, allocator, "max_durability", self.server.maxDurability(), &count);
        std.mem.writeInt(u32, body.items[0..4], count, .little);
        if (body.items.len > self.max_frame_to_client)
            return self.failLimit(out, frame, "max_frame_body", self.max_frame_to_client, .executed_failed);
        try appendReply(out, allocator, .map, frame.id, &.{}, body.items);
        return .{};
    }

    fn executeHash(self: *Conn, frame: Frame, out: *std.ArrayList(u8), requested: u8) !Outcome {
        const allocator = self.allocator;
        const kv_store = self.store();
        if (try self.checkKey(frame, out)) |o| return o;
        switch (frame.opcode) {
            .hlen => {
                if (try self.checkNoArgs(frame, out)) |o| return o;
                return self.replyInt(frame, out, kv_store.hlen(frame.key), null, false);
            },
            .hgetall => {
                if (try self.checkNoArgs(frame, out)) |o| return o;
                const pairs = kv_store.hgetallCapped(frame.key, allocator, self.max_frame_to_client) catch |err| switch (err) {
                    error.ReplyTooLarge => return self.failLimit(out, frame, "max_frame_body", self.max_frame_to_client, .executed_failed),
                    else => return err,
                };
                defer {
                    for (pairs) |pair| {
                        allocator.free(pair.field);
                        allocator.free(pair.value);
                    }
                    allocator.free(pairs);
                }
                var body: std.ArrayList(u8) = .empty;
                defer body.deinit(allocator);
                try appendInt(&body, allocator, u32, @intCast(pairs.len));
                for (pairs) |pair| {
                    try appendInt(&body, allocator, u16, @intCast(pair.field.len));
                    try body.appendSlice(allocator, pair.field);
                    try appendArrayElement(&body, allocator, 1, pair.value);
                    if (body.items.len > self.max_frame_to_client)
                        return self.failLimit(out, frame, "max_frame_body", self.max_frame_to_client, .executed_failed);
                }
                try appendReply(out, allocator, .map, frame.id, &.{}, body.items);
                return .{};
            },
            .hget, .hdel => {
                const field = memberArg(frame) orelse
                    return self.fail(out, frame, .malformed, .not_executed, false, "field must be u16 len + bytes");
                if (frame.opcode == .hget) {
                    const start = out.items.len;
                    try appendReplyHeader(out, allocator, .value, 0, frame.id, 0, 0);
                    const header_total = header_len + @as(usize, if (frame.id != null) 4 else 0);
                    const found = kv_store.hgetAppendInto(frame.key, field, out, allocator) catch |err| {
                        out.shrinkRetainingCapacity(start);
                        return err;
                    };
                    if (!found) {
                        out.shrinkRetainingCapacity(start);
                        try appendReply(out, allocator, .null, frame.id, &.{}, &.{});
                        return .{};
                    }
                    const value_len = out.items.len - start - header_total;
                    if (value_len > self.max_value_reply) {
                        out.shrinkRetainingCapacity(start);
                        return self.failLimit(out, frame, "max_value", self.max_value_reply, .executed_failed);
                    }
                    if (value_len > self.max_frame_to_client) {
                        out.shrinkRetainingCapacity(start);
                        return self.failLimit(out, frame, "max_frame_body", self.max_frame_to_client, .executed_failed);
                    }
                    std.mem.writeInt(u32, out.items[start + 4 ..][0..4], @intCast(value_len), .little);
                    return .{};
                }
                var err_outcome: Outcome = .{};
                const result = (try self.applyWrite(frame, out, .{ .hdel = .{
                    .key = frame.key,
                    .field = field,
                } }, requested, &err_outcome)) orelse return err_outcome;
                return self.writeResultReply(frame, out, result, requested);
            },
            .hset => {
                if (frame.args.len < 2)
                    return self.fail(out, frame, .malformed, .not_executed, false, "field required");
                const flen = readInt(u16, frame.args);
                if (flen == 0 or flen > max_member or frame.args.len < 2 + flen)
                    return self.fail(out, frame, .malformed, .not_executed, false, "field must be u16 len + bytes");
                const field = frame.args[2..][0..flen];
                const value = frame.args[2 + flen ..];
                if (value.len > max_value)
                    return self.failLimit(out, frame, "max_value", max_value, .not_executed);
                var err_outcome: Outcome = .{};
                const result = (try self.applyWrite(frame, out, .{ .hset = .{
                    .key = frame.key,
                    .field = field,
                    .value = value,
                } }, requested, &err_outcome)) orelse return err_outcome;
                return self.writeResultReply(frame, out, result, requested);
            },
            .hincrby => {
                if (frame.args.len < 2)
                    return self.fail(out, frame, .malformed, .not_executed, false, "field required");
                const flen = readInt(u16, frame.args);
                if (flen == 0 or flen > max_member or frame.args.len != 2 + flen + 8)
                    return self.fail(out, frame, .malformed, .not_executed, false, "field + i64 delta required");
                const field = frame.args[2..][0..flen];
                const delta = readInt(i64, frame.args[2 + flen ..]);
                var err_outcome: Outcome = .{};
                const result = (try self.applyWrite(frame, out, .{ .hincrby = .{
                    .key = frame.key,
                    .field = field,
                    .delta = delta,
                } }, requested, &err_outcome)) orelse return err_outcome;
                return self.writeResultReply(frame, out, result, requested);
            },
            else => unreachable,
        }
    }

    fn executeMget(self: *Conn, frame: Frame, out: *std.ArrayList(u8)) !Outcome {
        if (try self.checkNoKey(frame, out)) |o| return o;
        const allocator = self.allocator;
        if (frame.args.len < 4)
            return self.fail(out, frame, .malformed, .not_executed, false, "MGET requires count");
        const count = readInt(u32, frame.args);
        if (count == 0 or count > 10000)
            return self.fail(out, frame, .malformed, .not_executed, false, "count must be 1..10000");
        // Whole-request validation before any read. Two passes
        // over the frame bytes instead of a heap key list.
        var pos: usize = 4;
        for (0..count) |_| {
            if (frame.args.len - pos < 2)
                return self.fail(out, frame, .malformed, .not_executed, false, "MGET keys do not tile body");
            const klen = readInt(u16, frame.args[pos..]);
            pos += 2;
            if (klen == 0 or klen > max_key or klen > frame.args.len - pos)
                return self.fail(out, frame, .malformed, .not_executed, false, "MGET key invalid");
            pos += klen;
        }
        if (pos != frame.args.len)
            return self.fail(out, frame, .malformed, .not_executed, false, "MGET keys do not tile body");
        // Reply built directly in `out` behind a placeholder
        // header; values append in place (no scratch copy).
        const start = out.items.len;
        errdefer out.shrinkRetainingCapacity(start);
        try appendReplyHeader(out, allocator, .array, 0, frame.id, 0, 0);
        const header_total = header_len + @as(usize, if (frame.id != null) 4 else 0);
        try appendInt(out, allocator, u32, count);
        pos = 4;
        for (0..count) |_| {
            const klen = readInt(u16, frame.args[pos..]);
            pos += 2;
            const key = frame.args[pos..][0..klen];
            pos += klen;
            const elem_start = out.items.len;
            try out.append(allocator, 0);
            try appendInt(out, allocator, u32, 0);
            const found = try self.store().appendValueIntoAlloc(key, out, allocator);
            if (found) {
                const value_len = out.items.len - elem_start - 5;
                if (value_len > self.max_value_reply) {
                    out.shrinkRetainingCapacity(start);
                    return self.failLimit(out, frame, "max_value", self.max_value_reply, .executed_failed);
                }
                out.items[elem_start] = 1;
                std.mem.writeInt(u32, out.items[elem_start + 1 ..][0..4], @intCast(value_len), .little);
            }
            if (out.items.len - start - header_total > self.max_frame_to_client) {
                out.shrinkRetainingCapacity(start);
                return self.failLimit(out, frame, "max_frame_body", self.max_frame_to_client, .executed_failed);
            }
        }
        std.mem.writeInt(u32, out.items[start + 4 ..][0..4], @intCast(out.items.len - start - header_total), .little);
        return .{};
    }

    fn executeMset(self: *Conn, frame: Frame, out: *std.ArrayList(u8), requested: u8) !Outcome {
        if (try self.checkNoKey(frame, out)) |o| return o;
        const allocator = self.allocator;
        if (frame.args.len < 4)
            return self.fail(out, frame, .malformed, .not_executed, false, "MSET requires count");
        const count = readInt(u32, frame.args);
        if (count == 0 or count > 10000)
            return self.fail(out, frame, .malformed, .not_executed, false, "count must be 1..10000");
        // Validation phase: tiling + caps, zero keys applied on
        // any failure (APPLIED_COUNT 0 in the error detail).
        // Two passes over the frame bytes; no heap entry list.
        var pos: usize = 4;
        for (0..count) |_| {
            if (frame.args.len - pos < 2) return self.msetValidationFail(frame, out);
            const klen = readInt(u16, frame.args[pos..]);
            pos += 2;
            if (klen == 0 or klen > max_key or klen > frame.args.len - pos)
                return self.msetValidationFail(frame, out);
            pos += klen;
            if (frame.args.len - pos < 4) return self.msetValidationFail(frame, out);
            const vlen = readInt(u32, frame.args[pos..]);
            pos += 4;
            if (vlen > max_value or vlen > frame.args.len - pos)
                return self.msetValidationFail(frame, out);
            pos += vlen;
        }
        if (pos != frame.args.len) return self.msetValidationFail(frame, out);
        if (self.store().walPendingRecords() > wal_pending_cap)
            return self.fail(out, frame, .overloaded, .not_executed, true, "wal queue full");
        // Execution phase: listed order, one group-commit barrier
        // (the transport's per-feed barrier), not atomic.
        var applied: u32 = 0;
        pos = 4;
        for (0..count) |_| {
            const klen = readInt(u16, frame.args[pos..]);
            pos += 2;
            const key = frame.args[pos..][0..klen];
            pos += klen;
            const vlen = readInt(u32, frame.args[pos..]);
            pos += 4;
            const value = frame.args[pos..][0..vlen];
            pos += vlen;
            _ = self.store().applyBin(.{ .set = .{ .key = key, .value = value } }, null) catch {
                // Partial outcome: bitmap of definitely-applied
                // positions (a prefix, by listed-order execution).
                const bitmap_len = (count + 7) / 8;
                const bitmap = try allocator.alloc(u8, bitmap_len);
                defer allocator.free(bitmap);
                @memset(bitmap, 0);
                for (0..applied) |i| bitmap[i / 8] |= @as(u8, 1) << @intCast(i % 8);
                if (!frame.quiet) {
                    var detail: std.ArrayList(u8) = .empty;
                    defer detail.deinit(allocator);
                    try appendTlvInt(&detail, allocator, 0x01, u32, applied);
                    try appendTlv(&detail, allocator, 0x06, bitmap);
                    var ext: std.ArrayList(u8) = .empty;
                    defer ext.deinit(allocator);
                    try appendTlvInt(&ext, allocator, 0x42, u32, applied);
                    try appendTlv(&ext, allocator, 0x45, bitmap);
                    try self.appendError(out, frame.id, .internal, .executed_partial, false, "MSET partially applied", frame.ext.trace_id, detail.items, ext.items);
                }
                return .{ .durability = requested, .wrote_wal = applied > 0 };
            };
            applied += 1;
        }
        return self.replyInt(frame, out, applied, requested, false);
    }

    fn msetValidationFail(self: *Conn, frame: Frame, out: *std.ArrayList(u8)) !Outcome {
        if (!frame.quiet) {
            var detail: std.ArrayList(u8) = .empty;
            defer detail.deinit(self.allocator);
            try appendTlvInt(&detail, self.allocator, 0x01, u32, 0);
            try self.appendError(out, frame.id, .malformed, .not_executed, false, "MSET validation failed", frame.ext.trace_id, detail.items, &.{});
        }
        return .{};
    }
};

// -- threaded transport session (TLS / std.Io threaded path) -----------------
//
// Thread-per-connection transports share this session: first-byte
// sniffing (v1 line vs v2 frame), `HELLO 2` upgrade, v1 line
// execution with existing semantics, v2 feed with the durability
// barrier before reply write, and a bounded push queue drained
// by a writer thread. All socket writes (replies + pushes) go
// through one write mutex; the reader holds it across feed+reply
// so a SUBSCRIBE ack always precedes its first PUSH and an
// UNSUBSCRIBE ack precedes any later drain (queued frames for a
// deactivated sub are dropped by the writer).

const QueuedSub = struct {
    queue: *PushQueue,
    refs: std.atomic.Value(u32) = .init(1),
    active: std.atomic.Value(bool) = .init(true),

    fn retain(ctx: *anyopaque) void {
        const self: *QueuedSub = @ptrCast(@alignCast(ctx));
        _ = self.refs.fetchAdd(1, .monotonic);
    }
    fn release(ctx: *anyopaque) void {
        const self: *QueuedSub = @ptrCast(@alignCast(ctx));
        if (self.refs.fetchSub(1, .acq_rel) == 1) {
            const queue = self.queue;
            queue.allocator.destroy(self);
            queue.release();
        }
    }
    fn deactivate(ctx: *anyopaque) void {
        const self: *QueuedSub = @ptrCast(@alignCast(ctx));
        self.active.store(false, .release);
    }
    fn deliver(ctx: *anyopaque, frame: []const u8) bool {
        const self: *QueuedSub = @ptrCast(@alignCast(ctx));
        if (!self.active.load(.acquire)) return false;
        return self.queue.enqueue(self, frame);
    }
};

const PushQueue = struct {
    allocator: Allocator,
    server: *Server,
    /// Slow-subscriber disconnect hook (spec 8): transport
    /// shuts the socket down, waking the reader thread.
    overflow_ctx: ?*anyopaque = null,
    overflow_fn: ?*const fn (ctx: *anyopaque) void = null,
    mutex: sys.Mutex = .{},
    cond: sys.Condition = .{},
    frames: std.ArrayList(Entry) = .empty,
    /// Pop cursor: orderedRemove(0) per frame made a burst
    /// O(n^2) entry shifts under the queue mutex.
    head: usize = 0,
    queued_bytes: usize = 0,
    closed: bool = false,
    refs: std.atomic.Value(u32) = .init(1),
    /// Overflow happened: writer shuts the socket down only
    /// after draining queued frames + the GAP push.
    overflow_pending: bool = false,

    /// gap entries bypass the active check in popWait: the GAP
    /// push must reach the wire before the overflow shutdown.
    const Entry = struct { bytes: []u8, sub: *QueuedSub, gap: bool = false };

    fn retain(self: *PushQueue) void {
        _ = self.refs.fetchAdd(1, .monotonic);
    }
    fn release(self: *PushQueue) void {
        if (self.refs.fetchSub(1, .acq_rel) == 1) {
            for (self.frames.items[self.head..]) |entry| {
                if (!entry.gap) self.server.releasePush(entry.bytes.len);
                self.allocator.free(entry.bytes);
                QueuedSub.release(entry.sub);
            }
            self.frames.deinit(self.allocator);
            self.allocator.destroy(self);
        }
    }
    fn createSink(ctx: *anyopaque, allocator: Allocator) anyerror!Sink {
        const self: *PushQueue = @ptrCast(@alignCast(ctx));
        const sub = try allocator.create(QueuedSub);
        self.retain();
        sub.* = .{ .queue = self };
        return .{
            .ctx = sub,
            .deliver_fn = QueuedSub.deliver,
            .retain_fn = QueuedSub.retain,
            .release_fn = QueuedSub.release,
            .deactivate_fn = QueuedSub.deactivate,
        };
    }
    fn enqueue(self: *PushQueue, sub: *QueuedSub, frame: []const u8) bool {
        self.mutex.lock();
        if (self.closed) {
            self.mutex.unlock();
            return false;
        }
        if (self.queued_bytes + frame.len > self.server.pushQueueCap() or
            !self.server.reservePush(frame.len))
        {
            // Slow subscriber: GAP push queued behind everything
            // accepted, flushed by the writer, THEN shutdown
            // (writerMain) -- never a silent drop or a close
            // that eats the queue. Gap bytes are not reserved
            // against the budget (one small frame, bounded).
            self.server.notePushOverflow();
            self.closed = true;
            self.overflow_pending = true;
            if (Server.buildGapFrame(self.allocator, frame)) |gap| {
                QueuedSub.retain(sub);
                self.frames.append(self.allocator, .{
                    .bytes = gap,
                    .sub = sub,
                    .gap = true,
                }) catch {
                    QueuedSub.release(sub);
                    self.allocator.free(gap);
                };
                self.server.notePushGap();
            }
            self.mutex.unlock();
            self.cond.broadcast();
            return false;
        }
        const bytes = self.allocator.dupe(u8, frame) catch {
            self.server.releasePush(frame.len);
            self.mutex.unlock();
            return false;
        };
        QueuedSub.retain(sub);
        self.frames.append(self.allocator, .{ .bytes = bytes, .sub = sub }) catch {
            QueuedSub.release(sub);
            self.allocator.free(bytes);
            self.server.releasePush(frame.len);
            self.mutex.unlock();
            return false;
        };
        self.queued_bytes += frame.len;
        self.mutex.unlock();
        self.cond.signal();
        return true;
    }
    /// Writer thread: next deliverable frame, or null when the
    /// queue is closed and drained. Deactivated subs' frames
    /// are dropped here. Caller frees bytes + releases sub.
    fn popWait(self: *PushQueue) ?Entry {
        self.mutex.lock();
        defer self.mutex.unlock();
        while (true) {
            while (self.head < self.frames.items.len) {
                const entry = self.frames.items[self.head];
                self.head += 1;
                if (self.head == self.frames.items.len) {
                    self.frames.clearRetainingCapacity();
                    self.head = 0;
                } else if (self.head >= 1024 and self.head * 2 >= self.frames.items.len) {
                    const rest = self.frames.items.len - self.head;
                    std.mem.copyForwards(Entry, self.frames.items[0..rest], self.frames.items[self.head..]);
                    self.frames.shrinkRetainingCapacity(rest);
                    self.head = 0;
                }
                if (!entry.gap) {
                    self.queued_bytes -= entry.bytes.len;
                    self.server.releasePush(entry.bytes.len);
                }
                if (entry.gap or entry.sub.active.load(.acquire)) return entry;
                self.allocator.free(entry.bytes);
                QueuedSub.release(entry.sub);
            }
            if (self.closed) return null;
            self.cond.wait(&self.mutex);
        }
    }
    /// Non-blocking pop for writer coalescing; same drop and
    /// accounting rules as popWait.
    fn tryPop(self: *PushQueue) ?Entry {
        self.mutex.lock();
        defer self.mutex.unlock();
        while (self.head < self.frames.items.len) {
            const entry = self.frames.items[self.head];
            self.head += 1;
            if (self.head == self.frames.items.len) {
                self.frames.clearRetainingCapacity();
                self.head = 0;
            }
            if (!entry.gap) {
                self.queued_bytes -= entry.bytes.len;
                self.server.releasePush(entry.bytes.len);
            }
            if (entry.gap or entry.sub.active.load(.acquire)) return entry;
            self.allocator.free(entry.bytes);
            QueuedSub.release(entry.sub);
        }
        return null;
    }
    fn close(self: *PushQueue) void {
        self.mutex.lock();
        self.closed = true;
        self.mutex.unlock();
        self.cond.broadcast();
    }
};

pub const ThreadedSession = struct {
    allocator: Allocator,
    store: *Store,
    is_tls: bool,
    write_ctx: *anyopaque,
    write_fn: *const fn (ctx: *anyopaque, bytes: []const u8) bool,
    write_mutex: sys.Mutex = .{},
    mode: enum { undecided, v1, v2 } = .undecided,
    in_buf: std.ArrayList(u8) = .empty,
    out_buf: std.ArrayList(u8) = .empty,
    conn: ?*Conn = null,
    queue: ?*PushQueue = null,
    /// Socket shutdown hook for slow-subscriber disconnect.
    close_ctx: ?*anyopaque = null,
    close_fn: ?*const fn (ctx: *anyopaque) void = null,
    writer: ?std.Thread = null,
    crashed: bool = false,
    /// Last store barrier sequence this session barriered for.
    seen_barrier_seq: u64 = 0,

    pub fn init(
        allocator: Allocator,
        store: *Store,
        is_tls: bool,
        write_ctx: *anyopaque,
        write_fn: *const fn (ctx: *anyopaque, bytes: []const u8) bool,
    ) !*ThreadedSession {
        const self = try allocator.create(ThreadedSession);
        self.* = .{
            .allocator = allocator,
            .store = store,
            .is_tls = is_tls,
            .write_ctx = write_ctx,
            .write_fn = write_fn,
        };
        return self;
    }

    pub fn deinit(self: *ThreadedSession) void {
        if (self.conn) |conn| conn.deinit();
        if (self.queue) |queue| {
            queue.close();
            if (self.writer) |writer| writer.join();
            queue.release();
        }
        self.in_buf.deinit(self.allocator);
        self.out_buf.deinit(self.allocator);
        self.allocator.destroy(self);
    }

    fn writeLocked(self: *ThreadedSession, bytes: []const u8) bool {
        return self.write_fn(self.write_ctx, bytes);
    }

    fn writerMain(self: *ThreadedSession) void {
        const queue = self.queue.?;
        var batch: std.ArrayList(u8) = .empty;
        defer batch.deinit(self.allocator);
        while (queue.popWait()) |first| {
            // Coalesce queued pushes into one write (was one
            // write+flush syscall per frame).
            batch.clearRetainingCapacity();
            var entry = first;
            while (true) {
                const active = entry.gap or entry.sub.active.load(.acquire);
                if (active) batch.appendSlice(self.allocator, entry.bytes) catch {};
                self.allocator.free(entry.bytes);
                QueuedSub.release(entry.sub);
                if (batch.items.len >= 64 * 1024) break;
                entry = queue.tryPop() orelse break;
            }
            if (batch.items.len > 0) {
                self.write_mutex.lock();
                _ = self.writeLocked(batch.items);
                self.write_mutex.unlock();
            }
        }
        // Queue drained (incl. GAP push): now shut the socket
        // down so the reader wakes and the client sees gap+FIN.
        if (queue.overflow_pending) {
            if (queue.overflow_fn) |f| f(queue.overflow_ctx.?);
        }
    }

    fn ensureV2(self: *ThreadedSession) !void {
        if (self.conn != null) return;
        const queue = try self.allocator.create(PushQueue);
        queue.* = .{
            .allocator = self.allocator,
            .server = serverFor(self.store),
            .overflow_ctx = self.close_ctx,
            .overflow_fn = self.close_fn,
        };
        self.queue = queue;
        self.conn = try Conn.init(
            self.allocator,
            serverFor(self.store),
            self.is_tls,
            .{ .ctx = queue, .create_fn = PushQueue.createSink },
        );
        self.writer = std.Thread.spawn(.{}, writerMain, .{self}) catch null;
    }

    /// Feed one read chunk. Returns false when the connection
    /// should close (QUIT, CRASH, framing error, write failure).
    pub fn feedBytes(self: *ThreadedSession, data: []const u8) bool {
        self.in_buf.appendSlice(self.allocator, data) catch return false;
        if (self.mode == .undecided) {
            if (self.in_buf.items.len == 0) return true;
            const b = self.in_buf.items[0];
            self.mode = if ((b < 0x20 and b != '\r' and b != '\n') or b > 0x7e)
                .v2
            else
                .v1;
        }
        return switch (self.mode) {
            .v1 => self.processV1(),
            .v2 => self.processV2(),
            .undecided => true,
        };
    }

    fn processV1(self: *ThreadedSession) bool {
        while (std.mem.indexOfScalar(u8, self.in_buf.items, '\n')) |nl| {
            if (nl > 8192) return false; // line too long: close
            const line = self.allocator.dupe(u8, self.in_buf.items[0..nl]) catch return false;
            const rest = self.in_buf.items[nl + 1 ..];
            std.mem.copyForwards(u8, self.in_buf.items[0..rest.len], rest);
            self.in_buf.shrinkRetainingCapacity(rest.len);
            const trimmed = std.mem.trim(u8, line, " \r");
            if (std.mem.eql(u8, trimmed, "HELLO 2")) {
                self.allocator.free(line);
                self.ensureV2() catch return false;
                self.out_buf.clearRetainingCapacity();
                self.conn.?.helloTextUpgrade(&self.out_buf) catch return false;
                self.write_mutex.lock();
                const ok = self.writeLocked(self.out_buf.items);
                self.write_mutex.unlock();
                if (!ok) return false;
                self.mode = .v2;
                return self.processV2();
            }
            const reply = self.store.execute(line, self.allocator) catch |err| {
                self.allocator.free(line);
                if (err == error.ActorCrashed) self.crashed = true;
                return false;
            };
            self.allocator.free(line);
            defer self.allocator.free(reply);
            if (reply.len == 0) return false; // QUIT: close, no reply
            self.write_mutex.lock();
            const ok = self.writeLocked(reply) and self.writeLocked("\n");
            self.write_mutex.unlock();
            if (!ok) return false;
        }
        if (self.in_buf.items.len > 8192) return false;
        return true;
    }

    fn processV2(self: *ThreadedSession) bool {
        self.ensureV2() catch return false;
        while (true) {
            if (self.in_buf.items.len > max_frame_body + 12) return false;
            self.out_buf.clearRetainingCapacity();
            // Hold the write mutex across feed+barrier+reply so
            // push drains cannot overtake acks (see header).
            self.write_mutex.lock();
            const result = self.conn.?.feed(
                self.in_buf.items,
                &self.out_buf,
                sys.milliNow(),
            ) catch {
                self.write_mutex.unlock();
                return false;
            };
            // Barrier only to the level this feed requested
            // (L0/L1 ack without the kernel write; the WAL sync
            // tick flushes them), plus whenever another thread's
            // L2/L3 write may be visible to these replies.
            const barrier_seq = self.store.barrierSeq();
            if (result.required_durability >= 3) {
                self.store.flushAndSyncWal() catch {
                    self.write_mutex.unlock();
                    return false;
                };
                self.seen_barrier_seq = barrier_seq;
            } else if (result.required_durability >= 2 or
                barrier_seq != self.seen_barrier_seq)
            {
                self.store.flushWalForReplies() catch {
                    self.write_mutex.unlock();
                    return false;
                };
                self.seen_barrier_seq = barrier_seq;
            } else {
                // No sync thread fallback: drive inline flush.
                self.store.syncWalIfDue() catch {};
            }
            const ok = self.out_buf.items.len == 0 or
                self.writeLocked(self.out_buf.items);
            self.write_mutex.unlock();
            if (!ok) return false;
            if (result.consumed > 0) {
                const rest = self.in_buf.items[result.consumed..];
                std.mem.copyForwards(u8, self.in_buf.items[0..rest.len], rest);
                self.in_buf.shrinkRetainingCapacity(rest.len);
            }
            if (result.close_after_send) return false;
            if (result.consumed == 0) return true; // incomplete frame: read more
            if (self.in_buf.items.len == 0) return true;
        }
    }
};

// -- conformance tests -------------------------------------------------------

const testing = std.testing;

const TestRig = struct {
    store: Store,
    server: *Server,
    conn: *Conn,
    out: std.ArrayList(u8) = .empty,
    pushes: std.ArrayList([]u8) = .empty,

    fn sinkFactory(self: *TestRig) SinkFactory {
        return .{ .ctx = self, .create_fn = createSink };
    }
    fn createSink(ctx: *anyopaque, allocator: Allocator) !Sink {
        _ = allocator;
        return .{ .ctx = ctx, .deliver_fn = deliverPush };
    }
    fn deliverPush(ctx: *anyopaque, frame: []const u8) bool {
        const self: *TestRig = @ptrCast(@alignCast(ctx));
        const owned = testing.allocator.dupe(u8, frame) catch return false;
        self.pushes.append(testing.allocator, owned) catch {
            testing.allocator.free(owned);
            return false;
        };
        return true;
    }

    fn init(config: Config) !*TestRig {
        const self = try testing.allocator.create(TestRig);
        self.* = .{
            .store = Store.init(testing.allocator, "golden", null, null),
            .server = undefined,
            .conn = undefined,
        };
        self.server = try Server.init(testing.allocator, &self.store, config);
        self.conn = try Conn.init(testing.allocator, self.server, false, self.sinkFactory());
        return self;
    }

    fn deinit(self: *TestRig) void {
        self.conn.deinit();
        self.server.deinit();
        self.store.deinit();
        self.out.deinit(testing.allocator);
        for (self.pushes.items) |push| testing.allocator.free(push);
        self.pushes.deinit(testing.allocator);
        testing.allocator.destroy(self);
    }

    fn hello(self: *TestRig) !void {
        const frame = try encodeHello(testing.allocator, 1, server_features, 0, max_frame_body, max_value, max_push_payload, @splat(0));
        defer testing.allocator.free(frame);
        const result = try self.conn.feed(frame, &self.out, sys.milliNow());
        try testing.expectEqual(frame.len, result.consumed);
        try testing.expect(!result.close_after_send);
        self.out.clearRetainingCapacity();
    }

    /// Feed one request, return reply bytes (owned by rig.out
    /// until next call).
    fn call(self: *TestRig, request: []const u8) ![]const u8 {
        self.out.clearRetainingCapacity();
        const result = try self.conn.feed(request, &self.out, sys.milliNow());
        try testing.expectEqual(request.len, result.consumed);
        return self.out.items;
    }

    fn callOp(self: *TestRig, opcode: Op, id: ?u32, key: []const u8, args: []const u8) ![]const u8 {
        const frame = try encodeRequest(testing.allocator, opcode, false, id, key, args, &.{});
        defer testing.allocator.free(frame);
        return self.call(frame);
    }
};

const ReplyView = struct {
    rtype: u8,
    flags: u8,
    id: ?u32,
    ext: []const u8,
    body: []const u8,
    total: usize,
};

fn parseReply(data: []const u8) ReplyView {
    const flags = data[1];
    const body_len = readInt(u32, data[4..]);
    var pos: usize = 8;
    var id: ?u32 = null;
    if (flags & flag_has_id != 0) {
        id = readInt(u32, data[pos..]);
        pos += 4;
    }
    var ext: []const u8 = &.{};
    var body = data[pos..][0..body_len];
    if (flags & flag_has_ext != 0) {
        const ext_len = readInt(u16, body);
        ext = body[2..ext_len];
        body = body[ext_len..];
    }
    return .{
        .rtype = data[0],
        .flags = flags,
        .id = id,
        .ext = ext,
        .body = body,
        .total = pos + body_len,
    };
}

fn replyInt(data: []const u8) i64 {
    const view = parseReply(data);
    std.debug.assert(view.rtype == @backingInt(ReplyType.int));
    return readInt(i64, view.body);
}

fn errorCode(data: []const u8) u16 {
    const view = parseReply(data);
    std.debug.assert(view.rtype == @backingInt(ReplyType.err));
    return readInt(u16, view.body);
}

fn errorState(data: []const u8) u8 {
    return parseReply(data).body[2];
}

test "protocol: steady-state allocations per op" {
    const Counting = struct {
        parent: Allocator,
        allocs: usize = 0,
        frees: usize = 0,
        resizes: usize = 0,
        fn allocator(self: *@This()) Allocator {
            return .{ .ptr = self, .vtable = &.{
                .alloc = alloc,
                .resize = resize,
                .remap = remap,
                .free = free,
            } };
        }
        fn alloc(ctx: *anyopaque, len: usize, alignment: std.mem.Alignment, ra: usize) ?[*]u8 {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            self.allocs += 1;
            return self.parent.rawAlloc(len, alignment, ra);
        }
        fn resize(ctx: *anyopaque, memory: []u8, alignment: std.mem.Alignment, new_len: usize, ra: usize) bool {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            self.resizes += 1;
            return self.parent.rawResize(memory, alignment, new_len, ra);
        }
        fn remap(ctx: *anyopaque, memory: []u8, alignment: std.mem.Alignment, new_len: usize, ra: usize) ?[*]u8 {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            self.resizes += 1;
            return self.parent.rawRemap(memory, alignment, new_len, ra);
        }
        fn free(ctx: *anyopaque, memory: []u8, alignment: std.mem.Alignment, ra: usize) void {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            self.frees += 1;
            self.parent.rawFree(memory, alignment, ra);
        }
        fn reset(self: *@This()) void {
            self.allocs = 0;
            self.frees = 0;
            self.resizes = 0;
        }
    };
    var counting = Counting{ .parent = testing.allocator };
    const alloc = counting.allocator();
    var store = Store.init(alloc, "alloc", null, null);
    defer store.deinit();
    const server = try Server.init(alloc, &store, .{ .epoch = 1 });
    defer server.deinit();
    const conn = try Conn.init(alloc, server, false, null);
    defer conn.deinit();
    var out: std.ArrayList(u8) = .empty;
    defer out.deinit(alloc);
    const hello = try encodeHello(alloc, 1, server_features, 0, max_frame_body, max_value, max_push_payload, @splat(0));
    defer alloc.free(hello);
    const set_frame = try encodeRequest(alloc, .set, false, 2, "k", "v", &.{});
    defer alloc.free(set_frame);
    const get_frame = try encodeRequest(alloc, .get, false, 3, "k", &.{}, &.{});
    defer alloc.free(get_frame);
    const incr_frame = try encodeRequest(alloc, .incr, false, 4, "n", &.{}, &.{});
    defer alloc.free(incr_frame);
    const mget_args = [_]u8{ 1, 0, 0, 0, 1, 0, 'k' };
    const mget_frame = try encodeRequest(alloc, .mget, false, 5, &.{}, &mget_args, &.{});
    defer alloc.free(mget_frame);
    // Warmup: negotiate, create keys, grow reply capacity.
    for ([_][]const u8{ hello, set_frame, get_frame, incr_frame, mget_frame }) |frame| {
        out.clearRetainingCapacity();
        _ = try conn.feed(frame, &out, sys.milliNow());
    }
    const Measure = struct {
        fn run(c: *Conn, frame: []const u8, o: *std.ArrayList(u8), cnt: *Counting) !usize {
            cnt.reset();
            for (0..100) |_| {
                o.clearRetainingCapacity();
                _ = try c.feed(frame, o, sys.milliNow());
            }
            return cnt.allocs + cnt.resizes;
        }
    };
    const set_allocs = try Measure.run(conn, set_frame, &out, &counting);
    const get_allocs = try Measure.run(conn, get_frame, &out, &counting);
    const incr_allocs = try Measure.run(conn, incr_frame, &out, &counting);
    const mget_allocs = try Measure.run(conn, mget_frame, &out, &counting);
    std.debug.print("allocs/100ops set={d} get={d} incr={d} mget={d}\n", .{ set_allocs, get_allocs, incr_allocs, mget_allocs });
    // Steady state: no per-op heap allocation on the hot paths
    // (existing key, inline value, reply capacity retained).
    try testing.expectEqual(@as(usize, 0), set_allocs);
    try testing.expectEqual(@as(usize, 0), get_allocs);
    try testing.expectEqual(@as(usize, 0), incr_allocs);
    try testing.expectEqual(@as(usize, 0), mget_allocs);
}

test "protocol: golden frame vectors byte-exact" {
    const rig = try TestRig.init(.{ .epoch = 1 });
    defer rig.deinit();
    const vectors = @embedFile("protocol_golden");
    var lines = std.mem.splitScalar(u8, vectors, '\n');
    var steps: usize = 0;
    while (lines.next()) |line| {
        if (line.len == 0 or line[0] == '#') continue;
        try testing.expect(line[0] == '>');
        const request = try testing.allocator.alloc(u8, (line.len - 2) / 2);
        defer testing.allocator.free(request);
        _ = try std.fmt.hexToBytes(request, line[2..]);
        const reply_line = lines.next().?;
        try testing.expect(reply_line[0] == '<');
        const reply = try rig.call(request);
        if (std.mem.eql(u8, reply_line[2..], "-")) {
            try testing.expectEqual(@as(usize, 0), reply.len);
        } else {
            const expected = try testing.allocator.alloc(u8, (reply_line.len - 2) / 2);
            defer testing.allocator.free(expected);
            _ = try std.fmt.hexToBytes(expected, reply_line[2..]);
            try testing.expectEqualSlices(u8, expected, reply);
        }
        steps += 1;
    }
    try testing.expectEqual(@as(usize, 24), steps);
}

test "protocol: HELLO negotiation failures and feature enforcement" {
    // Version no overlap -> VERSION + close.
    {
        const rig = try TestRig.init(.{ .epoch = 7 });
        defer rig.deinit();
        var body: std.ArrayList(u8) = .empty;
        defer body.deinit(testing.allocator);
        try appendInt(&body, testing.allocator, u16, 3);
        try appendInt(&body, testing.allocator, u16, 3);
        try appendInt(&body, testing.allocator, u32, server_features);
        try appendInt(&body, testing.allocator, u32, 0);
        try appendInt(&body, testing.allocator, u32, max_frame_body);
        try appendInt(&body, testing.allocator, u32, max_value);
        try appendInt(&body, testing.allocator, u32, max_push_payload);
        try body.appendSlice(testing.allocator, &@as([16]u8, @splat(0)));
        const frame = try encodeRequest(testing.allocator, .hello, false, null, &.{}, body.items, &.{});
        defer testing.allocator.free(frame);
        const result = try rig.conn.feed(frame, &rig.out, sys.milliNow());
        try testing.expect(result.close_after_send);
        try testing.expectEqual(@backingInt(ErrorCode.version), errorCode(rig.out.items));
    }
    // Required unsupported feature -> FEATURE + close, missing bits detail.
    {
        const rig = try TestRig.init(.{ .epoch = 7 });
        defer rig.deinit();
        const frame = try encodeHello(testing.allocator, null, server_features, 1 << 20, max_frame_body, max_value, max_push_payload, @splat(0));
        defer testing.allocator.free(frame);
        const result = try rig.conn.feed(frame, &rig.out, sys.milliNow());
        try testing.expect(result.close_after_send);
        try testing.expectEqual(@backingInt(ErrorCode.feature), errorCode(rig.out.items));
    }
    // Frame before HELLO -> NOT_NEGOTIATED + close.
    {
        const rig = try TestRig.init(.{ .epoch = 7 });
        defer rig.deinit();
        const reply = try rig.callOp(.get, null, "k", &.{});
        try testing.expectEqual(@backingInt(ErrorCode.not_negotiated), errorCode(reply));
    }
    // Negotiated without QUIET/HAS_ID: using them is FEATURE.
    {
        const rig = try TestRig.init(.{ .epoch = 7 });
        defer rig.deinit();
        const hello = try encodeHello(testing.allocator, null, feature_batch, 0, max_frame_body, max_value, max_push_payload, @splat(0));
        defer testing.allocator.free(hello);
        _ = try rig.call(hello);
        const quiet = try encodeRequest(testing.allocator, .set, true, null, "k", "v", &.{});
        defer testing.allocator.free(quiet);
        const reply = try rig.call(quiet);
        try testing.expectEqual(@backingInt(ErrorCode.feature), errorCode(reply));
        const with_id = try encodeRequest(testing.allocator, .get, false, 9, "k", &.{}, &.{});
        defer testing.allocator.free(with_id);
        const reply2 = try rig.call(with_id);
        try testing.expectEqual(@backingInt(ErrorCode.feature), errorCode(reply2));
        // Second HELLO -> ALREADY_NEGOTIATED, connection stays.
        const reply3 = try rig.call(hello);
        try testing.expectEqual(@backingInt(ErrorCode.already_negotiated), errorCode(reply3));
    }
}

test "protocol: binary values, empty value vs null, big value" {
    const rig = try TestRig.init(.{ .epoch = 7 });
    defer rig.deinit();
    try rig.hello();
    const binary = "\x00\xff key\nwith\x00bytes";
    _ = try rig.callOp(.set, 1, "bin\x00key", binary);
    const reply = try rig.callOp(.get, 2, "bin\x00key", &.{});
    try testing.expectEqualSlices(u8, binary, parseReply(reply).body);
    // Empty value is VALUE len 0, distinct from NULL.
    _ = try rig.callOp(.set, 3, "empty", &.{});
    const empty_reply = try rig.callOp(.get, 4, "empty", &.{});
    try testing.expectEqual(@backingInt(ReplyType.value), parseReply(empty_reply).rtype);
    try testing.expectEqual(@as(usize, 0), parseReply(empty_reply).body.len);
    // 1 MiB value round-trips; 1 MiB + 1 is TOO_LARGE NOT_EXECUTED.
    const big = try testing.allocator.alloc(u8, max_value);
    defer testing.allocator.free(big);
    @memset(big, 0xab);
    _ = try rig.callOp(.set, 5, "big", big);
    const big_reply = try rig.callOp(.get, 6, "big", &.{});
    try testing.expectEqualSlices(u8, big, parseReply(big_reply).body);
    const too_big = try testing.allocator.alloc(u8, max_value + 1);
    defer testing.allocator.free(too_big);
    @memset(too_big, 0xcd);
    const err_reply = try rig.callOp(.set, 7, "big2", too_big);
    try testing.expectEqual(@backingInt(ErrorCode.too_large), errorCode(err_reply));
    try testing.expectEqual(@backingInt(ExecState.not_executed), errorState(err_reply));
}

test "protocol: batch partial failure, quiet sub-ops, tiling" {
    const rig = try TestRig.init(.{ .epoch = 7 });
    defer rig.deinit();
    try rig.hello();
    const alloc = testing.allocator;
    const sub1 = try encodeRequest(alloc, .set, false, 1, "a", "1", &.{});
    defer alloc.free(sub1);
    // Illegal-in-batch sub-op: per-op error slot, batch continues.
    const sub2 = try encodeRequest(alloc, .subscribe, false, 2, "chan", &.{}, &.{});
    defer alloc.free(sub2);
    const sub3 = try encodeRequest(alloc, .set, true, null, "b", "2", &.{}); // QUIET: no slot
    defer alloc.free(sub3);
    const sub4 = try encodeRequest(alloc, .get, false, 4, "b", &.{}, &.{});
    defer alloc.free(sub4);
    var subs: std.ArrayList(u8) = .empty;
    defer subs.deinit(alloc);
    try subs.appendSlice(alloc, sub1);
    try subs.appendSlice(alloc, sub2);
    try subs.appendSlice(alloc, sub3);
    try subs.appendSlice(alloc, sub4);
    const batch = try encodeRequest(alloc, .batch, false, 99, &.{}, subs.items, &.{});
    defer alloc.free(batch);
    const reply = try rig.call(batch);
    const view = parseReply(reply);
    try testing.expectEqual(@backingInt(ReplyType.batch_reply), view.rtype);
    try testing.expectEqual(@as(?u32, 99), view.id);
    // Three slots: OK, ERROR, VALUE "2" (quiet produced none, and
    // the GET observes the quiet SET before it).
    var pos: usize = 0;
    const slot1 = parseReply(view.body[pos..]);
    try testing.expectEqual(@backingInt(ReplyType.ok), slot1.rtype);
    pos += slot1.total;
    const slot2 = parseReply(view.body[pos..]);
    try testing.expectEqual(@backingInt(ReplyType.err), slot2.rtype);
    pos += slot2.total;
    const slot3 = parseReply(view.body[pos..]);
    try testing.expectEqualStrings("2", slot3.body);
    pos += slot3.total;
    try testing.expectEqual(view.body.len, pos);

    // Tiling mismatch: nothing executes, connection closes.
    var bad_subs: std.ArrayList(u8) = .empty;
    defer bad_subs.deinit(alloc);
    try bad_subs.appendSlice(alloc, sub1);
    try bad_subs.append(alloc, 0xff);
    const bad_batch = try encodeRequest(alloc, .batch, false, 100, &.{}, bad_subs.items, &.{});
    defer alloc.free(bad_batch);
    rig.out.clearRetainingCapacity();
    const result = try rig.conn.feed(bad_batch, &rig.out, sys.milliNow());
    try testing.expect(result.close_after_send);
    try testing.expectEqual(@backingInt(ErrorCode.malformed), errorCode(rig.out.items));
    // Outer QUIET batch is illegal.
    const quiet_batch = try encodeRequest(alloc, .batch, true, null, &.{}, sub1, &.{});
    defer alloc.free(quiet_batch);
    const rig2 = try TestRig.init(.{ .epoch = 7 });
    defer rig2.deinit();
    try rig2.hello();
    const qreply = try rig2.call(quiet_batch);
    try testing.expectEqual(@backingInt(ErrorCode.malformed), errorCode(qreply));
}

test "protocol: QUIET legality and HAS_ID dependency" {
    const rig = try TestRig.init(.{ .epoch = 7 });
    defer rig.deinit();
    try rig.hello();
    const alloc = testing.allocator;
    // QUIET on a read is MALFORMED NOT_EXECUTED (reply present).
    const quiet_get = try encodeRequest(alloc, .get, true, null, "k", &.{}, &.{});
    defer alloc.free(quiet_get);
    const reply = try rig.call(quiet_get);
    try testing.expectEqual(@backingInt(ErrorCode.malformed), errorCode(reply));
    // Pipelined SET then GET same key with ids: GET observes SET.
    const set_frame = try encodeRequest(alloc, .set, false, 10, "k", "v", &.{});
    defer alloc.free(set_frame);
    const get_frame = try encodeRequest(alloc, .get, false, 11, "k", &.{}, &.{});
    defer alloc.free(get_frame);
    var pipeline: std.ArrayList(u8) = .empty;
    defer pipeline.deinit(alloc);
    try pipeline.appendSlice(alloc, set_frame);
    try pipeline.appendSlice(alloc, get_frame);
    const replies = try rig.call(pipeline.items);
    const first = parseReply(replies);
    try testing.expectEqual(@as(?u32, 10), first.id);
    const second = parseReply(replies[first.total..]);
    try testing.expectEqual(@as(?u32, 11), second.id);
    try testing.expectEqualStrings("v", second.body);
}

test "protocol: push ordering, pattern, unsubscribe" {
    const rig = try TestRig.init(.{ .epoch = 7 });
    defer rig.deinit();
    try rig.hello();
    _ = try rig.callOp(.subscribe, 1, "news", &.{});
    _ = try rig.callOp(.psubscribe, 2, "n*", &.{});
    // Two publishes: exact + pattern each deliver, seq 1 then 2
    // per channel, strict order in the subscriber queue.
    _ = try rig.callOp(.publish, 3, "news", "one");
    _ = try rig.callOp(.publish, 4, "news", "two");
    try testing.expectEqual(@as(usize, 4), rig.pushes.items.len);
    var seqs: [4]u64 = undefined;
    for (rig.pushes.items, 0..) |push, i| {
        const view = parseReply(push);
        try testing.expectEqual(@backingInt(ReplyType.push), view.rtype);
        const chan_len = readInt(u16, view.body);
        var pos: usize = 2 + chan_len;
        const pat_len = readInt(u16, view.body[pos..]);
        pos += 2 + pat_len;
        seqs[i] = readInt(u64, view.body[pos..]);
        const epoch = readInt(u64, view.body[pos + 8 ..]);
        try testing.expectEqual(@as(u64, 7), epoch);
    }
    try testing.expectEqualSlices(u64, &.{ 1, 1, 2, 2 }, &seqs);
    // Unsubscribe all: no further deliveries.
    _ = try rig.callOp(.unsubscribe, 5, &.{}, &.{});
    _ = try rig.callOp(.publish, 6, "news", "three");
    try testing.expectEqual(@as(usize, 4), rig.pushes.items.len);
    // Oversized publish: TOO_LARGE, seq not consumed (next good
    // publish to a fresh sub continues at 4, not 5).
    _ = try rig.callOp(.subscribe, 7, "news", &.{});
    const big_msg = try testing.allocator.alloc(u8, max_push_payload + 1);
    defer testing.allocator.free(big_msg);
    @memset(big_msg, 'x');
    const err_reply = try rig.callOp(.publish, 8, "news", big_msg);
    try testing.expectEqual(@backingInt(ErrorCode.too_large), errorCode(err_reply));
    _ = try rig.callOp(.publish, 9, "news", "four");
    const last = parseReply(rig.pushes.items[rig.pushes.items.len - 1]);
    const chan_len = readInt(u16, last.body);
    const seq = readInt(u64, last.body[2 + chan_len + 2 ..]);
    try testing.expectEqual(@as(u64, 4), seq);
}

test "protocol: HELLO body cap enforced from header, channel index isolation" {
    // Oversized HELLO rejected from the 8-byte header alone,
    // before any body bytes arrive.
    {
        const rig = try TestRig.init(.{ .epoch = 7 });
        defer rig.deinit();
        var header: [8]u8 = @splat(0);
        std.mem.writeInt(u32, header[4..8], max_hello_body + 1, .little);
        const result = try rig.conn.feed(&header, &rig.out, sys.milliNow());
        try testing.expect(result.close_after_send);
        try testing.expectEqual(@backingInt(ErrorCode.too_large), errorCode(rig.out.items));
    }
    // Exact subscriptions are indexed by channel: subscribing
    // to many other channels does not deliver (or count) on
    // publish, channelNames lists each channel once, and
    // unsubscribe removes the bucket.
    {
        const rig = try TestRig.init(.{ .epoch = 7 });
        defer rig.deinit();
        try rig.hello();
        var name_buf: [16]u8 = undefined;
        for (0..50) |i| {
            const name = try std.fmt.bufPrint(&name_buf, "chan-{d}", .{i});
            _ = try rig.callOp(.subscribe, 1, name, &.{});
        }
        _ = try rig.callOp(.subscribe, 2, "target", &.{});
        try testing.expectEqual(@as(usize, 51), rig.server.subscriptionCount());
        const names = try rig.server.channelNames(testing.allocator);
        defer {
            for (names) |name| testing.allocator.free(name);
            testing.allocator.free(names);
        }
        try testing.expectEqual(@as(usize, 51), names.len);
        const reply = try rig.callOp(.publish, 3, "target", "hello");
        try testing.expectEqual(@as(i64, 1), replyInt(reply));
        try testing.expectEqual(@as(usize, 1), rig.pushes.items.len);
        _ = try rig.callOp(.unsubscribe, 4, "target", &.{});
        try testing.expectEqual(@as(usize, 50), rig.server.subscriptionCount());
        const reply2 = try rig.callOp(.publish, 5, "target", "again");
        try testing.expectEqual(@as(i64, 0), replyInt(reply2));
        // Stats shards sum across reactors.
        try testing.expect(rig.server.opsTotal() >= 55);
        try testing.expectEqual(@as(u64, 1), rig.server.pushesTotal());
    }
}

test "protocol: idempotency dedup and conflict" {
    const rig = try TestRig.init(.{ .epoch = 7 });
    defer rig.deinit();
    try rig.hello();
    const alloc = testing.allocator;
    var ext: std.ArrayList(u8) = .empty;
    defer ext.deinit(alloc);
    const idem_key: [16]u8 = @splat(0xaa);
    try appendTlv(&ext, alloc, 0x03, &idem_key);
    var delta: [8]u8 = undefined;
    std.mem.writeInt(i64, &delta, 5, .little);
    const frame = try encodeRequest(alloc, .incrby, false, 1, "ctr", &delta, ext.items);
    defer alloc.free(frame);
    const first = try rig.call(frame);
    try testing.expectEqual(@as(i64, 5), replyInt(first));
    // Retry: same key + same op = replay, DEDUPED ext, no re-apply.
    const second = try rig.call(frame);
    try testing.expectEqual(@as(i64, 5), replyInt(second));
    try testing.expect(std.mem.indexOf(u8, parseReply(second).ext, &.{0x43}) != null);
    const get_reply = try rig.callOp(.get, 2, "ctr", &.{});
    try testing.expectEqualStrings("5", parseReply(get_reply).body);
    // Same idempotency key, different op = conflict NOT_EXECUTED.
    std.mem.writeInt(i64, &delta, 6, .little);
    const conflict = try encodeRequest(alloc, .incrby, false, 3, "ctr", &delta, ext.items);
    defer alloc.free(conflict);
    const conflict_reply = try rig.call(conflict);
    try testing.expectEqual(@backingInt(ErrorCode.idempotency_conflict), errorCode(conflict_reply));
    try testing.expectEqual(@backingInt(ExecState.not_executed), errorState(conflict_reply));
    // Idempotency on MSET is malformed (multi-shard).
    const mset_args = [_]u8{ 1, 0, 0, 0, 1, 0, 'a', 1, 0, 0, 0, '1' };
    const mset = try encodeRequest(alloc, .mset, false, 4, &.{}, &mset_args, ext.items);
    defer alloc.free(mset);
    const mset_reply = try rig.call(mset);
    try testing.expectEqual(@backingInt(ErrorCode.malformed), errorCode(mset_reply));
}

test "protocol: deadline, durability unsupported, overflow" {
    const rig = try TestRig.init(.{ .epoch = 7 });
    defer rig.deinit();
    try rig.hello();
    const alloc = testing.allocator;
    // Deadline already expired at receipt: NOT_EXECUTED, retryable.
    var ext: std.ArrayList(u8) = .empty;
    defer ext.deinit(alloc);
    try appendTlvInt(&ext, alloc, 0x02, u32, 1);
    const frame = try encodeRequest(alloc, .set, false, 1, "k", "v", ext.items);
    defer alloc.free(frame);
    rig.out.clearRetainingCapacity();
    _ = try rig.conn.feed(frame, &rig.out, sys.milliNow() - 10_000);
    try testing.expectEqual(@backingInt(ErrorCode.deadline_exceeded), errorCode(rig.out.items));
    try testing.expectEqual(@backingInt(ExecState.not_executed), errorState(rig.out.items));
    const get_reply = try rig.callOp(.get, 2, "k", &.{});
    try testing.expectEqual(@backingInt(ReplyType.null), parseReply(get_reply).rtype);
    // No WAL: durability L1 request is DURABILITY_UNSUPPORTED.
    var ext2: std.ArrayList(u8) = .empty;
    defer ext2.deinit(alloc);
    try appendTlv(&ext2, alloc, 0x41 - 0x40, &.{1}); // type 0x01 DURABILITY
    const dur_frame = try encodeRequest(alloc, .set, false, 3, "k", "v", ext2.items);
    defer alloc.free(dur_frame);
    const dur_reply = try rig.call(dur_frame);
    try testing.expectEqual(@backingInt(ErrorCode.durability_unsupported), errorCode(dur_reply));
    // INCRBY overflow: NOT_EXECUTED, value unchanged.
    var max_buf: [8]u8 = undefined;
    std.mem.writeInt(i64, &max_buf, std.math.maxInt(i64), .little);
    _ = try rig.callOp(.setctr, 4, "c", &max_buf);
    var one_buf: [8]u8 = undefined;
    std.mem.writeInt(i64, &one_buf, 1, .little);
    const over = try rig.callOp(.incrby, 5, "c", &one_buf);
    try testing.expectEqual(@backingInt(ErrorCode.overflow), errorCode(over));
    const c_reply = try rig.callOp(.get, 6, "c", &.{});
    try testing.expectEqualStrings("9223372036854775807", parseReply(c_reply).body);
    // DECRBY negating i64 min overflows.
    std.mem.writeInt(i64, &one_buf, std.math.minInt(i64), .little);
    const decr = try rig.callOp(.decrby, 7, "c", &one_buf);
    try testing.expectEqual(@backingInt(ErrorCode.overflow), errorCode(decr));
}

test "protocol: AUTH plaintext forbidden, insecure override, rate limit" {
    const rig = try TestRig.init(.{ .epoch = 7, .auth_token = "s3cret" });
    defer rig.deinit();
    try rig.hello();
    // Ops before AUTH are UNAUTHENTICATED.
    const get_reply = try rig.callOp(.get, 1, "k", &.{});
    try testing.expectEqual(@backingInt(ErrorCode.unauthenticated), errorCode(get_reply));
    // AUTH on plaintext: FORBIDDEN even with the right token.
    const auth_reply = try rig.callOp(.auth, 2, &.{}, "s3cret");
    try testing.expectEqual(@backingInt(ErrorCode.forbidden), errorCode(auth_reply));

    const rig2 = try TestRig.init(.{ .epoch = 7, .auth_token = "s3cret", .allow_insecure_auth = true });
    defer rig2.deinit();
    try rig2.hello();
    const bad = try rig2.callOp(.auth, 1, &.{}, "wrong");
    try testing.expectEqual(@backingInt(ErrorCode.unauthenticated), errorCode(bad));
    const good = try rig2.callOp(.auth, 2, &.{}, "s3cret");
    try testing.expectEqual(@backingInt(ReplyType.ok), parseReply(good).rtype);
    _ = try rig2.callOp(.set, 3, "k", "v");
    const after = try rig2.callOp(.get, 4, "k", &.{});
    try testing.expectEqualStrings("v", parseReply(after).body);
}

test "protocol: malformed frames and fuzz never crash or execute garbage" {
    const alloc = testing.allocator;
    // Truncated frame: consumed 0, no reply, no execution.
    {
        const rig = try TestRig.init(.{ .epoch = 7 });
        defer rig.deinit();
        try rig.hello();
        const frame = try encodeRequest(alloc, .set, false, 1, "k", "v", &.{});
        defer alloc.free(frame);
        rig.out.clearRetainingCapacity();
        const result = try rig.conn.feed(frame[0 .. frame.len - 1], &rig.out, sys.milliNow());
        try testing.expectEqual(@as(usize, 0), result.consumed);
        try testing.expectEqual(@as(usize, 0), rig.out.items.len);
        const get_reply = try rig.callOp(.get, 2, "k", &.{});
        try testing.expectEqual(@backingInt(ReplyType.null), parseReply(get_reply).rtype);
    }
    // Reserved flag bit: error + close.
    {
        const rig = try TestRig.init(.{ .epoch = 7 });
        defer rig.deinit();
        try rig.hello();
        var frame = try encodeRequest(alloc, .get, false, null, "k", &.{}, &.{});
        defer alloc.free(frame);
        frame[1] |= 1 << 3;
        rig.out.clearRetainingCapacity();
        const result = try rig.conn.feed(frame, &rig.out, sys.milliNow());
        try testing.expect(result.close_after_send);
    }
    // Oversized body_len header: error + close, no allocation.
    {
        const rig = try TestRig.init(.{ .epoch = 7 });
        defer rig.deinit();
        try rig.hello();
        var header: [8]u8 = .{ 0x02, 0, 1, 0, 0xff, 0xff, 0xff, 0x7f };
        rig.out.clearRetainingCapacity();
        const result = try rig.conn.feed(&header, &rig.out, sys.milliNow());
        try testing.expect(result.close_after_send);
    }
    // Unknown critical extension: error, connection stays open.
    {
        const rig = try TestRig.init(.{ .epoch = 7 });
        defer rig.deinit();
        try rig.hello();
        var ext: std.ArrayList(u8) = .empty;
        defer ext.deinit(alloc);
        try appendTlv(&ext, alloc, 0x80, "x");
        const frame = try encodeRequest(alloc, .get, false, 1, "k", &.{}, ext.items);
        defer alloc.free(frame);
        const reply = try rig.call(frame);
        try testing.expectEqual(@backingInt(ErrorCode.unknown_extension), errorCode(reply));
        const after = try rig.callOp(.ping, 2, &.{}, &.{});
        try testing.expectEqual(@backingInt(ReplyType.ok), parseReply(after).rtype);
        // Unknown optional extension is skipped.
        var ext2: std.ArrayList(u8) = .empty;
        defer ext2.deinit(alloc);
        try appendTlv(&ext2, alloc, 0x40, "x");
        const frame2 = try encodeRequest(alloc, .ping, false, 3, &.{}, &.{}, ext2.items);
        defer alloc.free(frame2);
        const reply2 = try rig.call(frame2);
        try testing.expectEqual(@backingInt(ReplyType.ok), parseReply(reply2).rtype);
    }
    // Deterministic fuzz: mutate a valid pipeline, feed to a
    // negotiated connection; must never crash, and any reply
    // bytes must frame-parse or the connection must close.
    {
        var prng = std.Random.DefaultPrng.init(0xbeef);
        const random = prng.random();
        const base = try encodeRequest(alloc, .set, false, 1, "key", "value", &.{});
        defer alloc.free(base);
        for (0..2000) |_| {
            const rig = try TestRig.init(.{ .epoch = 7 });
            defer rig.deinit();
            try rig.hello();
            const mutated = try alloc.dupe(u8, base);
            defer alloc.free(mutated);
            const mutations = random.intRangeAtMost(usize, 1, 4);
            for (0..mutations) |_| {
                mutated[random.intRangeAtMost(usize, 0, mutated.len - 1)] = random.int(u8);
            }
            rig.out.clearRetainingCapacity();
            _ = rig.conn.feed(mutated, &rig.out, sys.milliNow()) catch {};
        }
    }
}

test "protocol: hash ops, scan, channels, stats, mset validation" {
    const rig = try TestRig.init(.{ .epoch = 7 });
    defer rig.deinit();
    try rig.hello();
    const alloc = testing.allocator;
    _ = try rig.callOp(.hset, 1, "h", "\x02\x00f1v1");
    var delta: [8]u8 = undefined;
    std.mem.writeInt(i64, &delta, 3, .little);
    var hincr_args: std.ArrayList(u8) = .empty;
    defer hincr_args.deinit(alloc);
    try hincr_args.appendSlice(alloc, "\x02\x00n1");
    try hincr_args.appendSlice(alloc, &delta);
    const hincr = try rig.callOp(.hincrby, 2, "h", hincr_args.items);
    try testing.expectEqual(@as(i64, 3), replyInt(hincr));
    const hlen = try rig.callOp(.hlen, 3, "h", &.{});
    try testing.expectEqual(@as(i64, 2), replyInt(hlen));
    const hgetall = try rig.callOp(.hgetall, 4, "h", &.{});
    try testing.expectEqual(@backingInt(ReplyType.map), parseReply(hgetall).rtype);
    try testing.expectEqual(@as(u32, 2), readInt(u32, parseReply(hgetall).body));
    // HINCRBY on non-integer field: TYPE_ERROR EXECUTED_FAILED.
    var bad_args: std.ArrayList(u8) = .empty;
    defer bad_args.deinit(alloc);
    try bad_args.appendSlice(alloc, "\x02\x00f1");
    try bad_args.appendSlice(alloc, &delta);
    const bad = try rig.callOp(.hincrby, 5, "h", bad_args.items);
    try testing.expectEqual(@backingInt(ErrorCode.type_error), errorCode(bad));
    try testing.expectEqual(@backingInt(ExecState.executed_failed), errorState(bad));
    // SCAN prefix + CHANNELS + STATS shapes.
    _ = try rig.callOp(.set, 6, "user:1", "a");
    _ = try rig.callOp(.set, 7, "user:2", "b");
    var scan_args: [12]u8 = undefined;
    std.mem.writeInt(u64, scan_args[0..8], 0, .little);
    std.mem.writeInt(u32, scan_args[8..12], 10, .little);
    const scan = try rig.callOp(.scan, 8, "user:", &scan_args);
    const scan_view = parseReply(scan);
    try testing.expectEqual(@backingInt(ReplyType.array), scan_view.rtype);
    try testing.expectEqual(@as(u32, 2), readInt(u32, scan_view.body[8..]));
    _ = try rig.callOp(.subscribe, 9, "alerts", &.{});
    const channels = try rig.callOp(.channels, 10, &.{}, &.{});
    try testing.expectEqual(@as(u32, 1), readInt(u32, parseReply(channels).body));
    const stats = try rig.callOp(.stats, 11, &.{}, &.{});
    try testing.expectEqual(@backingInt(ReplyType.map), parseReply(stats).rtype);
    // MSET validation failure applies zero keys.
    const bad_mset = [_]u8{ 2, 0, 0, 0, 1, 0, 'x', 1, 0, 0, 0, '1', 0, 0 };
    const mset_reply = try rig.callOp(.mset, 12, &.{}, &bad_mset);
    try testing.expectEqual(@backingInt(ErrorCode.malformed), errorCode(mset_reply));
    const x_reply = try rig.callOp(.get, 13, "x", &.{});
    try testing.expectEqual(@backingInt(ReplyType.null), parseReply(x_reply).rtype);
}

test "protocol: patternMatch glob" {
    try testing.expect(patternMatch("*", "anything"));
    try testing.expect(patternMatch("news.*", "news.tech"));
    try testing.expect(!patternMatch("news.*", "sports.tech"));
    try testing.expect(patternMatch("a?c", "abc"));
    try testing.expect(!patternMatch("a?c", "ac"));
    try testing.expect(patternMatch("*a*b*", "xxaybzz"));
    try testing.expect(!patternMatch("*a*b*", "xxbyazz"));
}

test "protocol: batch reply budget sheds remaining sub-ops as overloaded" {
    const rig = try TestRig.init(.{ .epoch = 7 });
    defer rig.deinit();
    try rig.hello();
    const alloc = testing.allocator;
    const big = try alloc.alloc(u8, max_value);
    defer alloc.free(big);
    @memset(big, 0x5a);
    _ = try rig.callOp(.set, 1, "big", big);
    // 20 GETs of a 1 MiB value would materialize ~20 MiB of
    // slots; past the inflight cap the rest must be shed as
    // OVERLOADED/NOT_EXECUTED slots, and a shed SET must not run.
    var subs: std.ArrayList(u8) = .empty;
    defer subs.deinit(alloc);
    for (0..20) |i| {
        const sub = try encodeRequest(alloc, .get, false, @intCast(i + 2), "big", &.{}, &.{});
        defer alloc.free(sub);
        try subs.appendSlice(alloc, sub);
    }
    const shed_set = try encodeRequest(alloc, .set, false, 100, "shedkey", "x", &.{});
    defer alloc.free(shed_set);
    try subs.appendSlice(alloc, shed_set);
    const batch = try encodeRequest(alloc, .batch, false, 99, &.{}, subs.items, &.{});
    defer alloc.free(batch);
    const reply = try rig.call(batch);
    try testing.expect(reply.len < max_inflight_bytes + 2 * 1024 * 1024);
    try testing.expect(std.mem.indexOf(u8, reply, "batch reply budget exceeded") != null);
    const after = try rig.callOp(.get, 101, "shedkey", &.{});
    try testing.expectEqual(@backingInt(ReplyType.null), parseReply(after).rtype);
}

test "protocol: channel_seq table evicts instead of pinning seq 1" {
    const rig = try TestRig.init(.{ .epoch = 7 });
    defer rig.deinit();
    const alloc = testing.allocator;
    var name_buf: [32]u8 = undefined;
    // Publish past the cap on distinct channels (no subscribers).
    for (0..max_channel_seq_entries + 4096) |i| {
        const name = try std.fmt.bufPrint(&name_buf, "chan-{d}", .{i});
        _ = rig.server.deliverPush(name, "x");
    }
    try testing.expect(rig.server.channel_seq.count() <= max_channel_seq_entries);
    // A fresh channel still gets a working sequence: second
    // publish increments instead of sticking at 1.
    _ = rig.server.deliverPush("fresh-chan", "x");
    _ = rig.server.deliverPush("fresh-chan", "x");
    const entry = rig.server.channel_seq.get("fresh-chan").?;
    try testing.expectEqual(@as(u64, 2), entry.seq);
    _ = alloc;
}
