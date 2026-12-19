//! Optimized epoll TCP server.
//!
//! This is the default measured path (io_uring is opt-in via
//! `--uring` only; see main.zig). It replaces the old
//! thread-per-connection path with one nonblocking event loop:
//!
//! * connections are 32-byte slots in a chunked table that never
//!   moves; queues and epoll carry (slot id, generation) references,
//!   so a stale reference to a closed-and-recycled connection is
//!   detected and skipped instead of dereferencing reused state
//!   (the old *Conn queues could corrupt the connection list that
//!   way when a round cap left unvisited entries behind);
//! * idle connections hold no heap buffers: recv goes into one
//!   shared 32 KiB scratch buffer and complete lines execute in
//!   place; only a partial line or leftover pipeline is stashed in
//!   a pooled buffer, and drained output buffers return to the pool;
//! * ready connections are served round-robin from a ring buffer
//!   with a per-connection command budget, so one pipelining client
//!   cannot monopolize the loop;
//! * replies barrier to their batch's highest durability level
//!   before sending (v1/L2: WAL written to kernel; L3: fdatasync;
//!   L0/L1 ack without waiting, WAL sync tick flushes ~2 ms);
//! * output backpressure pauses reads instead of buffering without
//!   bound; a half-closed peer (shutdown WR) still gets its pending
//!   replies flushed, and RDHUP interest is dropped whenever reads
//!   are paused/closing so a half-close cannot spin the loop at
//!   100% CPU; a connection with no remaining interest is removed
//!   from epoll entirely (EPOLLHUP/ERR are reported even for a
//!   zero-interest registration, so MOD-to-0 would spin on HUP
//!   while replies are still pending) and re-added
//!   when interest returns, at which point level-triggered
//!   HUP/RDHUP/IN state is reported again; accept pauses on EMFILE
//!   instead of busy-looping on the level-triggered listen socket,
//!   and otherwise runs whenever the listen socket is signaled
//!   (listen_pending), so a long batch cannot starve it and idle
//!   rounds pay no guaranteed-EAGAIN accept4.
//!
//! A connection is a small state machine here rather than an OS thread.
//! `CRASH` destroys only that connection state; the loop and every other
//! connection keep serving.
//!
//! Multi-core mode (`serveMulti`, --workers N>1): N reactor threads,
//! each with its own SO_REUSEPORT listen socket (kernel balances
//! accepts), epoll instance, and slot table. The store is sharded
//! independently of the reactor count (kv.zig: at least 256
//! shards), and every command executes directly on the
//! connection's own reactor under the key's shard mutex, reads
//! and writes alike — there is no cross-core dispatch hop and no
//! reparse. Correctness: (a) per-connection FIFO — only that
//! reactor ever processes the connection, in wire order,
//! appending each reply before parsing the next line; (b)
//! per-key linearizability — every shard operation holds the
//! shard mutex across its whole read-modify-write; (c) WAL order
//! = apply order — the shard mutex is held across WAL append and
//! in-memory commit, and there is no per-reactor WAL staging
//! anywhere, so nothing staged can be overtaken. L2/L3 replies
//! wait for the round barrier before sending (barrierSeq makes
//! cross-reactor reads barrier too), so no L2 ack is ever sent
//! before its mutation is SIGKILL-durable, in either mode.
//! Accepted cost: a hot shard's
//! mutex can bounce between reactors and block a reactor
//! briefly; 256 shards make that rare outside a single hot key.
//! Single-core mode is the same direct path with one reactor.
//! (The pre-pass-5 SPSC/eventfd owner-dispatch machinery was
//! removed 2026-12-12: nothing had dispatched through it since
//! pass 5, and its sequence/held-reply state was dead weight in
//! every Slot.)

const std = @import("std");
const posix = std.posix;
const sys = @import("sys.zig");
const kv_mod = @import("kv.zig");
const pubsub_mod = @import("pubsub.zig");
const simd_mod = @import("simd.zig");
const protocol = @import("protocol.zig");

const Store = kv_mod.Store;

// Batch limits: rounds are sized so the WAL flush + send pass runs
// often enough to keep p99 down at 20k-100k connections, while one
// round still sweeps thousands of connections. The per-connection
// cap of 32 is the fairness guard.
// Pass 6: rounds doubled (4096 -> 8192 visits/events/accepts,
// 16384 -> 32768 commands). At 100k-500k held connections the
// per-round fixed costs (epoll_wait, WAL flush barrier, slab
// clear, accept gate) are paid per sweep; a bigger round halves
// them per operation and lets one sweep cover more of the held
// set before replies go out. Per-connection fairness cap (32)
// is unchanged, so one pipelining client still cannot monopolize.
const max_events = 8192;
const max_accepts_per_round = 8192;
const max_conn_visits_per_round = 8192;
const max_commands_per_conn_round = 32;
const max_commands_per_round = 32768;
/// Per-connection send cap per flush. Was 64 KiB: with the old
/// 32 KiB effective SO_SNDBUF that paced every large reply in
/// ~40 ms delayed-ACK quanta (measured: 64 KiB GET 41 ms,
/// 1 MiB GET 536 ms on loopback). 1 MiB = max value size, so a
/// large reply leaves in one flush when the kernel accepts it;
/// WouldBlock still bounds a slow reader, and the round command
/// budget bounds fairness across connections.
const max_send_per_conn_round = 1024 * 1024;
const max_line_len = 8192;
/// Backpressure thresholds: pause reads once 64 KiB of replies are
/// unsent (one send round's worth), resume below 16 KiB. The old
/// 1 MiB pause let a slow reader pin a megabyte per connection
/// before the loop pushed back.
const read_pause_bytes = 64 * 1024;
const read_resume_bytes = 16 * 1024;
/// Reply slab retained-capacity caps (see reply_slab below): a
/// freak round must not pin its peak slab for the process life.
const max_slab_retained_bytes = 512 * 1024;
const max_slab_retained_segs = 8192; // one seg per visited conn
const scratch_len = 32 * 1024;
/// Idle connections hold no heap I/O buffers: drained in/out buffers
/// go back to this bounded pool and are re-obtained on next use, so
/// RSS scales with active connections, not held ones. Oversized
/// buffers (backpressure) are freed instead of pooled.
const max_pooled_bufs = 1024;
const max_pooled_buf_bytes = 16 * 1024;
/// Total pooled capacity retained per reactor. Count x per-buffer
/// caps alone allowed 4096 x 128 KiB = 512 MiB idle retained.
// Pass 6: 2 MiB -> 512 KiB per reactor. The pool only serves
// partial-line leftovers and WouldBlock spills (complete lines
// and replies never touch it), so 1024 buffers / 512 KiB is far
// beyond steady-state need; the old cap let idle retained pool
// memory reach ~40 B/conn at 200k held across 4 reactors.
const max_pooled_bytes = 512 * 1024;

const chunk_slots = 4096;
const no_buf: u32 = std.math.maxInt(u32);
const listen_ref: u64 = std.math.maxInt(u64);
const wake_ref: u64 = std.math.maxInt(u64) - 1;
/// Per-connection queued+unsent push cap is configurable
/// (protocol Config push_queue_bytes, --push-queue-bytes,
/// default 16 MiB) with a global budget across connections
/// (push_total_bytes, default 256 MiB). The old fixed caps
/// (256 KiB inbox + 1 MiB unsent) disconnected a JS subscriber
/// mid-burst: 50k x 100 B is ~6.4 MB per subscriber, and a
/// slower-draining client filled 1 MiB while Redis buffered
/// the whole burst in RAM and delivered it. Overflow past
/// either cap queues a GAP push (v2) / error line (v1),
/// flushes it, then closes -- visible, counted, never silent.
/// Push pacing: flush (barrier + drain inbox + send) mid-round
/// once this many push bytes are queued for this reactor, and
/// end a publisher's visit at the same threshold. Without it
/// one round could execute 32k pipelined PUBLISHes before any
/// drain/send, overflowing the per-subscriber queue and
/// dropping/disconnecting even a fast subscriber (burst loss).
const push_flush_bytes: usize = 32 * 1024;
/// v1 slow-consumer notice, flushed before close (v1 has no
/// sequence numbers, so this line is its gap signal).
const slow_consumer_line = "-ERR slow consumer: push queue overflow, disconnecting\n";
/// Per-connection v1 subscription cap, matching protocol v2's
/// max_subscriptions. Without it one connection could register
/// unbounded channels/patterns (memory + pattern fan-out +
/// O(n^2) duplicate walks on its reactor).
pub const max_v1_subscriptions: usize = 10_000;
const Flags = packed struct(u10) {
    close_after_send: bool = false,
    read_paused: bool = false,
    peer_eof: bool = false,
    queued: bool = false,
    dirty: bool = false,
    /// Registered epoll interest, packed here instead of a u32
    /// event mask: read = IN|RDHUP, write = OUT. Both false means
    /// the fd is NOT registered with epoll at all (CTL_DEL done,
    /// or not yet CTL_ADDed during accept): updateInterest removes
    /// zero-interest connections instead of MODing them to 0,
    /// because EPOLLHUP/ERR fire regardless of the mask and a
    /// HUPped zero-interest registration spins epoll_wait.
    interest_read: bool = false,
    interest_write: bool = false,
    /// Protocol v2 (binary) connection: decided by first-byte
    /// sniffing or a `HELLO 2` text upgrade. `decided` false
    /// means no byte seen yet (either protocol may start).
    v2_mode: bool = false,
    decided: bool = false,
    /// Push overflow: GAP/error queued, close after flush;
    /// further pushes for this connection drop at drain.
    push_dead: bool = false,
};

/// One connection. 28 bytes; chunks of these are allocated once
/// and never moved or copied, so slot ids are stable for the life
/// of the server. `gen` increments on every reuse: a queued
/// reference carrying an old generation is stale and must be
/// skipped. out_idx is a pooled-buffer index, no_buf, or a
/// reply-slab segment index tagged with slab_bit (see
/// reply_slab). (Was 32 bytes with cross-core head_seq/in_flight
/// sequence state; removed with the dispatch machinery.)
const Slot = struct {
    fd: sys.fd_t = -1,
    gen: u32 = 0,
    in_off: u32 = 0,
    out_off: u32 = 0,
    in_idx: u32 = no_buf,
    out_idx: u32 = no_buf,
    flags: Flags = .{},
};

comptime {
    if (@sizeOf(Slot) != 28) @compileError("Slot must be 28 bytes");
}

/// out_idx tag for a reply-slab segment (index in the low bits).
/// no_buf (all bits set) is checked before this tag everywhere.
const slab_bit: u32 = 1 << 31;
const slab_idx_mask: u32 = slab_bit - 1;

fn isSlabIdx(idx: u32) bool {
    return idx != no_buf and idx & slab_bit != 0;
}

/// One connection's contiguous replies in the per-round slab.
/// u32 fields (8 bytes, was 16): a round's slab is bounded by
/// max_commands_per_round replies of at most ~max_line_len each
/// on the raw path (<= ~256 MiB), far under 4 GiB; replyTarget
/// refuses to start a segment past the u32 range instead of
/// truncating. Halving the segment halves the cache footprint
/// of the sendDirty sweep (8192 segs = 64 KiB, was 128 KiB).
const ReplySeg = struct {
    start: u32,
    len: u32,
};

fn makeRef(id: u32, gen: u32) u64 {
    return (@as(u64, gen) << 32) | id;
}
fn refId(ref: u64) u32 {
    return @truncate(ref);
}
fn refGen(ref: u64) u32 {
    return @truncate(ref >> 32);
}

/// Result of executing one protocol line through an external
/// executor. `crashed` closes the connection (raw CRASH parity);
/// the executor is responsible for restarting whatever crashed.
pub const LineOutcome = enum { replied, quit, crashed };

/// External line-execution hook: VM Zig (vm.zig) implements this
/// so the raw event loop never imports VM code. The executor
/// appends the reply (with trailing newline) to `out`; replies
/// are held until the loop's WAL flush barrier, so the durability
/// contract is identical to raw execution.
pub const LineExecutor = struct {
    ctx: *anyopaque,
    exec_fn: *const fn (ctx: *anyopaque, conn_id: u32, line: []const u8, out: *std.ArrayList(u8)) anyerror!LineOutcome,

    pub fn execute(self: LineExecutor, conn_id: u32, line: []const u8, out: *std.ArrayList(u8)) anyerror!LineOutcome {
        return self.exec_fn(self.ctx, conn_id, line, out);
    }
};

const PushAcct = protocol.PushAcct;

/// One connection's subscription to one channel. Refcounted:
/// the reactor's registry owns one reference, the broker one,
/// each in-flight publish snapshot and queued inbox message
/// one each — so disconnect (unsubscribe + registry release)
/// can never free the context under a publisher on another
/// reactor. Freed by the last release.
const SubCtx = struct {
    server: *EpollServer,
    ref: u64,
    channel: []u8,
    acct: *PushAcct,
    /// Next subscription of the same connection (reactor
    /// registry list; see EpollServer.subs).
    next: ?*SubCtx = null,
    is_pattern: bool = false,
    /// Wyhash of (is_pattern, channel): duplicate-subscribe
    /// walks compare this first, so reaching the subscription
    /// cap does not cost O(n^2) string compares.
    channel_hash: u64 = 0,
    refs: std.atomic.Value(u32) = .init(1),
    /// False once overflow GAP/error is queued (once only).
    active: std.atomic.Value(bool) = .init(true),

    fn retain(ctx: *anyopaque) void {
        const self: *SubCtx = @ptrCast(@alignCast(ctx));
        _ = self.refs.fetchAdd(1, .monotonic);
    }
    fn release(ctx: *anyopaque) void {
        const self: *SubCtx = @ptrCast(@alignCast(ctx));
        if (self.refs.fetchSub(1, .acq_rel) == 1) {
            const allocator = self.server.allocator;
            self.acct.release(allocator);
            allocator.free(self.channel);
            allocator.destroy(self);
        }
    }
    fn deliver(ctx: *anyopaque, channel: []const u8, msg: []const u8) bool {
        const self: *SubCtx = @ptrCast(@alignCast(ctx));
        const server = self.server;
        const line_len = 2 + channel.len + 1 + msg.len + 1;
        if (!self.active.load(.acquire)) return false;
        if (!self.acct.admit(line_len)) {
            // Slow subscriber (per-connection cap or global
            // budget): error line flushed before close, never
            // a silent drop. v1 has no sequence numbers, so
            // the line is the visible gap signal. Pacing
            // (push_flush_bytes) keeps a fast subscriber's
            // queue drained, so this only fires when it lags.
            if (self.active.swap(false, .acq_rel)) {
                self.acct.srv.notePushOverflow();
                const line = server.allocator.dupe(u8, slow_consumer_line) catch
                    server.allocator.alloc(u8, 0) catch return false;
                if (line.len > 0) self.acct.srv.notePushGap();
                retain(self);
                server.enqueueInbox(.{
                    .ref = self.ref,
                    .bytes = line,
                    .sub = self,
                    .close_conn = true,
                });
            }
            return false;
        }
        const line = server.allocator.alloc(u8, line_len) catch {
            self.acct.releaseBytes(line_len);
            return false;
        };
        // "! <channel> <msg>\n" (spec delivery format).
        line[0] = '!';
        line[1] = ' ';
        @memcpy(line[2..][0..channel.len], channel);
        line[2 + channel.len] = ' ';
        @memcpy(line[3 + channel.len ..][0..msg.len], msg);
        line[line_len - 1] = '\n';
        retain(self);
        server.enqueueInbox(.{ .ref = self.ref, .bytes = line, .sub = self });
        return true;
    }
    fn subscriber(self: *SubCtx) pubsub_mod.Subscriber {
        return .{
            .ctx = self,
            .deliver_fn = deliver,
            .retain_fn = retain,
            .release_fn = release,
            // Connection identity: exact+pattern dedupe in broker.
            .conn_id = self.ref,
        };
    }
};

/// A pub/sub delivery queued for this reactor by a publisher
/// on any thread. `bytes` and one subscription-context
/// reference (v1 SubCtx or v2 V2SubCtx) are owned by the
/// message until drainInbox releases both. Normal messages
/// carry a push-budget reservation (PushAcct.admit);
/// close_conn messages carry the GAP push / error line to
/// append and flush before closing (not reserved).
const InboxMsg = struct {
    ref: u64,
    bytes: []u8,
    sub: ?*SubCtx = null,
    v2sub: ?*V2SubCtx = null,
    /// Slow-subscriber overflow: append bytes (GAP/error),
    /// flush, then close. Prioritized over later pushes,
    /// which drop at drain once push_dead is set.
    close_conn: bool = false,
};

/// One v2 subscription's delivery sink context. Refcounted
/// like SubCtx: the protocol registry holds one reference
/// (released on unsubscribe/disconnect via Sink.release), each
/// queued inbox message one. `active` flips false on
/// unsubscribe so queued pushes drop at drain instead of
/// landing after the UNSUBSCRIBE ack.
const V2SubCtx = struct {
    server: *EpollServer,
    ref: u64,
    acct: *PushAcct,
    refs: std.atomic.Value(u32) = .init(1),
    active: std.atomic.Value(bool) = .init(true),

    fn retain(ctx: *anyopaque) void {
        const self: *V2SubCtx = @ptrCast(@alignCast(ctx));
        _ = self.refs.fetchAdd(1, .monotonic);
    }
    fn release(ctx: *anyopaque) void {
        const self: *V2SubCtx = @ptrCast(@alignCast(ctx));
        if (self.refs.fetchSub(1, .acq_rel) == 1) {
            self.acct.release(self.server.allocator);
            self.server.allocator.destroy(self);
        }
    }
    fn deactivate(ctx: *anyopaque) void {
        const self: *V2SubCtx = @ptrCast(@alignCast(ctx));
        self.active.store(false, .release);
    }
    fn deliver(ctx: *anyopaque, frame: []const u8) bool {
        const self: *V2SubCtx = @ptrCast(@alignCast(ctx));
        if (!self.active.load(.acquire)) return false;
        if (!self.acct.admit(frame.len)) {
            // Slow subscriber: GAP push (seq past the first
            // dropped frame) queued behind everything already
            // accepted, flushed before close so onGap fires
            // with counts -- not a bare close eating the queue.
            if (self.active.swap(false, .acq_rel)) {
                self.acct.srv.notePushOverflow();
                const gap = protocol.Server.buildGapFrame(
                    self.server.allocator,
                    frame,
                ) orelse self.server.allocator.alloc(u8, 0) catch return false;
                if (gap.len > 0) self.acct.srv.notePushGap();
                retain(self);
                self.server.enqueueInbox(.{
                    .ref = self.ref,
                    .bytes = gap,
                    .v2sub = self,
                    .close_conn = true,
                });
            }
            return false;
        }
        const bytes = self.server.allocator.dupe(u8, frame) catch {
            self.acct.releaseBytes(frame.len);
            return false;
        };
        retain(self);
        self.server.enqueueInbox(.{ .ref = self.ref, .bytes = bytes, .v2sub = self });
        return true;
    }
};

/// Per-connection v2 state owned by this reactor: the protocol
/// connection plus the sink-factory context (reactor + ref) its
/// subscriptions deliver through.
const V2ConnState = struct {
    server: *EpollServer,
    ref: u64,
    conn: *protocol.Conn,
    acct: *PushAcct,

    fn createSink(ctx: *anyopaque, allocator: std.mem.Allocator) anyerror!protocol.Sink {
        const self: *V2ConnState = @ptrCast(@alignCast(ctx));
        const sub = try allocator.create(V2SubCtx);
        self.acct.retain();
        sub.* = .{ .server = self.server, .ref = self.ref, .acct = self.acct };
        return .{
            .ctx = sub,
            .deliver_fn = V2SubCtx.deliver,
            .retain_fn = V2SubCtx.retain,
            .release_fn = V2SubCtx.release,
            .deactivate_fn = V2SubCtx.deactivate,
        };
    }
};

/// Default serving path (epoll multi-reactor). io_uring is opt-in
/// via --uring; see uring.zig for why it is not the default.
pub const EpollServer = struct {
    allocator: std.mem.Allocator,
    store: *Store,
    epoll_fd: sys.fd_t,
    listen_fd: sys.fd_t,
    chunks: std.ArrayList(*[chunk_slots]Slot) = .empty,
    slot_count: u32 = 0,
    free_ids: std.ArrayList(u32) = .empty,
    /// Ready queue: power-of-two ring of connection references.
    ready: []u64,
    ready_head: usize = 0,
    ready_tail: usize = 0,
    dirty: std.ArrayList(u64) = .empty,
    /// Per-round reply slab: replies for a connection with no
    /// pooled out buffer append contiguously here (one hot
    /// ArrayList instead of obtain/release pool churn per
    /// connection per round) as a ReplySeg referenced from
    /// Slot.out_idx. sendDirty sends segments in place; only a
    /// partial/WouldBlock remainder spills to a pooled buffer.
    /// The slab is cleared at the end of every sendDirty, so a
    /// segment never outlives the run() iteration that produced
    /// it: every append path marks its connection dirty (or kills
    /// it), and sendDirty either sends, spills, or drops (dead
    /// connection) every segment before clearing. Replies still
    /// sit behind the WAL flush barrier: nothing here is sent
    /// before processReady's flushWalForReplies, exactly as with
    /// pooled out buffers.
    reply_slab: std.ArrayList(u8) = .empty,
    reply_segs: std.ArrayList(ReplySeg) = .empty,
    /// Buffer pool: slots hold a drained buffer or null; free_bufs
    /// is the stack of reusable indices.
    bufs: std.ArrayList(?std.ArrayList(u8)) = .empty,
    free_bufs: std.ArrayList(u32) = .empty,
    pooled_bufs: usize = 0,
    pooled_bytes: usize = 0,
    accepts_paused: bool = false,
    /// Listen socket may have pending connects: set by the listen
    /// epoll event (level-triggered) and when acceptReady stops
    /// on its budget instead of EAGAIN; cleared on EAGAIN. Gates
    /// acceptReady so idle rounds pay no guaranteed-EAGAIN
    /// accept4 syscall, without losing pass 4's anti-starvation
    /// property: while connects remain, this stays true and
    /// every round accepts.
    listen_pending: bool = true,
    /// Shared recv scratch: complete lines execute directly from
    /// here; only leftovers are copied into a pooled buffer.
    scratch_in: []u8,
    /// Heap-allocated: 4096 epoll events do not belong on the stack.
    events: []sys.EpollEvent,
    crashes: std.atomic.Value(u64) = .init(0),
    /// Optional external line executor (VM Zig plugs in here).
    /// Null = raw execution against the store. When set, every
    /// line goes to the executor; the loop still owns sockets,
    /// buffers and the WAL flush barrier.
    executor: ?LineExecutor = null,
    worker_id: u16 = 0,
    /// Highest durability level executed since the last barrier
    /// (v1 mutation / executor line = L2, v2 = its requested
    /// level). The barrier runs only when this reaches L2 (L3
    /// fdatasyncs): L0/L1-only rounds ack without waiting for
    /// the kernel write and the WAL sync tick flushes them.
    round_durability: u8 = 0,
    /// Last Store.externalWalSeq / barrierSeq this reactor
    /// barriered for. barrierSeq is bumped before any L2/L3
    /// write applies on any reactor/thread, so a read round
    /// here barriers if it may have observed such a write --
    /// multi-reactor rounds no longer barrier unconditionally.
    seen_external_seq: u64 = 0,
    seen_barrier_seq: u64 = 0,
    multi_reactor: bool = false,

    /// Per-round work budgets. Defaults are the raw path's;
    /// serveWithExecutor overrides them with a much smaller round
    /// so an expensive external executor (VM Zig, ~24 us/command)
    /// cannot starve acceptReady for hundreds of milliseconds.
    /// Generic on purpose: the loop never imports executor code,
    /// and no caller wiring is needed beyond serveWithExecutor.
    /// Cross-reactor pub/sub delivery inbox + wake eventfd.
    /// Publishers (any reactor, VM host import, threaded path)
    /// append formatted "! channel msg" lines here under
    /// inbox_mutex and signal wake_fd on the empty->non-empty
    /// transition; this reactor drains into connection out
    /// buffers in its own loop, so delivery never writes a
    /// socket or touches slot state off-reactor. Idle cost:
    /// one fd per reactor, no polling.
    wake_fd: sys.fd_t = -1,
    inbox_mutex: sys.Mutex = .{},
    inbox: std.ArrayList(InboxMsg) = .empty,
    /// Bytes queued in inbox (atomic mirror for the pacing
    /// checks in processConn/processReady, which must not take
    /// inbox_mutex per command).
    inbox_bytes: std.atomic.Value(usize) = .init(0),
    /// This reactor's subscriptions by connection ref ->
    /// intrusive SubCtx list (reactor-thread only; publishers
    /// never touch the registry, only SubCtx atomics + the
    /// inbox). The old flat ArrayList was scanned whole on
    /// every SUBSCRIBE/UNSUBSCRIBE/disconnect: with 10k
    /// subscribers on a reactor, each disconnect cost a 10k
    /// scan and churn was O(n^2). Lazy: reactors with no v1
    /// subscribers pay nothing.
    subs: ?std.AutoHashMap(u64, *SubCtx) = null,
    /// Live v2 connections by slot ref (reactor thread only).
    /// Allocated lazily on the first v2 connection so v1-only
    /// reactors pay nothing.
    v2_conns: ?std.AutoHashMap(u64, *V2ConnState) = null,
    /// Push bytes sitting in connection out buffers, by ref:
    /// the unsent half of PushAcct.queued. sendDirty releases
    /// as bytes leave; markDead releases the remainder.
    /// Lazy: reactors with no subscribers pay nothing.
    push_out: ?std.AutoHashMap(u64, PushOut) = null,
    round_visit_budget: usize = max_conn_visits_per_round,
    round_command_budget: usize = max_commands_per_round,
    /// Wall-clock round cap in ms; 0 disables (raw path).
    round_time_budget_ms: i64 = 0,
    accept_budget: usize = max_accepts_per_round,
    /// Live-connection cap for this reactor; 0 = unlimited
    /// (the held-connections design point). Operators exposed
    /// to untrusted clients set --max-connections: excess
    /// connects are accepted and closed immediately, counted in
    /// `conns_rejected`, instead of pinning slots/fds until the
    /// process fd quota pauses accepts for everyone.
    max_connections: usize = 0,
    conns_rejected: u64 = 0,

    pub const Options = struct {
        reuse_port: bool = false,
        multi_reactor: bool = false,
        worker_id: u16 = 0,
        executor: ?LineExecutor = null,
        round_visit_budget: usize = max_conn_visits_per_round,
        round_command_budget: usize = max_commands_per_round,
        round_time_budget_ms: i64 = 0,
        accept_budget: usize = max_accepts_per_round,
        max_connections: usize = 0,
    };

    pub fn init(allocator: std.mem.Allocator, store: *Store, port: u16) !EpollServer {
        return initOptions(allocator, store, port, .{});
    }

    pub fn initOptions(
        allocator: std.mem.Allocator,
        store: *Store,
        port: u16,
        opts: Options,
    ) !EpollServer {
        const listen_fd = try sys.socket(
            posix.AF.INET,
            posix.SOCK.STREAM | posix.SOCK.NONBLOCK | posix.SOCK.CLOEXEC,
            0,
        );
        errdefer sys.close(listen_fd);
        try posix.setsockopt(
            listen_fd,
            posix.SOL.SOCKET,
            posix.SO.REUSEADDR,
            &std.mem.toBytes(@as(c_int, 1)),
        );
        if (opts.reuse_port) try sys.setReusePort(listen_fd);
        // TCP_NODELAY on the listen socket is inherited by accepted
        // sockets on Linux: one setsockopt here instead of per accept.
        sys.setTcpNoDelay(listen_fd);
        // No SO_RCVBUF/SO_SNDBUF caps: setting them disables TCP
        // autotuning, and the old 16 KiB request (32 KiB effective)
        // throttled every reply over ~64 KiB into ~40 ms
        // delayed-ACK quanta (measured loopback: 64 KiB GET
        // 41 ms, 256 KiB 164 ms, 1 MiB 536 ms) and capped pub/sub
        // delivery the same way. Idle connections pin no kernel
        // buffer memory either way -- sndbuf/rcvbuf are caps, not
        // allocations -- so autotuning costs nothing at 500k held
        // sockets and grows only for connections actually moving
        // large values. Slow-reader memory stays bounded by the
        // user-space caps (read_pause_bytes, push queue caps).
        const addr = sys.ipv4Any(port);
        try sys.bind(listen_fd, @ptrCast(&addr), @sizeOf(sys.SockaddrIn));
        try sys.listen(listen_fd, 65535);

        const epoll_fd = try sys.epollCreate();
        errdefer sys.close(epoll_fd);
        const wake_fd = try sys.eventfd();
        errdefer sys.close(wake_fd);
        var wake_event = sys.EpollEvent{
            .events = sys.EPOLL.IN,
            .data = .{ .ptr = wake_ref },
        };
        try sys.epollCtl(epoll_fd, sys.EPOLL.CTL_ADD, wake_fd, &wake_event);
        const events = try allocator.alloc(sys.EpollEvent, max_events);
        errdefer allocator.free(events);
        const scratch_in = try allocator.alloc(u8, scratch_len);
        errdefer allocator.free(scratch_in);
        const ready = try allocator.alloc(u64, 1024);
        errdefer allocator.free(ready);
        var event = sys.EpollEvent{
            .events = sys.EPOLL.IN,
            .data = .{ .ptr = listen_ref },
        };
        try sys.epollCtl(epoll_fd, sys.EPOLL.CTL_ADD, listen_fd, &event);
        var reply_slab: std.ArrayList(u8) = .empty;
        errdefer reply_slab.deinit(allocator);
        try reply_slab.ensureTotalCapacity(allocator, 64 * 1024);
        var reply_segs: std.ArrayList(ReplySeg) = .empty;
        errdefer reply_segs.deinit(allocator);
        try reply_segs.ensureTotalCapacity(allocator, 1024);
        return .{
            .reply_slab = reply_slab,
            .reply_segs = reply_segs,
            .round_visit_budget = @max(1, opts.round_visit_budget),
            .round_command_budget = @max(1, opts.round_command_budget),
            .round_time_budget_ms = opts.round_time_budget_ms,
            .accept_budget = @max(1, opts.accept_budget),
            .max_connections = opts.max_connections,
            .allocator = allocator,
            .store = store,
            .wake_fd = wake_fd,
            .epoll_fd = epoll_fd,
            .listen_fd = listen_fd,
            .ready = ready,
            .scratch_in = scratch_in,
            .events = events,
            .multi_reactor = opts.multi_reactor,
            .worker_id = opts.worker_id,
            .executor = opts.executor,
        };
    }

    pub fn deinit(self: *EpollServer) void {
        // Unsubscribe everything this reactor registered, then
        // drop queued deliveries. Publishers racing deinit are
        // out of contract (servers stop before store teardown),
        // but refcounts keep even that from freeing early.
        if (self.subs) |*subs| {
            var it = subs.valueIterator();
            while (it.next()) |head| {
                var cur: ?*SubCtx = head.*;
                while (cur) |sub| {
                    cur = sub.next;
                    if (sub.is_pattern) {
                        _ = self.store.unsubscribePattern(sub.channel, sub.subscriber());
                    } else {
                        _ = self.store.unsubscribe(sub.channel, sub.subscriber());
                    }
                    SubCtx.release(sub);
                }
            }
            subs.deinit();
        }
        for (self.inbox.items) |msg| {
            if (!msg.close_conn) {
                if (msg.sub) |sub| sub.acct.releaseBytes(msg.bytes.len);
                if (msg.v2sub) |sub| sub.acct.releaseBytes(msg.bytes.len);
            }
            self.allocator.free(msg.bytes);
            if (msg.sub) |sub| SubCtx.release(sub);
            if (msg.v2sub) |sub| V2SubCtx.release(sub);
        }
        if (self.push_out) |*map| {
            var pit = map.valueIterator();
            while (pit.next()) |entry| {
                entry.acct.releaseBytes(entry.bytes);
                entry.acct.release(self.allocator);
            }
            map.deinit();
        }
        if (self.v2_conns) |*conns| {
            var it = conns.valueIterator();
            while (it.next()) |state| {
                state.*.conn.deinit();
                state.*.acct.release(self.allocator);
                self.allocator.destroy(state.*);
            }
            conns.deinit();
        }
        self.inbox.deinit(self.allocator);
        if (self.wake_fd >= 0) sys.close(self.wake_fd);
        for (self.chunks.items) |chunk| {
            for (chunk) |*slot| {
                if (slot.fd >= 0) sys.close(slot.fd);
            }
            self.allocator.destroy(chunk);
        }
        self.chunks.deinit(self.allocator);
        self.free_ids.deinit(self.allocator);
        self.allocator.free(self.ready);
        self.dirty.deinit(self.allocator);
        self.reply_slab.deinit(self.allocator);
        self.reply_segs.deinit(self.allocator);
        for (self.bufs.items) |*maybe_buf| {
            if (maybe_buf.*) |*buf| buf.deinit(self.allocator);
        }
        self.bufs.deinit(self.allocator);
        self.free_bufs.deinit(self.allocator);
        self.allocator.free(self.scratch_in);
        self.allocator.free(self.events);
        sys.close(self.listen_fd);
        sys.close(self.epoll_fd);
    }

    pub fn totalCrashes(self: *EpollServer) u64 {
        return self.crashes.load(.monotonic);
    }

    fn slotPtr(self: *EpollServer, id: u32) *Slot {
        return &self.chunks.items[id / chunk_slots][id % chunk_slots];
    }

    /// A reference is live only if the slot still holds the same
    /// generation and an open fd. Anything else is a stale queue
    /// entry from a previous incarnation of the slot.
    fn validRef(self: *EpollServer, ref: u64) ?u32 {
        const id = refId(ref);
        if (id >= self.slot_count) return null;
        const slot = self.slotPtr(id);
        if (slot.gen != refGen(ref) or slot.fd < 0) return null;
        return id;
    }

    fn pendingOut(self: *EpollServer, slot: *const Slot) usize {
        if (slot.out_idx == no_buf) return 0;
        if (isSlabIdx(slot.out_idx)) {
            const seg = self.reply_segs.items[slot.out_idx & slab_idx_mask];
            return seg.len - slot.out_off;
        }
        const buf = self.bufs.items[slot.out_idx].?;
        return buf.items.len - slot.out_off;
    }

    /// Unsent reply bytes, wherever they live (slab or pooled).
    fn pendingSlice(self: *EpollServer, slot: *const Slot) []const u8 {
        if (slot.out_idx == no_buf) return &.{};
        if (isSlabIdx(slot.out_idx)) {
            const seg = self.reply_segs.items[slot.out_idx & slab_idx_mask];
            return self.reply_slab.items[seg.start + slot.out_off .. seg.start + seg.len];
        }
        const buf = self.bufs.items[slot.out_idx].?;
        return buf.items[slot.out_off..];
    }

    // -- buffer pool -------------------------------------------------------

    /// Obtain a pooled buffer index. Valgrind annotations (no-ops
    /// unless running under valgrind): pooled buffers are marked
    /// undefined on release and defined again on obtain, so a
    /// use-after-recycle read is caught by memcheck instead of
    /// silently reading stale data. Always paired.
    fn obtainBuf(self: *EpollServer) !u32 {
        if (self.free_bufs.pop()) |idx| {
            if (self.bufs.items[idx]) |*buf| {
                std.valgrind.memcheck.makeMemDefined(buf.allocatedSlice());
                self.pooled_bufs -= 1;
                self.pooled_bytes -= buf.capacity;
            } else {
                self.bufs.items[idx] = .empty;
            }
            return idx;
        }
        // Best-effort pre-reserve so releaseBuf's free-list append
        // cannot fail (it degrades to freeing the buffer, never a
        // leak, if it ever does).
        self.free_bufs.ensureTotalCapacity(
            self.allocator,
            self.bufs.items.len + 1,
        ) catch {};
        try self.bufs.append(self.allocator, .empty);
        return @intCast(self.bufs.items.len - 1);
    }

    fn releaseBuf(self: *EpollServer, idx: u32) void {
        const buf = &self.bufs.items[idx].?;
        var pooled = false;
        if (buf.capacity == 0 or buf.capacity > max_pooled_buf_bytes or
            self.pooled_bufs >= max_pooled_bufs or
            self.pooled_bytes + buf.capacity > max_pooled_bytes)
        {
            buf.deinit(self.allocator);
            self.bufs.items[idx] = null;
        } else {
            buf.clearRetainingCapacity();
            std.valgrind.memcheck.makeMemUndefined(buf.allocatedSlice());
            self.pooled_bufs += 1;
            self.pooled_bytes += buf.capacity;
            pooled = true;
        }
        self.free_bufs.append(self.allocator, idx) catch {
            // Cannot track the slot for reuse: free the buffer so
            // nothing leaks; the null slot is simply abandoned.
            if (pooled) {
                const b = &self.bufs.items[idx].?;
                self.pooled_bytes -= b.capacity;
                self.pooled_bufs -= 1;
                b.deinit(self.allocator);
                self.bufs.items[idx] = null;
            }
        };
    }

    /// Move a slab segment's unsent remainder into a pooled out
    /// buffer (partial send, or new replies arriving after other
    /// connections' segments intervened). The slab bytes stay
    /// until sendDirty clears the slab; the segment entry is
    /// orphaned and never referenced again.
    fn spillSlab(self: *EpollServer, id: u32) !void {
        const slot = self.slotPtr(id);
        std.debug.assert(isSlabIdx(slot.out_idx));
        const remaining = self.pendingSlice(slot);
        const idx = try self.obtainBuf();
        const buf = &self.bufs.items[idx].?;
        buf.appendSlice(self.allocator, remaining) catch |err| {
            self.releaseBuf(idx);
            return err;
        };
        slot.out_idx = idx;
        slot.out_off = 0;
    }

    /// ArrayList the next reply for this connection appends to:
    /// the slab tail when the connection has no out buffer yet or
    /// its segment is still the slab tail, otherwise its pooled
    /// buffer (spilling the segment first if it is no longer the
    /// tail, so FIFO order is preserved). Callers must call
    /// finalizeReply after appending so pendingOut sees the new
    /// segment length. The returned pointer is invalidated by
    /// anything that grows the buffer pool; appending to it (the
    /// only thing callers do) does not.
    fn replyTarget(self: *EpollServer, id: u32) !*std.ArrayList(u8) {
        const slot = self.slotPtr(id);
        if (slot.out_idx != no_buf) {
            if (!isSlabIdx(slot.out_idx)) {
                return &self.bufs.items[slot.out_idx].?;
            }
            const seg = self.reply_segs.items[slot.out_idx & slab_idx_mask];
            if (seg.len == 0) {
                // Empty segment (executor appended nothing): drop
                // it and start fresh at the current tail.
                slot.out_idx = no_buf;
                slot.out_off = 0;
            } else if (slot.out_off == 0 and
                seg.start + seg.len == self.reply_slab.items.len)
            {
                return &self.reply_slab;
            } else {
                try self.spillSlab(id);
                return &self.bufs.items[slot.out_idx].?;
            }
        }
        if (self.reply_slab.items.len > std.math.maxInt(u32)) {
            return error.ReplySlabTooLarge;
        }
        try self.reply_segs.append(self.allocator, .{
            .start = @intCast(self.reply_slab.items.len),
            .len = 0,
        });
        slot.out_idx = slab_bit |
            @as(u32, @intCast(self.reply_segs.items.len - 1));
        slot.out_off = 0;
        return &self.reply_slab;
    }

    fn finalizeReply(self: *EpollServer, id: u32) void {
        const slot = self.slotPtr(id);
        if (!isSlabIdx(slot.out_idx)) return;
        const seg = &self.reply_segs.items[slot.out_idx & slab_idx_mask];
        seg.len = @intCast(self.reply_slab.items.len - seg.start);
    }

    /// Append reply bytes via replyTarget. Returns false if the
    /// connection died (OOM); `bytes` must not alias the slab.
    fn appendReplyBytes(self: *EpollServer, id: u32, bytes: []const u8) bool {
        const target = self.replyTarget(id) catch {
            self.markDead(id);
            return false;
        };
        target.appendSlice(self.allocator, bytes) catch {
            self.finalizeReply(id);
            self.markDead(id);
            return false;
        };
        self.finalizeReply(id);
        return true;
    }

    // -- connection lifecycle ----------------------------------------------

    fn allocSlot(self: *EpollServer, fd: sys.fd_t) !u32 {
        const id = if (self.free_ids.pop()) |free_id| free_id else blk: {
            if (self.slot_count / chunk_slots >= self.chunks.items.len) {
                const chunk = try self.allocator.create([chunk_slots]Slot);
                for (chunk) |*slot| slot.* = .{};
                self.chunks.append(self.allocator, chunk) catch |err| {
                    self.allocator.destroy(chunk);
                    return err;
                };
            }
            const new_id = self.slot_count;
            self.slot_count += 1;
            break :blk new_id;
        };
        const slot = self.slotPtr(id);
        slot.gen +%= 1;
        if (slot.gen == 0) slot.gen = 1;
        slot.fd = fd;
        slot.in_off = 0;
        slot.out_off = 0;
        slot.in_idx = no_buf;
        slot.out_idx = no_buf;
        slot.flags = .{};
        return id;
    }

    const PushOut = struct { bytes: usize, acct: *PushAcct };

    fn pushOutAdd(self: *EpollServer, ref: u64, acct: *PushAcct, n: usize) void {
        if (self.push_out == null)
            self.push_out = std.AutoHashMap(u64, PushOut).init(self.allocator);
        const gop = self.push_out.?.getOrPut(ref) catch return;
        if (!gop.found_existing) {
            acct.retain();
            gop.value_ptr.* = .{ .bytes = 0, .acct = acct };
        }
        gop.value_ptr.bytes += n;
    }

    /// Bytes left the socket: release that much push accounting
    /// (push bytes are assumed to leave first when replies are
    /// interleaved, so the cap can under-count by the reply
    /// bytes in flight -- bounded, never unbounded).
    fn pushOutSent(self: *EpollServer, ref: u64, sent: usize) void {
        if (sent == 0) return;
        const map = if (self.push_out) |*m| m else return;
        const entry = map.getPtr(ref) orelse return;
        const n = @min(sent, entry.bytes);
        entry.bytes -= n;
        entry.acct.releaseBytes(n);
        if (entry.bytes == 0) {
            const acct = entry.acct;
            _ = map.remove(ref);
            acct.release(self.allocator);
        }
    }

    /// Connection died with push bytes unsent: release them.
    fn pushOutRelease(self: *EpollServer, ref: u64) void {
        const map = if (self.push_out) |*m| m else return;
        if (map.fetchRemove(ref)) |entry| {
            entry.value.acct.releaseBytes(entry.value.bytes);
            entry.value.acct.release(self.allocator);
        }
    }

    /// Queue a pub/sub delivery for this reactor (any thread).
    /// Signals the wake eventfd only on empty->non-empty, so
    /// a fan-out burst costs one write syscall per reactor.
    fn enqueueInbox(self: *EpollServer, msg: InboxMsg) void {
        _ = self.inbox_bytes.fetchAdd(msg.bytes.len, .monotonic);
        self.inbox_mutex.lock();
        const was_empty = self.inbox.items.len == 0;
        self.inbox.append(self.allocator, msg) catch {
            _ = self.inbox_bytes.fetchSub(msg.bytes.len, .monotonic);
            self.inbox_mutex.unlock();
            self.allocator.free(msg.bytes);
            if (!msg.close_conn) {
                if (msg.sub) |sub| sub.acct.releaseBytes(msg.bytes.len);
                if (msg.v2sub) |sub| sub.acct.releaseBytes(msg.bytes.len);
            }
            if (msg.sub) |sub| SubCtx.release(sub);
            if (msg.v2sub) |sub| V2SubCtx.release(sub);
            return;
        };
        self.inbox_mutex.unlock();
        if (was_empty and self.wake_fd >= 0) sys.eventfdSignal(self.wake_fd);
    }

    /// Move queued deliveries into connection out buffers
    /// (reactor thread only). Stale refs (disconnected since
    /// publish) are dropped. Deliveries append after any
    /// replies already queued this round; spec allows
    /// interleaving between replies on a subscribed conn.
    fn drainInbox(self: *EpollServer) void {
        var msgs: std.ArrayList(InboxMsg) = .empty;
        {
            self.inbox_mutex.lock();
            defer self.inbox_mutex.unlock();
            if (self.inbox.items.len == 0) return;
            std.mem.swap(std.ArrayList(InboxMsg), &msgs, &self.inbox);
        }
        defer msgs.deinit(self.allocator);
        for (msgs.items) |msg| {
            _ = self.inbox_bytes.fetchSub(msg.bytes.len, .monotonic);
            const acct: ?*PushAcct = if (msg.v2sub) |sub|
                sub.acct
            else if (msg.sub) |sub|
                sub.acct
            else
                null;
            // v2 pushes queued before an unsubscribe are dropped
            // here (active flag), never delivered after the ack.
            const deliverable = if (msg.v2sub) |sub|
                sub.active.load(.acquire)
            else
                true;
            var transferred = false; // reservation now in push_out
            if (msg.close_conn) {
                // GAP/error first: append behind everything
                // already queued, flush, then close. Later
                // pushes for this conn drop (push_dead).
                if (self.validRef(msg.ref)) |id| {
                    const slot = self.slotPtr(id);
                    if (!slot.flags.push_dead) {
                        slot.flags.push_dead = true;
                        slot.flags.close_after_send = true;
                        if (msg.bytes.len > 0 and
                            self.appendReplyBytes(id, msg.bytes))
                        {
                            self.markDirtyAssumePending(id);
                        } else if (self.pendingOut(slot) == 0) {
                            self.markDead(id);
                        } else {
                            self.markDirty(id);
                        }
                        if (slot.fd >= 0) self.updateInterest(id);
                    }
                }
            } else if (deliverable) {
                if (self.validRef(msg.ref)) |id| {
                    const slot = self.slotPtr(id);
                    if (slot.flags.push_dead) {
                        // Overflow already signalled; drop.
                    } else if (self.pendingOut(slot) + msg.bytes.len >
                        acct.?.srv.pushQueueCap())
                    {
                        // Unsent bound hit at drain (replies +
                        // pushes): GAP/error flushed before
                        // close, same as inbox overflow.
                        acct.?.srv.notePushOverflow();
                        slot.flags.push_dead = true;
                        slot.flags.close_after_send = true;
                        const gap: ?[]u8 = if (msg.v2sub != null)
                            protocol.Server.buildGapFrame(self.allocator, msg.bytes)
                        else
                            self.allocator.dupe(u8, slow_consumer_line) catch null;
                        if (gap) |g| {
                            acct.?.srv.notePushGap();
                            if (self.appendReplyBytes(id, g))
                                self.markDirtyAssumePending(id);
                            self.allocator.free(g);
                        }
                        if (slot.fd >= 0) self.updateInterest(id);
                    } else if (self.appendReplyBytes(id, msg.bytes)) {
                        transferred = true;
                        self.pushOutAdd(msg.ref, acct.?, msg.bytes.len);
                        self.markDirtyAssumePending(id);
                        // Pushes count toward output backpressure:
                        // pause reads until the queue drains.
                        if (self.pendingOut(slot) > read_pause_bytes and
                            !slot.flags.read_paused)
                        {
                            slot.flags.read_paused = true;
                            self.updateInterest(id);
                        }
                    }
                }
            }
            if (!msg.close_conn and !transferred) {
                if (acct) |a| a.releaseBytes(msg.bytes.len);
            }
            if (msg.sub) |sub| SubCtx.release(sub);
            if (msg.v2sub) |sub| V2SubCtx.release(sub);
            self.allocator.free(msg.bytes);
        }
    }

    /// This connection's subscription list head, if any.
    fn subHead(self: *EpollServer, ref: u64) ?*SubCtx {
        if (self.subs) |*subs| return subs.get(ref);
        return null;
    }

    /// SUBSCRIBE for connection `id`: idempotent per channel,
    /// reply `+OK <n>` with this connection's subscription
    /// count after subscribing (spec). Reactor thread only.
    /// Walks only this connection's list, never every
    /// subscriber on the reactor.
    fn subscribeConn(self: *EpollServer, id: u32, channel: []const u8, is_pattern: bool) void {
        const slot = self.slotPtr(id);
        const ref = makeRef(id, slot.gen);
        const channel_hash = blk: {
            var hasher = std.hash.Wyhash.init(@intFromBool(is_pattern));
            hasher.update(channel);
            break :blk hasher.final();
        };
        var count: usize = 0;
        var cur = self.subHead(ref);
        while (cur) |sub| : (cur = sub.next) {
            count += 1;
            if (sub.channel_hash == channel_hash and
                sub.is_pattern == is_pattern and std.mem.eql(u8, sub.channel, channel))
            {
                // Idempotent re-subscribe: reply the total
                // count, so finish the walk first.
                var rest = sub.next;
                while (rest) |r| : (rest = r.next) count += 1;
                self.replyOkCount(id, count);
                return;
            }
        }
        if (count >= max_v1_subscriptions) {
            if (self.appendReplyBytes(id, "-ERR too many subscriptions\n"))
                self.markDirtyAssumePending(id);
            return;
        }
        const sub = self.allocator.create(SubCtx) catch {
            self.markDead(id);
            return;
        };
        const owned_channel = self.allocator.dupe(u8, channel) catch {
            self.allocator.destroy(sub);
            self.markDead(id);
            return;
        };
        const acct = if (self.subHead(ref)) |head| blk: {
            head.acct.retain();
            break :blk head.acct;
        } else PushAcct.create(
            self.allocator,
            protocol.serverFor(self.store),
        ) catch {
            self.allocator.free(owned_channel);
            self.allocator.destroy(sub);
            self.markDead(id);
            return;
        };
        sub.* = .{ .server = self, .ref = ref, .channel = owned_channel, .acct = acct, .is_pattern = is_pattern, .channel_hash = channel_hash };
        const subscribed = if (is_pattern)
            self.store.subscribePattern(channel, sub.subscriber())
        else
            self.store.subscribe(channel, sub.subscriber());
        _ = subscribed catch {
            SubCtx.release(sub);
            self.markDead(id);
            return;
        };
        if (self.subs == null)
            self.subs = std.AutoHashMap(u64, *SubCtx).init(self.allocator);
        const gop = self.subs.?.getOrPut(ref) catch {
            if (is_pattern) {
                _ = self.store.unsubscribePattern(channel, sub.subscriber());
            } else {
                _ = self.store.unsubscribe(channel, sub.subscriber());
            }
            SubCtx.release(sub);
            self.markDead(id);
            return;
        };
        sub.next = if (gop.found_existing) gop.value_ptr.* else null;
        gop.value_ptr.* = sub;
        self.replyOkCount(id, count + 1);
    }

    /// UNSUBSCRIBE/PUNSUBSCRIBE: drop matching subs (all of that
    /// kind when `channel` is null), reply +OK <remaining total>.
    fn unsubscribeSome(self: *EpollServer, id: u32, channel: ?[]const u8, is_pattern: bool) void {
        const slot = self.slotPtr(id);
        const ref = makeRef(id, slot.gen);
        var count: usize = 0;
        if (self.subs) |*subs| {
            if (subs.fetchRemove(ref)) |entry| {
                // Rebuild the kept list in place; reinsert its
                // head only if anything remains.
                var kept_head: ?*SubCtx = null;
                var kept_tail: ?*SubCtx = null;
                var cur: ?*SubCtx = entry.value;
                while (cur) |sub| {
                    const next = sub.next;
                    const match = sub.is_pattern == is_pattern and
                        (channel == null or std.mem.eql(u8, sub.channel, channel.?));
                    if (match) {
                        if (sub.is_pattern) {
                            _ = self.store.unsubscribePattern(sub.channel, sub.subscriber());
                        } else {
                            _ = self.store.unsubscribe(sub.channel, sub.subscriber());
                        }
                        SubCtx.release(sub);
                    } else {
                        count += 1;
                        sub.next = null;
                        if (kept_tail) |tail| {
                            tail.next = sub;
                        } else {
                            kept_head = sub;
                        }
                        kept_tail = sub;
                    }
                    cur = next;
                }
                if (kept_head) |head| {
                    // Capacity cannot shrink on fetchRemove, so
                    // reinserting the same key cannot allocate.
                    subs.putAssumeCapacity(ref, head);
                }
            }
        }
        self.replyOkCount(id, count);
    }

    fn replyOkCount(self: *EpollServer, id: u32, count: usize) void {
        var buf: [32]u8 = undefined;
        const text = std.fmt.bufPrint(&buf, "+OK {d}\n", .{count}) catch unreachable;
        if (self.appendReplyBytes(id, text)) self.markDirtyAssumePending(id);
    }

    /// Drop every subscription held by connection `id`
    /// (disconnect). Broker unsubscribe first (no new publish
    /// snapshots), then release the registry reference;
    /// in-flight deliveries hold their own references.
    fn unsubscribeConn(self: *EpollServer, id: u32, gen: u32) void {
        const ref = makeRef(id, gen);
        if (self.subs) |*subs| {
            if (subs.fetchRemove(ref)) |entry| {
                var cur: ?*SubCtx = entry.value;
                while (cur) |sub| {
                    cur = sub.next;
                    if (sub.is_pattern) {
                        _ = self.store.unsubscribePattern(sub.channel, sub.subscriber());
                    } else {
                        _ = self.store.unsubscribe(sub.channel, sub.subscriber());
                    }
                    SubCtx.release(sub);
                }
            }
        }
    }

    fn markDead(self: *EpollServer, id: u32) void {
        const slot = self.slotPtr(id);
        if (slot.fd < 0) return;
        self.pushOutRelease(makeRef(id, slot.gen));
        self.unsubscribeConn(id, slot.gen);
        if (slot.flags.v2_mode) self.dropV2Conn(id, slot.gen);
        // Zero-interest connections are already CTL_DELeted (see
        // updateInterest); only registered fds need the syscall.
        if (slot.flags.interest_read or slot.flags.interest_write) {
            sys.epollCtl(self.epoll_fd, sys.EPOLL.CTL_DEL, slot.fd, null) catch {};
        }
        sys.close(slot.fd);
        slot.fd = -1;
        if (slot.in_idx != no_buf) {
            self.releaseBuf(slot.in_idx);
            slot.in_idx = no_buf;
        }
        if (slot.out_idx != no_buf and !isSlabIdx(slot.out_idx)) {
            self.releaseBuf(slot.out_idx);
        }
        slot.out_idx = no_buf;
        slot.in_off = 0;
        slot.out_off = 0;
        slot.flags = .{};
        // OOM here only loses slot reuse (the chunk is freed at
        // deinit); queued references to this slot are already
        // invalidated by fd < 0 and the next generation bump.
        self.free_ids.append(self.allocator, id) catch {};
        // A closed socket may have freed the fd accept was waiting
        // for (EMFILE pause).
        if (self.accepts_paused) self.resumeAccepts();
    }

    fn pauseAccepts(self: *EpollServer) void {
        if (self.accepts_paused) return;
        self.accepts_paused = true;
        var event = sys.EpollEvent{
            .events = 0,
            .data = .{ .ptr = listen_ref },
        };
        sys.epollCtl(self.epoll_fd, sys.EPOLL.CTL_MOD, self.listen_fd, &event) catch {};
        std.debug.print("epoll: accept paused (fd quota); resuming on close\n", .{});
    }

    fn resumeAccepts(self: *EpollServer) void {
        self.accepts_paused = false;
        self.listen_pending = true;
        var event = sys.EpollEvent{
            .events = sys.EPOLL.IN,
            .data = .{ .ptr = listen_ref },
        };
        sys.epollCtl(self.epoll_fd, sys.EPOLL.CTL_MOD, self.listen_fd, &event) catch {
            self.accepts_paused = true;
        };
    }

    fn acceptReady(self: *EpollServer) void {
        var accepted: usize = 0;
        while (accepted < self.accept_budget) : (accepted += 1) {
            const fd = sys.accept4(
                self.listen_fd,
                posix.SOCK.NONBLOCK | posix.SOCK.CLOEXEC,
            ) catch |err| {
                if (err == error.WouldBlock) {
                    self.listen_pending = false;
                    return;
                }
                if (err == error.Interrupted or
                    err == error.ConnectionAborted)
                {
                    // Transient: a queued connection was reset
                    // before accept, or a signal landed. Keep
                    // draining the backlog instead of abandoning
                    // it until the next listen event; the accept
                    // budget bounds this loop.
                    continue;
                }
                if (err == error.ProcessFdQuotaExceeded or
                    err == error.SystemFdQuotaExceeded)
                {
                    // Level-triggered listen socket would wake
                    // epoll_wait every iteration and spin at 100%
                    // CPU printing errors. Pause until a close.
                    self.pauseAccepts();
                    return;
                }
                std.debug.print("epoll: accept failed: {}\n", .{err});
                return;
            };
            if (self.max_connections > 0 and
                self.slot_count - self.free_ids.items.len >= self.max_connections)
            {
                // At cap: accept-and-close (draining the backlog
                // so it cannot spin epoll or starve other
                // reactors' share), counted, never queued.
                self.conns_rejected += 1;
                sys.close(fd);
                continue;
            }
            const id = self.allocSlot(fd) catch {
                sys.close(fd);
                return;
            };
            const slot = self.slotPtr(id);
            var event = sys.EpollEvent{
                .events = sys.EPOLL.IN | sys.EPOLL.RDHUP,
                .data = .{ .ptr = makeRef(id, slot.gen) },
            };
            sys.epollCtl(self.epoll_fd, sys.EPOLL.CTL_ADD, fd, &event) catch {
                self.markDead(id);
                continue;
            };
            slot.flags.interest_read = true;
        }
        // Budget exhausted with the backlog possibly non-empty:
        // listen_pending stays true so the next round accepts
        // again without waiting for a fresh listen event.
        self.listen_pending = true;
    }

    // -- queues --------------------------------------------------------------

    fn queueReady(self: *EpollServer, id: u32) void {
        const slot = self.slotPtr(id);
        if (slot.fd < 0 or slot.flags.queued) return;
        if (self.ready_tail - self.ready_head == self.ready.len) {
            // Grow the ring (power of two), linearizing entries.
            const new_ring = self.allocator.alloc(u64, self.ready.len * 2) catch {
                self.markDead(id);
                return;
            };
            const mask = self.ready.len - 1;
            var i: usize = 0;
            while (self.ready_head + i < self.ready_tail) : (i += 1) {
                new_ring[i] = self.ready[(self.ready_head + i) & mask];
            }
            self.allocator.free(self.ready);
            self.ready = new_ring;
            self.ready_tail = i;
            self.ready_head = 0;
        }
        slot.flags.queued = true;
        self.ready[self.ready_tail & (self.ready.len - 1)] = makeRef(id, slot.gen);
        self.ready_tail += 1;
    }

    fn markDirty(self: *EpollServer, id: u32) void {
        const slot = self.slotPtr(id);
        if (slot.fd < 0 or slot.flags.dirty or self.pendingOut(slot) == 0) return;
        slot.flags.dirty = true;
        self.dirty.append(self.allocator, makeRef(id, slot.gen)) catch {
            slot.flags.dirty = false;
            self.markDead(id);
        };
    }

    /// markDirty for callers that just appended a reply (execLine):
    /// pendingOut is known non-zero (or, for an empty executor
    /// reply, sendDirty's drained path handles the zero case
    /// identically), so skip the segment lookup per command.
    fn markDirtyAssumePending(self: *EpollServer, id: u32) void {
        const slot = self.slotPtr(id);
        if (slot.fd < 0 or slot.flags.dirty) return;
        slot.flags.dirty = true;
        self.dirty.append(self.allocator, makeRef(id, slot.gen)) catch {
            slot.flags.dirty = false;
            self.markDead(id);
        };
    }

    fn updateInterest(self: *EpollServer, id: u32) void {
        const slot = self.slotPtr(id);
        if (slot.fd < 0) return;
        // RDHUP is registered only while we are actually reading.
        // With reads paused or closing, a half-closed peer would
        // otherwise wake epoll_wait every loop and spin the CPU.
        const want_read = !slot.flags.read_paused and
            !slot.flags.close_after_send and !slot.flags.peer_eof;
        const want_write = self.pendingOut(slot) > 0;
        if (want_read == slot.flags.interest_read and
            want_write == slot.flags.interest_write) return;
        if (!want_read and !want_write) {
            // No interest left (peer_eof / close_after_send with
            // nothing unsent): remove the fd from epoll instead
            // of MODing it to a zero mask. EPOLLHUP/ERR are
            // reported regardless of mask, so a zero-mask
            // registration of a HUPped peer re-wakes epoll_wait
            // every iteration and spins at 100% CPU.
            // Deregistered, the connection simply waits: reply
            // arrival re-adds OUT via sendDirty, and
            // level-triggered HUP/RDHUP/IN state is reported
            // afresh on re-ADD, so no EOF is lost.
            // Half-close flushing is unaffected: pending replies
            // keep want_write set, so that path never deregisters
            // until the flush drains.
            sys.epollCtl(self.epoll_fd, sys.EPOLL.CTL_DEL, slot.fd, null) catch {
                self.markDead(id);
                return;
            };
            slot.flags.interest_read = false;
            slot.flags.interest_write = false;
            return;
        }
        var events: u32 = 0;
        if (want_read) events |= sys.EPOLL.IN | sys.EPOLL.RDHUP;
        if (want_write) events |= sys.EPOLL.OUT;
        var event = sys.EpollEvent{
            .events = events,
            .data = .{ .ptr = makeRef(id, slot.gen) },
        };
        // Both interest bits clear means deregistered (above):
        // re-register with ADD, not MOD.
        const op: u32 = if (!slot.flags.interest_read and
            !slot.flags.interest_write)
            sys.EPOLL.CTL_ADD
        else
            sys.EPOLL.CTL_MOD;
        sys.epollCtl(self.epoll_fd, op, slot.fd, &event) catch {
            self.markDead(id);
            return;
        };
        slot.flags.interest_read = want_read;
        slot.flags.interest_write = want_write;
    }

    // -- request processing --------------------------------------------------

    const ExecOutcome = enum { ok, quit, dead };

    /// Execute one line, appending the reply to the slot's out
    /// buffer. The line slice must not alias the out buffer (it
    /// points into scratch or the in buffer).
    fn execLine(self: *EpollServer, id: u32, line: []const u8) ExecOutcome {
        const slot = self.slotPtr(id);
        // `HELLO 2` upgrade to protocol v2 (spec 6 path 1).
        if (self.tryHelloUpgrade(id, line))
            return if (slot.fd < 0) .dead else .ok;
        // SUBSCRIBE is connection state owned by this reactor
        // (delivery queues, disconnect cleanup), so it is
        // intercepted here for BOTH raw and VM execution —
        // the guest never sees it. Cheap gate first: only a
        // line whose first token could be SUBSCRIBE pays the
        // full parse.
        {
            var start: usize = 0;
            while (start < line.len and line[start] == ' ') : (start += 1) {}
            const rest = line[start..];
            const sub_kind: ?Store.CommandKind = blk: {
                if (rest.len == 0) break :blk null;
                const verb: []const u8 = switch (rest[0]) {
                    'S' => "SUBSCRIBE",
                    'P' => if (std.mem.startsWith(u8, rest, "PSUBSCRIBE"))
                        "PSUBSCRIBE"
                    else if (std.mem.startsWith(u8, rest, "PUNSUBSCRIBE"))
                        "PUNSUBSCRIBE"
                    else
                        break :blk null,
                    'U' => "UNSUBSCRIBE",
                    else => break :blk null,
                };
                if (!std.mem.startsWith(u8, rest, verb)) break :blk null;
                const after = rest[verb.len..];
                if (after.len != 0 and after[0] != ' ' and
                    !(after.len == 1 and after[0] == '\r')) break :blk null;
                break :blk if (std.mem.eql(u8, verb, "SUBSCRIBE"))
                    .subscribe
                else if (std.mem.eql(u8, verb, "PSUBSCRIBE"))
                    .psubscribe
                else if (std.mem.eql(u8, verb, "UNSUBSCRIBE"))
                    .unsubscribe
                else
                    .punsubscribe;
            };
            if (sub_kind) |kind| {
                const parsed = Store.parseCommand(line);
                if (!parsed.args_valid) {
                    var buf: [80]u8 = undefined;
                    const text = std.fmt.bufPrint(&buf, "-ERR wrong number of arguments for {s}\n", .{kind.wireName()}) catch unreachable;
                    if (self.appendReplyBytes(id, text))
                        self.markDirtyAssumePending(id);
                    return .ok;
                }
                const is_pattern = kind == .psubscribe or kind == .punsubscribe;
                if (kind == .subscribe or kind == .psubscribe) {
                    const channel = parsed.tokens[1];
                    if (!Store.validToken(channel)) {
                        if (self.appendReplyBytes(id, "-ERR key must be printable ASCII, 1-256 bytes\n"))
                            self.markDirtyAssumePending(id);
                        return .ok;
                    }
                    if (is_pattern and !pubsub_mod.validPattern(channel)) {
                        if (self.appendReplyBytes(id, "-ERR invalid pattern\n"))
                            self.markDirtyAssumePending(id);
                        return .ok;
                    }
                    self.subscribeConn(id, channel, is_pattern);
                } else {
                    const channel: ?[]const u8 = if (parsed.count >= 2) parsed.tokens[1] else null;
                    self.unsubscribeSome(id, channel, is_pattern);
                }
                return if (slot.fd < 0) .dead else .ok;
            }
        }
        if (self.executor) |executor| {
            // External executor (VM Zig): same durability
            // contract as raw — replies are held until the WAL
            // flush barrier in the run loop. The executor may
            // write through host imports, so every executor line
            // counts as a WAL write for the barrier.
            self.round_durability = @max(self.round_durability, 2);
            self.store.noteBarrierRequired();
            const out_buf = self.replyTarget(id) catch {
                self.markDead(id);
                return .dead;
            };
            const outcome = executor.execute(id, line, out_buf) catch {
                out_buf.appendSlice(self.allocator, "-ERR internal error\n") catch {
                    self.finalizeReply(id);
                    self.markDead(id);
                    return .dead;
                };
                self.finalizeReply(id);
                self.markDirtyAssumePending(id);
                return .ok;
            };
            self.finalizeReply(id);
            if (outcome == .crashed) {
                _ = self.crashes.fetchAdd(1, .monotonic);
                std.debug.print(
                    "epoll: executor actor crashed (fd {d}); restarted by executor, server continues\n",
                    .{slot.fd},
                );
                self.markDead(id);
                return .dead;
            }
            self.markDirtyAssumePending(id);
            return if (outcome == .quit) .quit else .ok;
        }
        // Parse once: routing and execution share the tokenize,
        // and the owner hash computed here is passed as the shard
        // hint so execution does not hash the key again.
        const parsed = Store.parseCommand(line);
        // Always pass the hint (single-core too): parseCommand
        // already hashed the key, and executeParsed would
        // otherwise hash it again in shardFor.
        const shard_hint: ?usize = if (parsed.args_valid and parsed.key != null)
            self.store.ownerIndexHash(parsed.key_hash)
        else
            null;
        if (parsed.args_valid) switch (parsed.kind) {
            .set, .del, .incr, .incrby, .decr, .addset, .delset, .expire, .hset, .hdel, .hincrby => self.round_durability = @max(self.round_durability, 2),
            else => {},
        };
        // Pass 5: every command executes directly on this reactor
        // under its shard mutex, reads and writes alike — no
        // SPSC/eventfd hop to the owner reactor, no reparse there.
        // Correctness: (a) per-connection FIFO — this reactor is
        // the only thread that ever processes this connection, and
        // it executes commands strictly in wire order, appending
        // each reply before parsing the next line, so no later
        // command can overtake an earlier one; (b) per-key
        // linearizability —
        // every shard operation (kv.zig setShard/delShard/
        // incrShard/addSetFastShard/getIntoShard/hasSetShard)
        // holds the shard mutex across its whole read-modify-write;
        // (c) WAL order = apply order — the shard mutex is held
        // across WAL append AND in-memory commit inside those
        // functions, and there is no per-reactor WAL staging
        // anywhere (pass-3 objection answered: nothing staged can
        // be overtaken; the single mutex-ordered pending stream
        // in wal.zig is appended only under shard locks, gossip
        // applyReplicated included). Replies still wait for
        // processReady's flushWalForReplies barrier before
        // sendDirty, exactly as before. Accepted cost: a hot
        // shard's mutex can bounce between reactors and block this
        // reactor briefly; measured by CI, not assumed.
        const out_buf = self.replyTarget(id) catch {
            self.markDead(id);
            return .dead;
        };
        const result = self.store.executeParsed(parsed, out_buf, shard_hint) catch |err| {
            self.finalizeReply(id);
            if (err == error.ActorCrashed) {
                _ = self.crashes.fetchAdd(1, .monotonic);
                std.debug.print(
                    "epoll: connection actor crashed (fd {d}); server continues\n",
                    .{slot.fd},
                );
                self.markDead(id);
                return .dead;
            }
            out_buf.appendSlice(self.allocator, "-ERR internal error\n") catch {
                self.finalizeReply(id);
                self.markDead(id);
                return .dead;
            };
            self.finalizeReply(id);
            self.markDirtyAssumePending(id);
            return .ok;
        };
        self.finalizeReply(id);
        self.markDirtyAssumePending(id);
        return if (result == .quit) .quit else .ok;
    }

    fn lineTooLong(self: *EpollServer, id: u32) void {
        const slot = self.slotPtr(id);
        if (!self.appendReplyBytes(id, "-ERR line too long\n")) return;
        if (slot.in_idx != no_buf) {
            self.releaseBuf(slot.in_idx);
            slot.in_idx = no_buf;
            slot.in_off = 0;
        }
        slot.flags.close_after_send = true;
        self.markDirty(id);
    }

    /// Peer sent EOF (recv 0 / HUP). Pending replies are still
    /// flushed before closing — a client that shutdown(WR) after
    /// its request expects the answer. Interest drops to OUT-only
    /// so the half-close cannot spin the loop.
    fn peerEof(self: *EpollServer, id: u32) void {
        const slot = self.slotPtr(id);
        slot.flags.peer_eof = true;
        if (self.pendingOut(slot) > 0) {
            slot.flags.close_after_send = true;
            self.markDirty(id);
            self.updateInterest(id);
        } else {
            self.markDead(id);
        }
    }

    // -- protocol v2 -------------------------------------------------------

    /// Get or create the v2 state for connection `id`.
    fn v2State(self: *EpollServer, id: u32) !*V2ConnState {
        const slot = self.slotPtr(id);
        const ref = makeRef(id, slot.gen);
        if (self.v2_conns == null)
            self.v2_conns = std.AutoHashMap(u64, *V2ConnState).init(self.allocator);
        if (self.v2_conns.?.get(ref)) |state| return state;
        const state = try self.allocator.create(V2ConnState);
        errdefer self.allocator.destroy(state);
        const acct = try PushAcct.create(
            self.allocator,
            protocol.serverFor(self.store),
        );
        errdefer acct.release(self.allocator);
        state.* = .{ .server = self, .ref = ref, .conn = undefined, .acct = acct };
        state.conn = try protocol.Conn.initWithShard(
            self.allocator,
            protocol.serverFor(self.store),
            false,
            .{ .ctx = state, .create_fn = V2ConnState.createSink },
            self.worker_id,
        );
        errdefer state.conn.deinit();
        try self.v2_conns.?.put(ref, state);
        return state;
    }

    fn dropV2Conn(self: *EpollServer, id: u32, gen: u32) void {
        if (self.v2_conns) |*conns| {
            if (conns.fetchRemove(makeRef(id, gen))) |entry| {
                entry.value.conn.deinit();
                entry.value.acct.release(self.allocator);
                self.allocator.destroy(entry.value);
            }
        }
    }

    fn hasV1Subs(self: *EpollServer, id: u32) bool {
        const ref = makeRef(id, self.slotPtr(id).gen);
        return self.subHead(ref) != null;
    }

    /// `HELLO 2` text upgrade (spec 6 path 1). Returns false if
    /// the line is not an upgrade request. On success the slot
    /// is in v2 mode and the HELLO reply frame is queued; bytes
    /// after the line are v2 frames (processConn re-dispatches).
    fn tryHelloUpgrade(self: *EpollServer, id: u32, line: []const u8) bool {
        if (self.executor != null) return false; // VM mode: v1 only
        const trimmed = std.mem.trim(u8, line, " \r");
        if (!std.mem.eql(u8, trimmed, "HELLO 2")) return false;
        const slot = self.slotPtr(id);
        if (self.hasV1Subs(id)) {
            if (self.appendReplyBytes(id, "-ERR cannot upgrade with active subscriptions\n"))
                self.markDirtyAssumePending(id);
            return true;
        }
        const state = self.v2State(id) catch {
            self.markDead(id);
            return true;
        };
        const out_buf = self.replyTarget(id) catch {
            self.markDead(id);
            return true;
        };
        state.conn.helloTextUpgrade(out_buf) catch {
            self.finalizeReply(id);
            self.markDead(id);
            return true;
        };
        self.finalizeReply(id);
        slot.flags.v2_mode = true;
        slot.flags.decided = true;
        self.markDirtyAssumePending(id);
        return true;
    }

    /// v2 connection processing: feed complete frames zero-copy
    /// from the in buffer (or scratch via the stash path),
    /// bounded by the same per-connection round cap as v1.
    /// Incomplete tail frames stay buffered; the buffer is
    /// capped at one max frame + header, so a peer that never
    /// completes a frame cannot pin unbounded memory.
    /// Output backpressure gate, checked before executing or
    /// receiving more: once unsent replies pass the pause
    /// threshold, reads stop (and buffered frames wait) until
    /// sendDirty drains below the resume threshold and
    /// requeues the connection. Without the in-visit check a
    /// pipelining client could grow the reply slab far past
    /// the threshold inside one round.
    fn outputFull(self: *EpollServer, id: u32) bool {
        const slot = self.slotPtr(id);
        if (self.pendingOut(slot) <= read_pause_bytes) return false;
        if (!slot.flags.read_paused) {
            slot.flags.read_paused = true;
            self.updateInterest(id);
        }
        return true;
    }

    fn processConnV2(self: *EpollServer, id: u32, command_cap: usize) usize {
        var commands: usize = 0;
        var may_recv = true;
        while (commands < command_cap) {
            const slot = self.slotPtr(id);
            if (slot.fd < 0 or slot.flags.close_after_send or
                slot.flags.peer_eof) break;
            if (self.outputFull(id)) break;
            if (slot.in_idx != no_buf) {
                const in_buf = &self.bufs.items[slot.in_idx].?;
                const buffered = in_buf.items[slot.in_off..];
                if (buffered.len >= 8) {
                    const body_len = std.mem.readInt(u32, buffered[4..8], .little);
                    const has_id = buffered[1] & protocol.flag_has_id != 0;
                    const frame_len = 8 + @as(usize, if (has_id) 4 else 0) + body_len;
                    if (body_len <= protocol.max_frame_body and
                        buffered.len >= frame_len)
                    {
                        const state = self.v2State(id) catch {
                            self.markDead(id);
                            return commands;
                        };
                        const out_buf = self.replyTarget(id) catch {
                            self.markDead(id);
                            return commands;
                        };
                        const result = state.conn.feedLimited(
                            buffered,
                            out_buf,
                            sys.milliNow(),
                            @min(command_cap - commands, 256),
                        ) catch {
                            self.finalizeReply(id);
                            self.markDead(id);
                            return commands;
                        };
                        self.finalizeReply(id);
                        self.round_durability = @max(self.round_durability, result.required_durability);
                        commands += result.frames;
                        if (result.frames > 0) self.markDirtyAssumePending(id);
                        // Advance consumption (re-fetch: feed may
                        // have grown the pool via subscriptions).
                        const in_buf2 = &self.bufs.items[slot.in_idx].?;
                        slot.in_off += @intCast(result.consumed);
                        if (slot.in_off == in_buf2.items.len) {
                            self.releaseBuf(slot.in_idx);
                            slot.in_idx = no_buf;
                            slot.in_off = 0;
                        } else if (slot.in_off >= 65536) {
                            const rest = in_buf2.items[slot.in_off..];
                            std.mem.copyForwards(u8, in_buf2.items[0..rest.len], rest);
                            in_buf2.shrinkRetainingCapacity(rest.len);
                            slot.in_off = 0;
                        }
                        if (result.close_after_send) {
                            slot.flags.close_after_send = true;
                            self.markDirty(id);
                            break;
                        }
                        if (result.consumed == 0) break; // cannot happen: frame complete
                        continue;
                    }
                    if (body_len > protocol.max_frame_body or
                        (buffered[0] == @backingInt(protocol.Op.hello) and
                            body_len > protocol.max_hello_body))
                    {
                        // Oversized frame/HELLO header: feed produces
                        // the structured error + close without
                        // waiting for the (never acceptable) body.
                        const state = self.v2State(id) catch {
                            self.markDead(id);
                            return commands;
                        };
                        const out_buf = self.replyTarget(id) catch {
                            self.markDead(id);
                            return commands;
                        };
                        _ = state.conn.feed(buffered, out_buf, sys.milliNow()) catch {};
                        self.finalizeReply(id);
                        slot.flags.close_after_send = true;
                        self.markDirty(id);
                        break;
                    }
                }
                if (buffered.len > protocol.max_frame_body + 12) {
                    self.markDead(id);
                    return commands;
                }
                if (slot.flags.read_paused or !may_recv) break;
                // Grow toward the announced frame size so a 1 MiB
                // value does not take 256 small recvs.
                var want: usize = 16384;
                if (buffered.len >= 8) {
                    const body_len = std.mem.readInt(u32, buffered[4..8], .little);
                    if (body_len <= protocol.max_frame_body)
                        want = @min(body_len + 12 -| buffered.len, 1024 * 1024);
                    if (want == 0) want = 16384;
                }
                in_buf.ensureUnusedCapacity(self.allocator, want) catch {
                    self.markDead(id);
                    return commands;
                };
                const spare = in_buf.allocatedSlice()[in_buf.items.len..];
                const n = sys.recv(slot.fd, spare, 0) catch |err| {
                    if (err == error.WouldBlock or err == error.Interrupted) break;
                    self.markDead(id);
                    return commands;
                };
                if (n == 0) {
                    self.peerEof(id);
                    break;
                }
                in_buf.items.len += n;
                may_recv = n == spare.len;
                continue;
            }
            // No buffered bytes: recv into the shared scratch
            // and feed complete frames zero-copy in place (the
            // v1 path's shape); only an incomplete tail or
            // budget-exhausted leftover is stashed in a pooled
            // buffer. The old path copied every recv into a
            // pooled buffer before executing anything.
            if (slot.flags.read_paused or !may_recv) break;
            const n = sys.recv(slot.fd, self.scratch_in, 0) catch |err| {
                if (err == error.WouldBlock or err == error.Interrupted) break;
                self.markDead(id);
                return commands;
            };
            if (n == 0) {
                self.peerEof(id);
                break;
            }
            may_recv = n == self.scratch_in.len;
            const state = self.v2State(id) catch {
                self.markDead(id);
                return commands;
            };
            const out_buf = self.replyTarget(id) catch {
                self.markDead(id);
                return commands;
            };
            const result = state.conn.feedLimited(
                self.scratch_in[0..n],
                out_buf,
                sys.milliNow(),
                @min(command_cap - commands, 256),
            ) catch {
                self.finalizeReply(id);
                self.markDead(id);
                return commands;
            };
            self.finalizeReply(id);
            self.round_durability = @max(self.round_durability, result.required_durability);
            commands += result.frames;
            if (result.frames > 0) self.markDirtyAssumePending(id);
            if (result.close_after_send) {
                slot.flags.close_after_send = true;
                self.markDirty(id);
                break;
            }
            const leftover = self.scratch_in[result.consumed..n];
            if (leftover.len > 0) {
                const idx = self.obtainBuf() catch {
                    self.markDead(id);
                    return commands;
                };
                const buf = &self.bufs.items[idx].?;
                buf.appendSlice(self.allocator, leftover) catch {
                    self.releaseBuf(idx);
                    self.markDead(id);
                    return commands;
                };
                slot.in_idx = idx;
                slot.in_off = 0;
                // Buffered path continues (incomplete frame:
                // recv more into the buffer; complete leftover
                // after a budget stop: fairness requeue).
                if (commands >= command_cap) break;
                continue;
            }
            if (!may_recv) break;
        }
        const slot = self.slotPtr(id);
        if (slot.fd >= 0 and slot.flags.close_after_send and
            self.pendingOut(slot) == 0)
        {
            self.markDead(id);
        } else if (slot.fd >= 0 and
            self.pendingOut(slot) > read_pause_bytes and
            !slot.flags.read_paused)
        {
            slot.flags.read_paused = true;
            self.updateInterest(id);
        }
        return commands;
    }

    /// Process at most `command_cap` commands for one connection
    /// (the per-connection fairness cap, further bounded by the
    /// round budget processReady has left). Returns the number
    /// of commands executed.
    fn processConn(self: *EpollServer, id: u32, command_cap: usize) usize {
        var commands: usize = 0;
        // Level-triggered epoll re-notifies while data remains, so
        // one recv per visit is enough unless it filled the whole
        // buffer (more may already be queued).
        var may_recv = true;
        while (commands < command_cap) {
            const slot = self.slotPtr(id);
            if (slot.fd < 0 or slot.flags.close_after_send or
                slot.flags.peer_eof) break;
            if (self.outputFull(id)) break;
            if (slot.flags.v2_mode) {
                commands += self.processConnV2(id, command_cap - commands);
                break;
            }
            if (slot.in_idx != no_buf) {
                // Buffered path: partial line / leftover pipeline.
                const in_buf = &self.bufs.items[slot.in_idx].?;
                const buffered = in_buf.items[slot.in_off..];
                if (!slot.flags.decided and buffered.len > 0) {
                    // First-byte sniff: v1 lines start printable;
                    // a v2 HELLO frame starts 0x00. Anything
                    // non-printable is v2 (its HELLO gate errors
                    // cleanly if it is not a frame at all).
                    slot.flags.decided = true;
                    const b = buffered[0];
                    if (b < 0x20 and b != '\r' and b != '\n' or b > 0x7e)
                        slot.flags.v2_mode = true;
                    continue;
                }
                if (simd_mod.indexOfNewline(buffered)) |nl| {
                    if (nl > max_line_len) {
                        self.lineTooLong(id);
                        break;
                    }
                    const outcome = self.execLine(id, buffered[0..nl]);
                    if (outcome == .dead or slot.fd < 0) return commands;
                    // Re-fetch: execLine may have grown the buffer
                    // pool array, moving the ArrayList structs.
                    const in_buf2 = &self.bufs.items[slot.in_idx].?;
                    // Advance the consumption offset; compact only
                    // when the dead prefix is large or drained.
                    slot.in_off += @intCast(nl + 1);
                    if (slot.in_off == in_buf2.items.len) {
                        self.releaseBuf(slot.in_idx);
                        slot.in_idx = no_buf;
                        slot.in_off = 0;
                    } else if (slot.in_off >= 4096) {
                        const rest = in_buf2.items[slot.in_off..];
                        std.mem.copyForwards(u8, in_buf2.items[0..rest.len], rest);
                        in_buf2.shrinkRetainingCapacity(rest.len);
                        slot.in_off = 0;
                    }
                    commands += 1;
                    if (outcome == .quit) {
                        slot.flags.close_after_send = true;
                        break;
                    }
                    // Push pacing: end the visit so processReady
                    // drains/sends queued deliveries before a
                    // pipelined PUBLISH burst overflows them.
                    if (self.inbox_bytes.load(.monotonic) >= push_flush_bytes)
                        break;
                    continue;
                }
                if (buffered.len > max_line_len) {
                    self.lineTooLong(id);
                    break;
                }
                if (slot.flags.read_paused or !may_recv) break;
                in_buf.ensureUnusedCapacity(self.allocator, 4096) catch {
                    self.markDead(id);
                    return commands;
                };
                const spare = in_buf.allocatedSlice()[in_buf.items.len..];
                const n = sys.recv(slot.fd, spare, 0) catch |err| {
                    if (err == error.WouldBlock or err == error.Interrupted) break;
                    self.markDead(id);
                    return commands;
                };
                if (n == 0) {
                    self.peerEof(id);
                    break;
                }
                in_buf.items.len += n;
                may_recv = n == spare.len;
                continue;
            }

            // Scratch path: no partial line buffered. Recv into the
            // shared scratch and execute complete lines in place.
            if (slot.flags.read_paused or !may_recv) break;
            const n = sys.recv(slot.fd, self.scratch_in, 0) catch |err| {
                if (err == error.WouldBlock or err == error.Interrupted) break;
                self.markDead(id);
                return commands;
            };
            if (n == 0) {
                self.peerEof(id);
                break;
            }
            may_recv = n == self.scratch_in.len;
            var data = self.scratch_in[0..n];
            if (!slot.flags.decided) {
                slot.flags.decided = true;
                const b = data[0];
                if (b < 0x20 and b != '\r' and b != '\n' or b > 0x7e)
                    slot.flags.v2_mode = true;
            }
            var quit = false;
            var yield_visit = false;
            while (commands < command_cap and !slot.flags.v2_mode) {
                if (self.outputFull(id)) break;
                const nl = simd_mod.indexOfNewline(data) orelse break;
                if (nl > max_line_len) {
                    self.lineTooLong(id);
                    return commands;
                }
                const outcome = self.execLine(id, data[0..nl]);
                if (outcome == .dead or slot.fd < 0) return commands;
                data = data[nl + 1 ..];
                commands += 1;
                if (outcome == .quit) {
                    quit = true;
                    break;
                }
                if (self.inbox_bytes.load(.monotonic) >= push_flush_bytes) {
                    yield_visit = true;
                    break;
                }
            }
            if (quit) {
                slot.flags.close_after_send = true;
                break;
            }
            if (data.len > 0) {
                // Partial line or budget-exhausted leftover: stash
                // in a pooled buffer; the buffered path (or the
                // fairness requeue) picks it up from there.
                if (simd_mod.indexOfNewline(data) == null and
                    data.len > max_line_len)
                {
                    self.lineTooLong(id);
                    break;
                }
                const idx = self.obtainBuf() catch {
                    self.markDead(id);
                    return commands;
                };
                const buf = &self.bufs.items[idx].?;
                buf.appendSlice(self.allocator, data) catch {
                    self.releaseBuf(idx);
                    self.markDead(id);
                    return commands;
                };
                slot.in_idx = idx;
                slot.in_off = 0;
                if (slot.flags.v2_mode) self.queueReady(id);
            } else if (slot.flags.v2_mode) {
                // Upgraded with nothing after the HELLO 2 line.
            }
            if (yield_visit) break;
        }

        const slot = self.slotPtr(id);
        if (slot.fd >= 0 and slot.flags.close_after_send and
            self.pendingOut(slot) == 0)
        {
            // Nothing to flush (e.g. an executor quit with an
            // empty reply): close now instead of leaving IN
            // interest on a connection processReady will only
            // skip — that spins on IN/RDHUP/HUP.
            self.markDead(id);
        } else if (slot.fd >= 0 and
            self.pendingOut(slot) > read_pause_bytes and
            !slot.flags.read_paused)
        {
            slot.flags.read_paused = true;
            self.updateInterest(id);
        }
        return commands;
    }

    fn hasBufferedLine(self: *EpollServer, slot: *const Slot) bool {
        if (slot.in_idx == no_buf) return false;
        const buf = self.bufs.items[slot.in_idx].?;
        const buffered = buf.items[slot.in_off..];
        if (slot.flags.v2_mode) {
            if (buffered.len < 8) return false;
            const body_len = std.mem.readInt(u32, buffered[4..8], .little);
            const has_id = buffered[1] & protocol.flag_has_id != 0;
            return buffered.len >= 8 + @as(usize, if (has_id) 4 else 0) + body_len;
        }
        return simd_mod.indexOfNewline(buffered) != null;
    }

    /// Durability barrier for replies produced since the last
    /// one. Runs only when the batch reached L2 (L3 fdatasyncs)
    /// or another reactor/thread's L2/L3 or replicated write
    /// may be visible to these replies (barrierSeq /
    /// externalWalSeq changed). L0/L1-only batches skip it and
    /// ack from memory / the WAL pending buffer; the WAL sync
    /// tick writes those records within ~2 ms. On flush failure
    /// the replies must never send: return the error, the
    /// reactor exits (no false acks).
    fn flushBarrier(self: *EpollServer) !void {
        const external_seq = self.store.externalWalSeq();
        const barrier_seq = self.store.barrierSeq();
        if (self.round_durability >= 2 or
            external_seq != self.seen_external_seq or
            barrier_seq != self.seen_barrier_seq)
        {
            const flush_result = if (self.round_durability >= 3)
                self.store.flushAndSyncWal()
            else
                self.store.flushWalForReplies();
            flush_result catch |err| {
                std.debug.print("wal: flush failed: {}; exiting\n", .{err});
                return err;
            };
            self.seen_external_seq = external_seq;
            self.seen_barrier_seq = barrier_seq;
        } else {
            // Inline-fallback WAL (no sync thread): drive its
            // due flush so L0/L1 records still reach the kernel.
            self.store.syncWalIfDue() catch {};
        }
        self.round_durability = 0;
    }

    fn processReady(self: *EpollServer) !usize {
        var visits: usize = 0;
        var commands: usize = 0;
        var commands_at_flush: usize = 0;
        const round_start_ms: i64 = if (self.round_time_budget_ms > 0)
            sys.milliNow()
        else
            0;
        while (self.ready_head < self.ready_tail and
            visits < self.round_visit_budget and
            commands < self.round_command_budget)
        {
            // Wall-clock round cap (executor mode): checked every
            // 32 visits (clock read amortized), and only after at least one visit so a slow
            // connection can never starve the queue entirely. One
            // visit can overshoot by its per-connection cap; the
            // accept below and in run() then run before the next
            // batch, bounding accept latency to about one round.
            if (visits > 0 and visits % 32 == 0 and self.round_time_budget_ms > 0 and
                sys.milliNow() - round_start_ms >= self.round_time_budget_ms)
            {
                break;
            }
            const ref = self.ready[self.ready_head & (self.ready.len - 1)];
            self.ready_head += 1;
            if (self.ready_head < self.ready_tail) {
                const next_id = refId(
                    self.ready[self.ready_head & (self.ready.len - 1)],
                );
                if (next_id < self.slot_count) {
                    @prefetch(self.slotPtr(next_id), .{
                        .rw = .write,
                        .locality = 3,
                        .cache = .data,
                    });
                }
            }
            // Stale references (slot closed/recycled since queueing)
            // are skipped; the queued flag belongs to the current
            // incarnation and must not be cleared for them.
            const id = self.validRef(ref) orelse continue;
            const slot = self.slotPtr(id);
            slot.flags.queued = false;
            if (slot.flags.close_after_send or slot.flags.peer_eof) continue;
            visits += 1;
            // Adaptive per-connection cap (auto-batching): the
            // fixed 32 cap forced a deep pipeline through
            // ceil(depth/32) visits — each paying replyTarget,
            // v2-state lookup, leftover stash, dirty marking and
            // a ready-queue round trip — even when only a
            // handful of connections were ready and fairness was
            // not at stake. Scale the cap by the ready queue:
            // round budget spread over queued connections,
            // clamped to [32, 1024]. At >=1024 queued the cap is
            // the old 32 (200k-connection fairness unchanged);
            // at <=32 queued a pipeline1000 completes in one
            // visit. Executor (VM) mode keeps the fixed cap:
            // guest commands are far costlier per unit and its
            // round budgets are latency-shaped, not throughput.
            const queue_len = self.ready_tail - self.ready_head + 1;
            const adaptive_cap: usize = if (self.executor != null)
                max_commands_per_conn_round
            else
                std.math.clamp(
                    self.round_command_budget / @max(queue_len, 1),
                    max_commands_per_conn_round,
                    1024,
                );
            const cap = @min(
                adaptive_cap,
                self.round_command_budget - commands,
            );
            commands += self.processConn(id, cap);
            // Fairness: a connection with more complete lines goes
            // to the tail, behind every other ready connection.
            if (slot.fd >= 0 and !slot.flags.close_after_send and
                !slot.flags.peer_eof and !slot.flags.read_paused and
                self.hasBufferedLine(slot))
            {
                self.queueReady(id);
            }
            // Push pacing: drain+send queued deliveries mid-round
            // instead of after up to 32k commands. A pipelined
            // PUBLISH burst otherwise overflows subscriber queues
            // before the first drain, dropping/disconnecting even
            // fast subscribers. Also bounds reply-slab growth on
            // long rounds. Barrier first: no reply sends early.
            // Reply flush quantum: pure request/reply rounds
            // previously sent nothing until all 32k commands
            // executed, so first-served connections waited the
            // whole round (p99 seconds under saturation). Flush
            // every 2048 commands when replies are dirty; cost
            // is extra WAL barriers/send sweeps, measured in CI.
            if (self.inbox_bytes.load(.monotonic) >= push_flush_bytes or
                (commands - commands_at_flush >= 1024 and
                    self.inbox_bytes.load(.monotonic) > 0) or
                (commands - commands_at_flush >= 2048 and
                    self.dirty.items.len > 0))
            {
                try self.flushBarrier();
                self.drainInbox();
                self.sendDirty();
                commands_at_flush = commands;
            }
        }
        if (self.ready_head == self.ready_tail) {
            self.ready_head = 0;
            self.ready_tail = 0;
        } else if (!self.accepts_paused and self.listen_pending) {
            // Batch full with work still queued: accept before
            // the next batch so connect bursts cannot overflow
            // the listen backlog behind a long ready queue.
            self.acceptReady();
        }

        try self.flushBarrier();
        return visits + commands;
    }

    fn sendDirty(self: *EpollServer) void {
        var i: usize = 0;
        while (i < self.dirty.items.len) : (i += 1) {
            // Prefetch the next connection's slot while this one's
            // send syscall runs: dirty order is accept/process
            // order, effectively random across slot chunks.
            if (i + 1 < self.dirty.items.len) {
                const next_id = refId(self.dirty.items[i + 1]);
                if (next_id < self.slot_count) {
                    @prefetch(self.slotPtr(next_id), .{
                        .rw = .write,
                        .locality = 3,
                        .cache = .data,
                    });
                }
            }
            const id = self.validRef(self.dirty.items[i]) orelse continue;
            const slot = self.slotPtr(id);
            slot.flags.dirty = false;

            // Resolve the pending slice once; the send loop then
            // walks it by offset instead of recomputing
            // pendingOut/pendingSlice (segment + slab lookups)
            // per send and again after the loop.
            const data = self.pendingSlice(slot);
            var sent_total: usize = 0;
            while (sent_total < data.len and
                sent_total < max_send_per_conn_round)
            {
                const chunk = data[sent_total..@min(
                    data.len,
                    max_send_per_conn_round,
                )];
                const sent = sys.send(slot.fd, chunk, sys.MSG.NOSIGNAL) catch |err| {
                    if (err == error.WouldBlock or err == error.Interrupted) break;
                    self.markDead(id);
                    break;
                };
                if (sent == 0) break;
                slot.out_off += @intCast(sent);
                sent_total += sent;
            }
            if (slot.fd < 0) continue;
            self.pushOutSent(self.dirty.items[i], sent_total);
            const pending = data.len - sent_total;

            // Fast path: fully drained, still registered read-only,
            // nothing pausing/closing: want_read/want_write already
            // equal the registered interest, so updateInterest
            // would only recompute pendingOut and return. Skip it.
            var interest_stale = true;
            if (pending == 0) {
                slot.out_off = 0;
                if (slot.flags.close_after_send) {
                    self.markDead(id);
                    continue;
                }
                // Drained: return a pooled buffer to the pool so
                // an idle connection retains no heap I/O memory.
                // A drained slab segment needs no release; the
                // slab is cleared below.
                if (slot.out_idx != no_buf and !isSlabIdx(slot.out_idx)) {
                    self.releaseBuf(slot.out_idx);
                }
                slot.out_idx = no_buf;
                if (slot.flags.interest_read and
                    !slot.flags.interest_write and
                    !slot.flags.read_paused and
                    !slot.flags.close_after_send and
                    !slot.flags.peer_eof)
                {
                    interest_stale = false;
                }
            } else if (isSlabIdx(slot.out_idx)) {
                // Partial send / WouldBlock / send cap: only the
                // unsent remainder spills to a pooled buffer, so
                // the slab can be cleared for the next round.
                self.spillSlab(id) catch {
                    self.markDead(id);
                    continue;
                };
            } else if (slot.out_off > 64 * 1024) {
                const out_buf = &self.bufs.items[slot.out_idx].?;
                const rest = out_buf.items[slot.out_off..];
                std.mem.copyForwards(u8, out_buf.items[0..rest.len], rest);
                out_buf.shrinkRetainingCapacity(rest.len);
                slot.out_off = 0;
            }

            if (slot.flags.read_paused and pending < read_resume_bytes) {
                slot.flags.read_paused = false;
                self.queueReady(id);
                interest_stale = true;
            }
            if (interest_stale) self.updateInterest(id);
        }
        self.dirty.clearRetainingCapacity();
        // Every slab segment has been sent, spilled, or orphaned
        // by a dead connection above (see reply_slab invariant):
        // clear for the next round, dropping freak-peak capacity
        // instead of pinning it.
        if (self.reply_slab.capacity > max_slab_retained_bytes) {
            self.reply_slab.deinit(self.allocator);
            self.reply_slab = .empty;
        } else {
            self.reply_slab.clearRetainingCapacity();
        }
        if (self.reply_segs.capacity > max_slab_retained_segs) {
            self.reply_segs.deinit(self.allocator);
            self.reply_segs = .empty;
        } else {
            self.reply_segs.clearRetainingCapacity();
        }
    }

    pub fn run(self: *EpollServer, port: u16) !void {
        if (!self.multi_reactor and self.executor == null) {
            std.debug.print("listening on 0.0.0.0:{d}\n", .{port});
            std.debug.print("net: epoll event-loop path active\n", .{});
        }

        while (true) {
            // No 1 ms WAL-sync wakeups: fdatasync is the WAL
            // background thread's job now.
            const timeout_ms: i32 = if (self.ready_head < self.ready_tail)
                0
            else
                1000;
            const n = try sys.epollWait(self.epoll_fd, self.events, timeout_ms);
            for (self.events[0..n]) |event| {
                if (event.data.ptr == listen_ref) {
                    self.listen_pending = true; // accepted below
                    continue;
                }
                if (event.data.ptr == wake_ref) {
                    sys.eventfdDrain(self.wake_fd);
                    continue; // inbox drained below
                }
                const id = self.validRef(event.data.ptr) orelse continue;
                // ERR first: masking it behind IN|RDHUP left a
                // reset connection spinning the loop forever when
                // reads were blocked/paused (queueReady no-ops).
                if (event.events & sys.EPOLL.ERR != 0) {
                    self.markDead(id);
                    continue;
                }
                if (event.events & sys.EPOLL.OUT != 0) {
                    self.markDirty(id);
                }
                // RDHUP (half-close) vs HUP (peer gone): with
                // IN/RDHUP there may be unread pipelined data
                // before the FIN, so queue the connection and let
                // processConn read it, hit EOF, and flush replies
                // (peerEof) — never shortcut that to a close.
                // HUP with neither means no unread data is
                // indicated: record EOF now. peerEof keeps OUT
                // interest while replies are pending (flush still
                // happens in sendDirty) and updateInterest
                // deregisters the fd when nothing is unsent, so
                // the always-reported HUP cannot spin this loop
                // while read_paused.
                if (event.events & (sys.EPOLL.IN | sys.EPOLL.RDHUP) != 0) {
                    self.queueReady(id);
                } else if (event.events & sys.EPOLL.HUP != 0) {
                    self.peerEof(id);
                }
            }

            // Accept whenever connects may be pending. The listen
            // socket is level-triggered, so a non-empty backlog
            // reports in every epoll batch until drained;
            // listen_pending additionally stays set while
            // acceptReady stops on budget. Gating on it removes
            // the guaranteed-EAGAIN accept4 from rounds with no
            // connects, while a connect burst still accepts every
            // round (pass 4 anti-starvation preserved).
            if (!self.accepts_paused and self.listen_pending) self.acceptReady();

            _ = try self.processReady();
            self.drainInbox();
            self.sendDirty();
            // Reclaim expired keys nobody touches again; one
            // atomic load when no TTLs exist.
            self.store.maybeSweepExpired();
        }
    }
};

pub fn serve(
    allocator: std.mem.Allocator,
    store: *Store,
    port: u16,
    max_connections: usize,
) !void {
    var server = try EpollServer.initOptions(allocator, store, port, .{
        .max_connections = max_connections,
    });
    defer server.deinit();
    try server.run(port);
}

/// Single epoll loop with an external line executor (VM Zig).
/// Store/WAL/gossip are the host's, unchanged. Rounds are capped
/// far below the raw budgets (1024 visits / 1024 commands / ~2 ms,
/// 512 accepts; pass 5 raised 512->1024 to halve WAL-flush/send
/// passes, the ~2 ms wall cap still bounds accept latency):
/// executor commands cost orders of magnitude more than raw ones,
/// and an uncapped round starved acceptReady until the listen
/// backlog overflowed at 100k connections.
pub fn serveWithExecutor(
    allocator: std.mem.Allocator,
    store: *Store,
    port: u16,
    executor: LineExecutor,
) !void {
    var server = try EpollServer.initOptions(allocator, store, port, .{
        .executor = executor,
        .round_visit_budget = 1024,
        .round_command_budget = 1024,
        .round_time_budget_ms = 2,
        .accept_budget = 512,
    });
    defer server.deinit();
    std.debug.print("listening on 0.0.0.0:{d}\n", .{port});
    try server.run(port);
}

/// Multi-core serving: `workers` reactors on SO_REUSEPORT. The
/// store's shard count is decoupled from `workers` (kv.zig
/// guarantees at least 256 shards; no shard is owned by a
/// reactor — commands execute under the key's shard mutex on
/// whichever reactor accepted the connection). Any reactor
/// failure is fatal to the process (the other reactors cannot
/// safely continue), and is reported before exit. Setup failure
/// (including SO_REUSEPORT being unavailable) returns an error
/// before any thread starts, so the caller can fall back to the
/// single-core path.
/// `max_connections` is the process-wide cap (0 = unlimited);
/// each reactor enforces its ceil share.
pub fn serveMulti(
    allocator: std.mem.Allocator,
    store: *Store,
    port: u16,
    workers: usize,
    max_connections: usize,
) !void {
    std.debug.assert(workers > 1);
    std.debug.assert(store.shardCount() >= workers);

    const servers = try allocator.alloc(EpollServer, workers);
    defer allocator.free(servers);
    var initialized: usize = 0;
    defer for (servers[0..initialized]) |*server| server.deinit();
    for (servers, 0..) |*server, i| {
        server.* = try EpollServer.initOptions(allocator, store, port, .{
            .reuse_port = true,
            .multi_reactor = true,
            .worker_id = @intCast(i),
            .max_connections = if (max_connections == 0) 0 else (max_connections + workers - 1) / workers,
        });
        initialized += 1;
    }

    std.debug.print("listening on 0.0.0.0:{d}\n", .{port});
    std.debug.print(
        "net: epoll multi-core path active ({d} workers, SO_REUSEPORT, sharded store)\n",
        .{workers},
    );

    const threads = try allocator.alloc(std.Thread, workers - 1);
    defer allocator.free(threads);
    var spawned: usize = 0;
    for (threads, 1..) |*thread, i| {
        thread.* = std.Thread.spawn(.{}, reactorMain, .{ &servers[i], port }) catch |err| {
            std.debug.print("epoll: cannot spawn reactor {d}: {}; exiting\n", .{ i, err });
            std.process.exit(1);
        };
        spawned += 1;
    }
    reactorMain(&servers[0], port);
    for (threads[0..spawned]) |thread| thread.join();
}

fn reactorMain(server: *EpollServer, port: u16) void {
    server.run(port) catch |err| {
        std.debug.print(
            "epoll: reactor {d} failed: {}; exiting\n",
            .{ server.worker_id, err },
        );
        std.process.exit(1);
    };
}

test "event_loop: slot is 28 bytes" {
    try std.testing.expectEqual(@as(usize, 28), @sizeOf(Slot));
}
