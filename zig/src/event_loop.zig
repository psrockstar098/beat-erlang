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
//! * replies are held until the WAL group-commit buffer has been
//!   written to the kernel (see wal.zig; fdatasync is a background
//!   thread's job, so the loop never waits on it and never needs
//!   1 ms idle wakeups for it);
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
//! accepts), epoll instance, and slot table; the store has one
//! shard per reactor (a key's shard is hash(key) % workers).
//! Since pass 5 every command executes directly on the
//! connection's own reactor under the key's shard mutex, reads
//! and writes alike — there is no SPSC/eventfd hop to an owner
//! reactor and no reparse there. Correctness: (a) per-connection
//! FIFO — only that reactor ever processes the connection, in
//! wire order, appending each reply before parsing the next line,
//! so nothing can overtake and in-flight is always 0 on this
//! path; (b) per-key linearizability — every shard operation
//! holds the shard mutex across its whole read-modify-write;
//! (c) WAL order = apply order — the shard mutex is held across
//! WAL append and in-memory commit, and there is no per-reactor
//! WAL staging anywhere, so nothing staged can be overtaken.
//! Replies still wait for the round's flushWalForReplies barrier
//! before sending, so no reply is ever sent before its mutation
//! is SIGKILL-durable, in either mode. Accepted cost: a hot
//! shard's mutex can bounce between reactors and block a reactor
//! briefly. The old SPSC ring/eventfd dispatch machinery is
//! retained idle (rings shrunk to cap 64, nothing dispatches)
//! for revert/future dispatch. Single-core mode (cluster == null)
//! is the same direct path with one shard.

const std = @import("std");
const posix = std.posix;
const sys = @import("sys.zig");
const kv_mod = @import("kv.zig");
const simd_mod = @import("simd.zig");
const lockfree = @import("lockfree.zig");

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
const max_send_per_conn_round = 64 * 1024;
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
/// Cross-core in-flight window per connection (sequence slots).
const seq_window = 256;
/// Inline request/reply payloads in ring slots; longer lines or
/// replies heap-allocate (wire tokens cap at 256 bytes, so heap
/// use is bounded).
const req_inline_len = 128;
const resp_inline_len = 128;

const Flags = packed struct(u8) {
    close_after_send: bool = false,
    read_paused: bool = false,
    peer_eof: bool = false,
    queued: bool = false,
    dirty: bool = false,
    /// Sequence window full: reads paused until replies drain.
    window_blocked: bool = false,
    /// Registered epoll interest, packed here instead of a u32
    /// event mask: read = IN|RDHUP, write = OUT. Both false means
    /// the fd is NOT registered with epoll at all (CTL_DEL done,
    /// or not yet CTL_ADDed during accept): updateInterest removes
    /// zero-interest connections instead of MODing them to 0,
    /// because EPOLLHUP/ERR fire regardless of the mask and a
    /// HUPped zero-interest registration spins epoll_wait.
    interest_read: bool = false,
    interest_write: bool = false,
};

/// One connection. 32 bytes; chunks of these are allocated once
/// and never moved or copied, so slot ids are stable for the life
/// of the server. `gen` increments on every reuse: a queued
/// reference carrying an old generation is stale and must be
/// skipped. head_seq/in_flight are multi-core sequence state
/// (unused, zero, in single-core mode): replies drain in
/// [head_seq, head_seq + in_flight) order; only out-of-order
/// replies are stored, in the reactor's held-reply map. Storing
/// the window as head + count (count <= seq_window + 1) instead
/// of two u32 sequence numbers, and the epoll interest as two
/// Flags bits instead of a u32 mask, is what brings the slot
/// from 40 to 32 bytes (interest alone would only reach 36).
/// out_idx is a pooled-buffer index, no_buf, or a reply-slab
/// segment index tagged with slab_bit (see reply_slab).
const Slot = struct {
    fd: sys.fd_t = -1,
    gen: u32 = 0,
    in_off: u32 = 0,
    out_off: u32 = 0,
    in_idx: u32 = no_buf,
    out_idx: u32 = no_buf,
    head_seq: u32 = 0,
    flags: Flags = .{},
    in_flight: u16 = 0,
};

comptime {
    if (@sizeOf(Slot) != 32) @compileError("Slot must be 32 bytes");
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

/// One cross-core request: a full protocol line for the owner
/// reactor to execute against its shard.
const Request = struct {
    src: u16 = 0,
    ref: u64 = 0,
    seq: u32 = 0,
    len: u16 = 0,
    heap: ?[]u8 = null,
    buf: [req_inline_len]u8 = undefined,

    fn line(self: *const Request) []const u8 {
        if (self.heap) |h| return h;
        return self.buf[0..self.len];
    }
};

/// One cross-core reply, returned to the connection's reactor.
const Response = struct {
    ref: u64 = 0,
    seq: u32 = 0,
    len: u16 = 0,
    heap: ?[]u8 = null,
    buf: [resp_inline_len]u8 = undefined,

    fn bytes(self: *const Response) []const u8 {
        if (self.heap) |h| return h;
        return self.buf[0..self.len];
    }
};

/// A reply that arrived out of sequence order, held until every
/// earlier reply on its connection has drained. Pooled per
/// reactor; a connection whose replies arrive in order (the
/// common case, and always when one command is in flight) stores
/// nothing at all.
const PendingResp = struct { src: u16, resp: Response };
/// Replies per WAL-flush chunk in drainRequests.
const resp_chunk = 512;

const HeldReply = struct {
    quit: bool = false,
    len: u16 = 0,
    heap: ?[]u8 = null,
    buf: [resp_inline_len]u8 = undefined,
};

/// Shared multi-core wiring: one SPSC ring per ordered reactor
/// pair in each direction, plus a batched eventfd wakeup per
/// reactor. Ring [dst * workers + src] carries requests src->dst;
/// resp ring [src * workers + dst] carries replies dst->src.
/// Each ring has exactly one producer and one consumer thread.
pub const Cluster = struct {
    allocator: std.mem.Allocator,
    workers: usize,
    req_rings: []lockfree.SpscRing(Request),
    resp_rings: []lockfree.SpscRing(Response),
    wake_fds: []sys.fd_t,
    wake_pending: []WakeFlag,

    /// One wake flag per cache line: reactors swap these from
    /// other cores, and packed flags would ping-pong one line.
    pub const WakeFlag = struct {
        value: std.atomic.Value(bool) align(64) = .init(false),
    };

    pub fn init(allocator: std.mem.Allocator, workers: usize) !Cluster {
        const ring_cap: usize = 64; // direct shard execution (pass 5) leaves rings idle; retained small for revert/future dispatch
        const req_rings = try allocator.alloc(lockfree.SpscRing(Request), workers * workers);
        errdefer allocator.free(req_rings);
        var req_done: usize = 0;
        errdefer for (req_rings[0..req_done]) |*r| r.deinit();
        for (req_rings) |*r| {
            r.* = try lockfree.SpscRing(Request).init(allocator, ring_cap);
            req_done += 1;
        }
        const resp_rings = try allocator.alloc(lockfree.SpscRing(Response), workers * workers);
        errdefer allocator.free(resp_rings);
        var resp_done: usize = 0;
        errdefer for (resp_rings[0..resp_done]) |*r| r.deinit();
        for (resp_rings) |*r| {
            r.* = try lockfree.SpscRing(Response).init(allocator, ring_cap);
            resp_done += 1;
        }
        const wake_fds = try allocator.alloc(sys.fd_t, workers);
        errdefer allocator.free(wake_fds);
        var fd_done: usize = 0;
        errdefer for (wake_fds[0..fd_done]) |fd| sys.close(fd);
        for (wake_fds) |*fd| {
            fd.* = try sys.eventfd();
            fd_done += 1;
        }
        const wake_pending = try allocator.alloc(WakeFlag, workers);
        errdefer allocator.free(wake_pending);
        for (wake_pending) |*flag| flag.* = .{};
        return .{
            .allocator = allocator,
            .workers = workers,
            .req_rings = req_rings,
            .resp_rings = resp_rings,
            .wake_fds = wake_fds,
            .wake_pending = wake_pending,
        };
    }

    pub fn deinit(self: *Cluster) void {
        for (self.req_rings) |*r| {
            while (r.tryPop()) |req| if (req.heap) |h| self.allocator.free(h);
            r.deinit();
        }
        self.allocator.free(self.req_rings);
        for (self.resp_rings) |*r| {
            while (r.tryPop()) |resp| if (resp.heap) |h| self.allocator.free(h);
            r.deinit();
        }
        self.allocator.free(self.resp_rings);
        for (self.wake_fds) |fd| sys.close(fd);
        self.allocator.free(self.wake_fds);
        self.allocator.free(self.wake_pending);
    }

    fn reqRing(self: *Cluster, src: usize, dst: usize) *lockfree.SpscRing(Request) {
        return &self.req_rings[dst * self.workers + src];
    }

    fn respRing(self: *Cluster, owner: usize, src: usize) *lockfree.SpscRing(Response) {
        return &self.resp_rings[src * self.workers + owner];
    }

    /// Wake a reactor, batched: only the false->true transition
    /// writes the eventfd. The receiver side (drainIncoming)
    /// exchanges the flag to false, drains the rings, and repeats
    /// while the flag is set again, so a push whose sender lost
    /// the transition race is still seen: its push happens-before
    /// its swap, and either that swap precedes the receiver's
    /// exchange (the drain after the exchange sees the push) or
    /// follows it (the swap sees false, or a peer's swap did, and
    /// the eventfd write wakes the receiver). seq_cst on the flag
    /// keeps that argument airtight; it is one atomic per batch
    /// of dispatches, not per command.
    fn signal(self: *Cluster, dst: usize) void {
        if (!self.wake_pending[dst].value.swap(true, .seq_cst)) {
            sys.eventfdSignal(self.wake_fds[dst]);
        }
    }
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
    /// Multi-core wiring; null in single-core mode.
    cluster: ?*Cluster = null,
    /// Optional external line executor (VM Zig plugs in here).
    /// Null = raw execution against the store. When set, cluster
    /// is always null and every line goes to the executor; the
    /// loop still owns sockets, buffers and the WAL flush barrier.
    executor: ?LineExecutor = null,
    worker_id: u16 = 0,
    /// Out-of-order held replies, keyed by (slot id, seq).
    held: std.ArrayList(HeldReply) = .empty,
    held_free: std.ArrayList(u32) = .empty,
    held_map: std.AutoHashMap(u64, u32) = undefined,
    /// Reusable reply scratch for sequence/remote execution
    /// (pre-reserved so an OOM there cannot drop a reply and
    /// freeze a connection's FIFO head).
    scratch_out: std.ArrayList(u8) = .empty,
    /// Cross-core replies awaiting the WAL flush barrier,
    /// pre-reserved to one chunk for the same reason.
    pending_resps: std.ArrayList(PendingResp) = .empty,
    /// Round-robin start peer for drainRequests (fairness).
    rr_src: usize = 0,
    /// Rings still held work after the last bounded drain.
    cross_core_pending: bool = false,
    /// Coalesced wake signals, flushed per round (or immediately
    /// when a ring fills and we are about to spin).
    req_signal_mask: u32 = 0,
    resp_signal_mask: u32 = 0,
    dispatched_since_signal: usize = 0,

    /// Per-round work budgets. Defaults are the raw path's;
    /// serveWithExecutor overrides them with a much smaller round
    /// so an expensive external executor (VM Zig, ~24 us/command)
    /// cannot starve acceptReady for hundreds of milliseconds.
    /// Generic on purpose: the loop never imports executor code,
    /// and no caller wiring is needed beyond serveWithExecutor.
    round_visit_budget: usize = max_conn_visits_per_round,
    round_command_budget: usize = max_commands_per_round,
    /// Wall-clock round cap in ms; 0 disables (raw path).
    round_time_budget_ms: i64 = 0,
    accept_budget: usize = max_accepts_per_round,

    pub const Options = struct {
        reuse_port: bool = false,
        cluster: ?*Cluster = null,
        worker_id: u16 = 0,
        executor: ?LineExecutor = null,
        round_visit_budget: usize = max_conn_visits_per_round,
        round_command_budget: usize = max_commands_per_round,
        round_time_budget_ms: i64 = 0,
        accept_budget: usize = max_accepts_per_round,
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
        // Pass 6: small SO_RCVBUF/SO_SNDBUF on the listen socket are
        // likewise inherited by every accepted socket (verified on
        // Linux: kernel doubles the value, so 16 KiB here = 32 KiB
        // effective, and setting them disables autotuning). Replies
        // and requests are tiny and pipeline depth is bounded, so
        // autotuned buffers (defaults: 128 KiB rcv / up to 2.5 MiB
        // snd caps) only waste kernel memory and feed tcp_mem
        // pressure at 500k sockets (1M with the client side) on
        // hosts where bench/tune.sh sysctls were not applied. One
        // setsockopt pair at startup, zero per-accept cost. 32 KiB
        // effective still holds a max-size line/reply (8 KiB) plus
        // a full 32-command pipeline of replies without WouldBlock
        // in the common case. Best-effort: failure keeps defaults.
        posix.setsockopt(
            listen_fd,
            posix.SOL.SOCKET,
            posix.SO.RCVBUF,
            &std.mem.toBytes(@as(c_int, 16 * 1024)),
        ) catch {};
        posix.setsockopt(
            listen_fd,
            posix.SOL.SOCKET,
            posix.SO.SNDBUF,
            &std.mem.toBytes(@as(c_int, 16 * 1024)),
        ) catch {};
        const addr = sys.ipv4Any(port);
        try sys.bind(listen_fd, @ptrCast(&addr), @sizeOf(sys.SockaddrIn));
        try sys.listen(listen_fd, 65535);

        const epoll_fd = try sys.epollCreate();
        errdefer sys.close(epoll_fd);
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
        if (opts.cluster) |cluster| {
            var wake_event = sys.EpollEvent{
                .events = sys.EPOLL.IN,
                .data = .{ .ptr = wake_ref },
            };
            try sys.epollCtl(
                epoll_fd,
                sys.EPOLL.CTL_ADD,
                cluster.wake_fds[opts.worker_id],
                &wake_event,
            );
        }

        var reply_slab: std.ArrayList(u8) = .empty;
        errdefer reply_slab.deinit(allocator);
        try reply_slab.ensureTotalCapacity(allocator, 64 * 1024);
        var reply_segs: std.ArrayList(ReplySeg) = .empty;
        errdefer reply_segs.deinit(allocator);
        try reply_segs.ensureTotalCapacity(allocator, 1024);
        var scratch_out: std.ArrayList(u8) = .empty;
        errdefer scratch_out.deinit(allocator);
        var pending_resps: std.ArrayList(PendingResp) = .empty;
        errdefer pending_resps.deinit(allocator);
        if (opts.cluster != null) {
            // Pre-reserve so reply construction in drainRequests /
            // execLocalSeq cannot OOM-drop a reply (which would
            // freeze that connection's sequence head forever).
            try scratch_out.ensureTotalCapacity(allocator, 16 * 1024);
            try pending_resps.ensureTotalCapacity(allocator, resp_chunk);
        }

        return .{
            .reply_slab = reply_slab,
            .reply_segs = reply_segs,
            .scratch_out = scratch_out,
            .pending_resps = pending_resps,
            .round_visit_budget = @max(1, opts.round_visit_budget),
            .round_command_budget = @max(1, opts.round_command_budget),
            .round_time_budget_ms = opts.round_time_budget_ms,
            .accept_budget = @max(1, opts.accept_budget),
            .allocator = allocator,
            .store = store,
            .epoll_fd = epoll_fd,
            .listen_fd = listen_fd,
            .ready = ready,
            .scratch_in = scratch_in,
            .events = events,
            .cluster = opts.cluster,
            .worker_id = opts.worker_id,
            .executor = opts.executor,
            .held_map = std.AutoHashMap(u64, u32).init(allocator),
        };
    }

    pub fn deinit(self: *EpollServer) void {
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
        for (self.held.items) |*reply| {
            if (reply.heap) |h| self.allocator.free(h);
        }
        self.held.deinit(self.allocator);
        self.held_free.deinit(self.allocator);
        self.held_map.deinit();
        self.scratch_out.deinit(self.allocator);
        for (self.pending_resps.items) |item| {
            if (item.resp.heap) |h| self.allocator.free(h);
        }
        self.pending_resps.deinit(self.allocator);
        self.allocator.free(self.scratch_in);
        self.allocator.free(self.events);
        sys.close(self.listen_fd);
        sys.close(self.epoll_fd);
    }

    pub fn totalCrashes(self: *EpollServer) u64 {
        return self.crashes.load(.monotonic);
    }

    /// Queue a wake signal for a peer reactor; flushed at round
    /// end (processReady / drainRequests chunk) or immediately
    /// when a ring fills. One eventfd write per peer per round
    /// instead of one flag swap per dispatched command.
    fn queueReqSignal(self: *EpollServer, dst: usize) void {
        self.req_signal_mask |= @as(u32, 1) << @intCast(dst);
        self.dispatched_since_signal += 1;
        if (self.dispatched_since_signal >= resp_chunk) self.flushSignals();
    }

    fn queueRespSignal(self: *EpollServer, dst: usize) void {
        self.resp_signal_mask |= @as(u32, 1) << @intCast(dst);
    }

    fn flushSignals(self: *EpollServer) void {
        const cluster = self.cluster orelse return;
        var mask = self.req_signal_mask | self.resp_signal_mask;
        self.req_signal_mask = 0;
        self.resp_signal_mask = 0;
        self.dispatched_since_signal = 0;
        while (mask != 0) {
            const dst: usize = @ctz(mask);
            mask &= mask - 1;
            cluster.signal(dst);
        }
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

    // -- multi-core sequence replies -------------------------------------
    //
    // A connection with cross-core work in flight assigns every
    // command a sequence number; replies (local and remote) land
    // in sequence order; only out-of-order replies are held.
    // Connections with nothing in flight never touch this: local
    // replies go straight to the out buffer as in single-core mode.

    fn inFlight(slot: *const Slot) u32 {
        return slot.in_flight;
    }

    /// Next sequence number to assign. head_seq wraps as u32 (a
    /// long-lived pipelined connection can pass 2^32 commands);
    /// the live window is always <= seq_window, so wrapping
    /// comparisons against head_seq stay exact.
    fn nextSeq(slot: *const Slot) u32 {
        return slot.head_seq +% slot.in_flight;
    }

    fn allocSeq(slot: *Slot) u32 {
        const seq = nextSeq(slot);
        // Callers only allocate inside the seq_window gate (or
        // for one line-too-long reply at the gate), so in_flight
        // stays <= seq_window + 1, far from u16 overflow.
        std.debug.assert(slot.in_flight <= seq_window);
        slot.in_flight += 1;
        return seq;
    }

    fn heldKey(id: u32, seq: u32) u64 {
        return (@as(u64, id) << 32) | seq;
    }

    fn obtainHeld(self: *EpollServer) !u32 {
        if (self.held_free.pop()) |idx| return idx;
        self.held_free.ensureTotalCapacity(
            self.allocator,
            self.held.items.len + 1,
        ) catch {};
        try self.held.append(self.allocator, .{});
        return @intCast(self.held.items.len - 1);
    }

    fn releaseHeld(self: *EpollServer, idx: u32) void {
        const reply = &self.held.items[idx];
        if (reply.heap) |h| self.allocator.free(h);
        reply.* = .{};
        self.held_free.append(self.allocator, idx) catch {};
    }

    /// Drop held replies for a dying connection (bounded by the
    /// in-flight window).
    fn dropHeld(self: *EpollServer, id: u32, head: u32, next: u32) void {
        if (self.cluster == null or head == next) return;
        var offset: u32 = 0;
        const count = next -% head;
        while (offset < count) : (offset += 1) {
            if (self.held_map.fetchRemove(heldKey(id, head +% offset))) |kv| {
                self.releaseHeld(kv.value);
            }
        }
    }

    /// Append one in-order reply to the out buffer and advance the
    /// sequence head. Returns false if the connection died (OOM).
    fn appendSeqReply(
        self: *EpollServer,
        id: u32,
        bytes: []const u8,
        quit: bool,
    ) bool {
        const slot = self.slotPtr(id);
        if (!self.appendReplyBytes(id, bytes)) return false;
        std.debug.assert(slot.in_flight > 0);
        slot.head_seq +%= 1;
        slot.in_flight -= 1;
        if (quit) slot.flags.close_after_send = true;
        return true;
    }

    /// After sequence replies drain: reset state when fully caught
    /// up, reopen a full window, honor peer EOF.
    fn finishSeq(self: *EpollServer, id: u32) void {
        const slot = self.slotPtr(id);
        if (slot.fd < 0) return;
        self.markDirty(id);
        if (slot.in_flight == 0) {
            slot.head_seq = 0;
            if ((slot.flags.peer_eof or slot.flags.close_after_send) and
                self.pendingOut(slot) == 0)
            {
                self.markDead(id);
                return;
            }
        }
        var unblocked = false;
        if (slot.flags.window_blocked and inFlight(slot) < seq_window) {
            slot.flags.window_blocked = false;
            unblocked = true;
            if (self.hasBufferedLine(slot)) self.queueReady(id);
        }
        // Interest only changes when the window reopens (read
        // interest returns) or a stale OUT registration needs
        // dropping; sendDirty maintains OUT otherwise. Calling
        // updateInterest unconditionally cost up to 2 epoll_ctl
        // syscalls per cross-core reply.
        if (unblocked or
            (self.pendingOut(slot) == 0 and slot.flags.interest_write))
        {
            self.updateInterest(id);
        }
    }

    /// Deliver a reply in sequence order: in-order replies go
    /// straight to the out buffer (and unblock held successors);
    /// out-of-order replies wait in the held map.
    fn storeReplySlot(
        self: *EpollServer,
        id: u32,
        seq: u32,
        bytes: []const u8,
        quit: bool,
    ) void {
        const slot = self.slotPtr(id);
        if (slot.fd < 0) return;
        if (seq -% slot.head_seq >= inFlight(slot)) return;
        if (seq != slot.head_seq) {
            const idx = self.obtainHeld() catch {
                self.markDead(id);
                return;
            };
            const reply = &self.held.items[idx];
            reply.* = .{ .quit = quit };
            if (bytes.len <= resp_inline_len) {
                @memcpy(reply.buf[0..bytes.len], bytes);
                reply.len = @intCast(bytes.len);
            } else {
                reply.heap = self.allocator.dupe(u8, bytes) catch {
                    self.releaseHeld(idx);
                    self.markDead(id);
                    return;
                };
            }
            self.held_map.put(heldKey(id, seq), idx) catch {
                self.releaseHeld(idx);
                self.markDead(id);
            };
            return;
        }
        if (!self.appendSeqReply(id, bytes, quit)) return;
        while (self.held_map.fetchRemove(heldKey(id, slot.head_seq))) |kv| {
            const reply = &self.held.items[kv.value];
            const held_bytes = if (reply.heap) |h| h else reply.buf[0..reply.len];
            const held_quit = reply.quit;
            // Copy out before append: append may reallocate bufs,
            // and releaseHeld must not run before the copy.
            var stack_buf: [resp_inline_len]u8 = undefined;
            const copied: []const u8 = if (reply.heap) |h| h else blk: {
                @memcpy(stack_buf[0..held_bytes.len], held_bytes);
                break :blk stack_buf[0..held_bytes.len];
            };
            const ok = self.appendSeqReply(id, copied, held_quit);
            self.releaseHeld(kv.value);
            if (!ok) return;
        }
        self.finishSeq(id);
    }

    /// Execute a local command whose reply must take a sequence
    /// slot because earlier cross-core replies are still in flight.
    /// Reply goes through the pre-reserved scratch_out: obtaining a
    /// pooled buffer here could OOM-drop the reply and freeze the
    /// connection's sequence head.
    fn execLocalSeq(
        self: *EpollServer,
        id: u32,
        parsed: Store.Parsed,
        shard_hint: ?usize,
    ) ExecOutcome {
        const slot = self.slotPtr(id);
        const seq = allocSeq(slot);
        self.scratch_out.clearRetainingCapacity();
        const result = self.store.executeParsed(parsed, &self.scratch_out, shard_hint) catch |err| {
            if (err == error.ActorCrashed) {
                _ = self.crashes.fetchAdd(1, .monotonic);
                std.debug.print(
                    "epoll: connection actor crashed (fd {d}); server continues\n",
                    .{slot.fd},
                );
                self.markDead(id);
                return .dead;
            }
            self.scratch_out.appendSlice(self.allocator, "-ERR internal error\n") catch {
                self.markDead(id);
                return .dead;
            };
            self.storeReplySlot(id, seq, self.scratch_out.items, false);
            return if (slot.fd < 0) .dead else .ok;
        };
        const quit = result == .quit;
        self.storeReplySlot(id, seq, self.scratch_out.items, quit);
        if (slot.fd < 0) return .dead;
        return if (quit) .quit else .ok;
    }

    /// Dispatch a key command to its owner reactor over the SPSC
    /// ring. If the ring is full, help drain incoming work while
    /// waiting: the owner is a running thread that drains every
    /// round, and helping here is what prevents the symmetric
    /// deadlock where two reactors spin pushing at each other.
    fn dispatchRemote(
        self: *EpollServer,
        id: u32,
        line: []const u8,
        owner: usize,
    ) ExecOutcome {
        const cluster = self.cluster.?;
        const slot = self.slotPtr(id);
        const seq = allocSeq(slot);
        var req = Request{
            .src = self.worker_id,
            .ref = makeRef(id, slot.gen),
            .seq = seq,
        };
        if (line.len <= req_inline_len) {
            @memcpy(req.buf[0..line.len], line);
            req.len = @intCast(line.len);
        } else {
            req.heap = self.allocator.dupe(u8, line) catch {
                self.markDead(id);
                return .dead;
            };
        }
        const ring = cluster.reqRing(self.worker_id, owner);
        while (!ring.tryPush(req)) {
            if (slot.fd < 0) {
                if (req.heap) |h| self.allocator.free(h);
                return .dead;
            }
            // Owner must be woken before we spin, not at round end.
            self.queueReqSignal(owner);
            self.flushSignals();
            _ = self.drainIncoming(false) catch |err| {
                std.debug.print("epoll: cross-core drain failed: {}; exiting\n", .{err});
                std.process.exit(1);
            };
            // drainIncoming can kill this connection (OOM in reply
            // delivery); never push a request for a closed slot.
            if (slot.fd < 0) {
                if (req.heap) |h| self.allocator.free(h);
                return .dead;
            }
            std.Thread.yield() catch {};
        }
        self.queueReqSignal(owner);
        return .ok;
    }

    fn pushResponse(
        self: *EpollServer,
        owner: usize,
        src: usize,
        resp: Response,
    ) void {
        const cluster = self.cluster.?;
        const ring = cluster.respRing(owner, src);
        while (!ring.tryPush(resp)) {
            self.queueRespSignal(src);
            self.flushSignals();
            // Help by draining our own responses (never requests:
            // that would nest request execution inside itself).
            _ = self.drainResponses();
            std.Thread.yield() catch {};
        }
        self.queueRespSignal(src);
    }

    /// Execute queued cross-core requests against our shard.
    /// Replies are pushed only after the WAL batch is written to
    /// the kernel — the same durability barrier as local replies.
    /// Peers are visited round-robin with a per-peer cap so one
    /// busy peer cannot starve the others, and replies go through
    /// the pre-reserved scratch_out + pending_resps chunk: an OOM
    /// here must never drop a popped request's reply, which would
    /// freeze that connection's sequence head forever.
    const DrainResult = struct {
        executed: usize = 0,
        /// A per-peer cap was hit: that ring may still hold work
        /// (it may also have emptied exactly at the cap; the
        /// caller's extra pass resolves the false positive).
        capped: bool = false,
    };

    fn drainRequests(self: *EpollServer) !DrainResult {
        const cluster = self.cluster orelse return .{};
        if (cluster.workers <= 1) return .{};
        const per_peer_cap = @max(128, 4096 / (cluster.workers - 1));
        var result = DrainResult{};
        const start = self.rr_src % cluster.workers;
        self.rr_src = (start + 1) % cluster.workers;
        for (0..cluster.workers) |offset| {
            const src = (start + offset) % cluster.workers;
            if (src == self.worker_id) continue;
            const ring = cluster.reqRing(src, self.worker_id);
            var peer_done: usize = 0;
            while (peer_done < per_peer_cap) {
                const req = ring.tryPop() orelse break;
                peer_done += 1;
                result.executed += 1;
                self.scratch_out.clearRetainingCapacity();
                const parsed = Store.parseCommand(req.line());
                _ = self.store.executeParsed(
                    parsed,
                    &self.scratch_out,
                    if (parsed.key != null) self.worker_id else null,
                ) catch {
                    self.scratch_out.appendSlice(
                        self.allocator,
                        "-ERR internal error\n",
                    ) catch {};
                };
                if (req.heap) |h| self.allocator.free(h);
                var resp = Response{ .ref = req.ref, .seq = req.seq };
                if (self.scratch_out.items.len <= resp_inline_len) {
                    @memcpy(resp.buf[0..self.scratch_out.items.len], self.scratch_out.items);
                    resp.len = @intCast(self.scratch_out.items.len);
                } else {
                    resp.heap = self.allocator.dupe(u8, self.scratch_out.items) catch null;
                    if (resp.heap == null) {
                        const msg = "-ERR internal error\n";
                        @memcpy(resp.buf[0..msg.len], msg);
                        resp.len = @intCast(msg.len);
                    }
                }
                // Pre-reserved to resp_chunk in init; flushed at
                // the chunk boundary, so this cannot fail.
                self.pending_resps.appendAssumeCapacity(.{ .src = req.src, .resp = resp });
                if (self.pending_resps.items.len >= resp_chunk) {
                    try self.flushPendingResps();
                }
            }
            if (peer_done >= per_peer_cap) result.capped = true;
        }
        try self.flushPendingResps();
        self.flushSignals();
        return result;
    }

    /// WAL barrier, then push one chunk of cross-core replies.
    fn flushPendingResps(self: *EpollServer) !void {
        if (self.pending_resps.items.len == 0) return;
        try self.store.flushWalForReplies();
        for (self.pending_resps.items) |item| {
            self.pushResponse(self.worker_id, item.src, item.resp);
        }
        self.pending_resps.clearRetainingCapacity();
        self.flushSignals();
    }

    fn drainResponses(self: *EpollServer) usize {
        const cluster = self.cluster orelse return 0;
        var drained: usize = 0;
        for (0..cluster.workers) |owner| {
            if (owner == self.worker_id) continue;
            const ring = cluster.respRing(owner, self.worker_id);
            while (ring.tryPop()) |resp| {
                drained += 1;
                const id = self.validRef(resp.ref) orelse {
                    if (resp.heap) |h| self.allocator.free(h);
                    continue;
                };
                self.storeReplySlot(id, resp.seq, resp.bytes(), false);
                if (resp.heap) |h| self.allocator.free(h);
            }
        }
        return drained;
    }

    /// Drain cross-core work until no capped ring and a clear
    /// wake flag say the rings are empty (see Cluster.signal for
    /// the sender side). The exchange-then-drain order is the
    /// load-bearing part: clearing the flag with a plain store
    /// after a sender's true->true swap would erase its wakeup.
    /// Bounded passes keep continuous cross-core load from
    /// starving local connections; leftover ring work self-signals
    /// and zeroes the epoll timeout, so a capped drain can never
    /// stall queued requests for the 1000 ms idle timeout.
    ///
    /// Wakeup invariant without ring.len() scans (which bounced
    /// every ring's head/tail cache lines on every pass):
    /// drainResponses is uncapped, so a response ring is empty at
    /// its last tryPop; drainRequests reports `capped` if a
    /// per-peer cap may have left requests behind. Anything
    /// pushed after those points is covered by the wake flag:
    /// the producer's push happens-before its seq_cst flag swap
    /// in Cluster.signal, so either the swap precedes this pass's
    /// closing flag load (load sees true, another pass runs and
    /// its ring drains see the push) or it follows the load (the
    /// swap sees false, or a peer's swap did, and that sender
    /// writes the eventfd, waking epoll). A push whose signal is
    /// still coalesced in the producer's mask is covered by the
    /// producer flushing signals before it ever waits
    /// (processReady / drainRequests / ring-full paths). So
    /// `capped or flag` is a sound local pending test: false
    /// means empty rings and no wakeup owed.
    ///
    /// eventfdDrain runs only when signaled: the flag swap
    /// returned true, or epoll reported the wake fd
    /// (`eventfd_signaled`, passed by run()). The second case
    /// covers a sender whose eventfd write landed after our
    /// drain of its flag transition: the count stays readable,
    /// level-triggered epoll reports it on the next wait, and
    /// that report drains it — skipping the read when neither
    /// signal fired therefore cannot leave a readable eventfd
    /// spinning epoll_wait, and saves a read syscall on the
    /// common unsignaled passes (twice per run() iteration).
    fn drainIncoming(self: *EpollServer, eventfd_signaled: bool) !usize {
        const cluster = self.cluster orelse return 0;
        var total: usize = 0;
        var passes: usize = 0;
        var signaled = eventfd_signaled;
        while (passes < 8) : (passes += 1) {
            const was_pending = cluster.wake_pending[self.worker_id]
                .value.swap(false, .seq_cst);
            if (was_pending or signaled) {
                sys.eventfdDrain(cluster.wake_fds[self.worker_id]);
            }
            signaled = false;
            const requests = try self.drainRequests();
            const responses = self.drainResponses();
            total += requests.executed + responses;
            self.cross_core_pending = requests.capped;
            if (!self.cross_core_pending and
                !cluster.wake_pending[self.worker_id].value.load(.seq_cst))
            {
                return total;
            }
        }
        if (self.cross_core_pending or
            cluster.wake_pending[self.worker_id].value.load(.seq_cst))
        {
            self.cross_core_pending = true;
            cluster.wake_pending[self.worker_id].value.store(true, .seq_cst);
            sys.eventfdSignal(cluster.wake_fds[self.worker_id]);
        }
        return total;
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
        slot.head_seq = 0;
        slot.in_flight = 0;
        return id;
    }

    fn markDead(self: *EpollServer, id: u32) void {
        const slot = self.slotPtr(id);
        if (slot.fd < 0) return;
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
        self.dropHeld(id, slot.head_seq, nextSeq(slot));
        slot.head_seq = 0;
        slot.in_flight = 0;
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
        if (slot.fd < 0 or slot.flags.queued or slot.flags.window_blocked) return;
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
            !slot.flags.close_after_send and !slot.flags.peer_eof and
            !slot.flags.window_blocked;
        const want_write = self.pendingOut(slot) > 0;
        if (want_read == slot.flags.interest_read and
            want_write == slot.flags.interest_write) return;
        if (!want_read and !want_write) {
            // No interest left (peer_eof / window_blocked /
            // close_after_send with nothing unsent): remove the
            // fd from epoll instead of MODing it to a zero mask.
            // EPOLLHUP/ERR are reported regardless of mask, so a
            // zero-mask registration of a HUPped peer re-wakes
            // epoll_wait every iteration and spins at 100% CPU
            // until in-flight replies drain. Deregistered, the
            // connection simply waits: reply arrival re-adds OUT
            // via sendDirty, window reopen re-adds IN|RDHUP via
            // finishSeq, and level-triggered HUP/RDHUP/IN state
            // is reported afresh on re-ADD, so no EOF is lost.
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
        if (self.executor) |executor| {
            // External executor (VM Zig): same durability
            // contract as raw — replies are held until the WAL
            // flush barrier in the run loop.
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
        var shard_hint: ?usize = null;
        if (self.cluster != null and parsed.args_valid) {
            if (parsed.key != null) shard_hint = self.store.ownerIndexHash(parsed.key_hash);
        }
        // Pass 5: every command executes directly on this reactor
        // under its shard mutex, reads and writes alike — no
        // SPSC/eventfd hop to the owner reactor, no reparse there.
        // Correctness: (a) per-connection FIFO — this reactor is
        // the only thread that ever processes this connection, and
        // it executes commands strictly in wire order, appending
        // each reply before parsing the next line, so no later
        // command can overtake an earlier one and inFlight is
        // always 0 on this path; (b) per-key linearizability —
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
        if (self.cluster != null and inFlight(slot) > 0) {
            if (slot.in_idx != no_buf) {
                self.releaseBuf(slot.in_idx);
                slot.in_idx = no_buf;
                slot.in_off = 0;
            }
            const seq = allocSeq(slot);
            self.storeReplySlot(id, seq, "-ERR line too long\n", true);
            return;
        }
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
        if (self.pendingOut(slot) > 0 or inFlight(slot) > 0) {
            slot.flags.close_after_send = true;
            self.markDirty(id);
            self.updateInterest(id);
        } else {
            self.markDead(id);
        }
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
            if (self.cluster != null and inFlight(slot) >= seq_window) {
                // In-flight window full: pause this connection
                // until replies drain (reply drain requeues it).
                // Read interest must drop too, or level-triggered
                // EPOLL.IN spins this reactor at 100% CPU.
                if (!slot.flags.window_blocked) {
                    slot.flags.window_blocked = true;
                    self.updateInterest(id);
                }
                break;
            }

            if (slot.in_idx != no_buf) {
                // Buffered path: partial line / leftover pipeline.
                const in_buf = &self.bufs.items[slot.in_idx].?;
                const buffered = in_buf.items[slot.in_off..];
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
                    if (err == error.WouldBlock) break;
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
                if (err == error.WouldBlock) break;
                self.markDead(id);
                return commands;
            };
            if (n == 0) {
                self.peerEof(id);
                break;
            }
            may_recv = n == self.scratch_in.len;
            var data = self.scratch_in[0..n];
            var quit = false;
            while (commands < command_cap) {
                if (self.cluster != null and inFlight(slot) >= seq_window) break;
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
            }
        }

        const slot = self.slotPtr(id);
        if (slot.fd >= 0 and slot.flags.close_after_send and
            self.pendingOut(slot) == 0)
        {
            // Nothing to flush (e.g. an executor quit with an
            // empty reply): close now, or deregister while
            // cross-core replies are still in flight, instead of
            // leaving IN interest on a connection processReady
            // will only skip — that spins on IN/RDHUP/HUP.
            if (inFlight(slot) == 0) {
                self.markDead(id);
            } else {
                self.updateInterest(id);
            }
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
        return simd_mod.indexOfNewline(buf.items[slot.in_off..]) != null;
    }

    fn processReady(self: *EpollServer) !usize {
        var visits: usize = 0;
        var commands: usize = 0;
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
            const cap = @min(
                max_commands_per_conn_round,
                self.round_command_budget - commands,
            );
            commands += self.processConn(id, cap);
            // Fairness: a connection with more complete lines goes
            // to the tail, behind every other ready connection.
            if (slot.fd >= 0 and !slot.flags.close_after_send and
                !slot.flags.peer_eof and self.hasBufferedLine(slot))
            {
                self.queueReady(id);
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

        self.flushSignals();
        // Durability barrier for this batch: WAL records reach the
        // kernel before any reply produced above is sent.
        try self.store.flushWalForReplies();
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
                    if (err == error.WouldBlock) break;
                    self.markDead(id);
                    break;
                };
                if (sent == 0) break;
                slot.out_off += @intCast(sent);
                sent_total += sent;
            }
            if (slot.fd < 0) continue;
            const pending = data.len - sent_total;

            // Fast path: fully drained, still registered read-only,
            // nothing pausing/closing: want_read/want_write already
            // equal the registered interest, so updateInterest
            // would only recompute pendingOut and return. Skip it.
            var interest_stale = true;
            if (pending == 0) {
                slot.out_off = 0;
                if (slot.flags.close_after_send and inFlight(slot) == 0) {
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
                    !slot.flags.peer_eof and
                    !slot.flags.window_blocked)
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
        if (self.cluster == null) {
            std.debug.print("listening on 0.0.0.0:{d}\n", .{port});
            std.debug.print("net: epoll event-loop path active\n", .{});
        }

        while (true) {
            // No 1 ms WAL-sync wakeups: fdatasync is the WAL
            // background thread's job now.
            const timeout_ms: i32 = if (self.ready_head < self.ready_tail or
                self.cross_core_pending)
                0
            else
                1000;
            const n = try sys.epollWait(self.epoll_fd, self.events, timeout_ms);
            var wake_signaled = false;
            for (self.events[0..n]) |event| {
                if (event.data.ptr == listen_ref) {
                    self.listen_pending = true; // accepted below
                    continue;
                }
                if (event.data.ptr == wake_ref) {
                    wake_signaled = true; // drained below
                    continue;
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
                // while window_blocked/read_paused/in-flight.
                // queueReady no-ops for window_blocked: interest
                // is already dropped there, and finishSeq
                // re-queues/re-registers when the window reopens,
                // at which point IN/RDHUP/HUP report afresh.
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

            // Cross-core rings are idle since pass 5 direct shard
            // execution (nothing dispatches), so only drain when
            // actually signaled; the machinery stays for revert.
            if (wake_signaled or self.cross_core_pending) {
                _ = try self.drainIncoming(wake_signaled);
            }
            _ = try self.processReady();
            if (self.cross_core_pending) {
                _ = try self.drainIncoming(false);
            }
            self.sendDirty();
        }
    }
};

pub fn serve(
    allocator: std.mem.Allocator,
    store: *Store,
    port: u16,
) !void {
    var server = try EpollServer.init(allocator, store, port);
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

/// Multi-core serving: `workers` reactors on SO_REUSEPORT, shard i
/// owned by reactor i. The store must have exactly `workers`
/// shards. Any reactor failure is fatal to the process (the other
/// reactors cannot safely continue on a half-torn cluster), and
/// is reported before exit. Setup failure (including SO_REUSEPORT
/// being unavailable) returns an error before any thread starts,
/// so the caller can fall back to the single-core path.
pub fn serveMulti(
    allocator: std.mem.Allocator,
    store: *Store,
    port: u16,
    workers: usize,
) !void {
    std.debug.assert(workers > 1);
    std.debug.assert(store.shardCount() == workers);
    var cluster = try Cluster.init(allocator, workers);
    defer cluster.deinit();

    const servers = try allocator.alloc(EpollServer, workers);
    defer allocator.free(servers);
    var initialized: usize = 0;
    defer for (servers[0..initialized]) |*server| server.deinit();
    for (servers, 0..) |*server, i| {
        server.* = try EpollServer.initOptions(allocator, store, port, .{
            .reuse_port = true,
            .cluster = &cluster,
            .worker_id = @intCast(i),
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

test "event_loop: slot is 32 bytes" {
    try std.testing.expectEqual(@as(usize, 32), @sizeOf(Slot));
}
