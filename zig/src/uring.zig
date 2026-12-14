//! io_uring TCP server (hand-built, real io_uring).
//!
//! Multi-reactor (2026-12-12, zig-master skill pass): `--uring`
//! with --workers N runs N rings on SO_REUSEPORT, one thread each,
//! same sharded-store/mutex model as epoll multi. Per CQE batch:
//! execute all completions, ONE WAL group-commit barrier, then
//! queue all sends — submitted with the next batch's single
//! io_uring_enter (submit_and_wait). That is the syscall-floor
//! break epoll cannot do: recv+send+WAL for a whole batch cost
//! O(1) enters instead of 2+ syscalls per op. Opt-in only; epoll
//! remains the measured default until CI benches this path.
//!
//! Provided-buffer ring + multishot (AI Studio Top10 Phase 2,
//! verified in code 2026-12-13): the old path pinned a 2 KiB
//! inline recv buffer plus two retained-capacity ArrayLists in
//! every Conn — CI measured 1,967 MB at 350k held connections
//! vs epoll's 180 MB. Now one PBUF ring per reactor
//! (1024 buffers x 2 KiB = 2 MiB, incremental consumption via
//! std BufferGroup) serves every connection: idle connections
//! hold no recv buffer at all, recv is multishot (one SQE per
//! connection for its whole life, re-armed only after ENOBUFS /
//! backpressure-cancel / error), and accept is multishot too.
//! Kernels without multishot recv (pre-6.0) or accept (pre-5.19)
//! degrade to single-shot buffer-selection recv / accept on the
//! same PBUF ring after the first EINVAL/EOPNOTSUPP CQE; a ring
//! or buffer-ring setup failure still returns an error from
//! init so the caller falls back to epoll. Conn structs come
//! from slab chunks (no per-conn malloc) and retained line/out
//! capacity is capped when a connection closes or drains, so a
//! freak reply cannot pin its peak buffer for the process life.
//!
//! Multishot recv stays armed while a send is in flight, so
//! execution is decoupled from arrival: bytes landing during a
//! send (or while reads are paused for backpressure) are only
//! stashed in line_buf — executing would append to out_buf
//! while the kernel send SQE still points into it. Buffered
//! commands execute when the send drains. This also fixes the
//! pre-existing push race: a pub/sub push could submit a send
//! while the old single-shot recv was still armed, and the next
//! command's reply append could realloc out_buf under the
//! in-flight send.
//!
//! Every SQE user_data carries (op, conn generation, fd): a
//! stale CQE from a closed connection whose fd number was
//! already reused by a new accept is recognised by generation
//! mismatch and dropped (its provided buffer is still returned
//! to the ring). Backpressure: unsent replies over 64 KiB
//! cancel the multishot recv (epoll pauses reads at the same
//! threshold); reads resume below 16 KiB unsent.
//!
//! `CRASH` closes just that connection (the "actor" dies) and the loop
//! keeps serving everyone else. A partial send is re-submitted from its
//! offset. Replies use the same allocation-light
//! executeInto path and WAL group-commit barrier as epoll:
//! L3 requests fdatasync before their replies send, everything
//! else barriers to WAL-written (L2) — see wal.zig.

const std = @import("std");
const posix = std.posix;
const linux = std.os.linux;
const sys = @import("sys.zig");
const IoUring = linux.IoUring;
const kv_mod = @import("kv.zig");
const simd_mod = @import("simd.zig");
const protocol_v2 = @import("protocol_v2.zig");

const Store = kv_mod.Store;

/// Provided-buffer ring shape, per reactor. 1024 x 2 KiB: the
/// ring only needs to cover one CQE batch of in-flight recvs
/// (buffers are copied out and returned in the same batch), not
/// the connection count. More simultaneously-ready connections
/// than buffers yield ENOBUFS CQEs; those connections re-arm
/// after the batch returns its buffers (starved list).
pub const pbuf_count: u16 = 1024;
pub const pbuf_size: u32 = 2048;
const pbuf_group_id: u16 = 1;

/// Backpressure thresholds, same as event_loop: pause reads
/// once 64 KiB of replies are unsent, resume below 16 KiB.
const read_pause_bytes = 64 * 1024;
const read_resume_bytes = 16 * 1024;
/// Retained line/out capacity cap for pooled/drained conns.
const max_retained_buf_bytes = 16 * 1024;
const max_pooled_conns = 8192;
const conn_chunk_len = 512;

const Op = enum(u8) { accept = 1, recv = 2, send = 3, timeout = 4, cancel = 5 };

/// user_data layout: op 8 bits | gen 24 bits | fd 32 bits.
/// Generation wraps at 2^24 closes of one slab slot; a stale
/// CQE surviving that many reuses of the same fd is not a
/// reachable state (CQEs drain every batch).
const gen_mask: u32 = 0x00ff_ffff;

fn userData(op: Op, fd: i32, gen: u32) u64 {
    return (@as(u64, @backingInt(op)) << 56) |
        (@as(u64, gen & gen_mask) << 32) |
        @as(u32, @bitCast(fd));
}

fn decodeOp(ud: u64) Op {
    return @fromBackingInt(@as(u8, @truncate(ud >> 56)));
}
fn decodeGen(ud: u64) u32 {
    return @as(u32, @truncate(ud >> 32)) & gen_mask;
}
fn decodeFd(ud: u64) sys.fd_t {
    return @bitCast(@as(u32, @truncate(ud)));
}

const Conn = struct {
    fd: sys.fd_t = -1,
    /// Bumped on every close; SQEs carry it so stale CQEs for a
    /// reused fd are dropped instead of hitting the new conn.
    gen: u32 = 0,
    send_off: u32 = 0,
    line_buf: std.ArrayList(u8) = .empty,
    out_buf: std.ArrayList(u8) = .empty,
    /// Protocol v2 state (null until first v2 byte / HELLO 2).
    v2_conn: ?*protocol_v2.Conn = null,
    v2_ctx: ?*UringConnCtx = null,
    mode: enum(u8) { undecided, v1, v2 } = .undecided,
    send_pending: bool = false,
    close_after_send: bool = false,
    /// In this batch's pending-send list (dedupe + stale guard).
    in_pending: bool = false,
    /// A recv SQE (multishot or single-shot) is live.
    recv_armed: bool = false,
    /// Reads paused for backpressure; recv cancelled or about
    /// to terminate. Arrival bytes stash, never execute.
    read_paused: bool = false,
    /// ENOBUFS: waiting on the starved list for a re-arm.
    recv_starved: bool = false,
    /// Push overflow: GAP queued, close after flush.
    push_dead: bool = false,

    fn unsent(self: *const Conn) usize {
        return self.out_buf.items.len - self.send_off;
    }
};

comptime {
    // No inline recv buffer: an idle Conn is bookkeeping only.
    // (AI Studio's "32 B slot" needs epoll's index/slab design;
    // two ArrayLists + v2 pointers put this at ~96 B. The 2 KiB
    // per-conn buffer was the measured memory blow-up, not the
    // struct.)
    if (@sizeOf(Conn) > 112) @compileError("uring Conn grew past 112 bytes");
}

/// Sink-factory context for one v2 connection on this ring.
const UringConnCtx = struct {
    server: *UringServer,
    fd: sys.fd_t,
    gen: u32,
    acct: *protocol_v2.PushAcct,

    fn createSink(ctx: *anyopaque, allocator: std.mem.Allocator) anyerror!protocol_v2.Sink {
        const self: *UringConnCtx = @ptrCast(@alignCast(ctx));
        const sub = try allocator.create(UringSubCtx);
        self.acct.retain();
        sub.* = .{ .server = self.server, .fd = self.fd, .gen = self.gen, .acct = self.acct };
        return .{
            .ctx = sub,
            .deliver_fn = UringSubCtx.deliver,
            .retain_fn = UringSubCtx.retain,
            .release_fn = UringSubCtx.release,
            .deactivate_fn = UringSubCtx.deactivate,
        };
    }
};

const UringSubCtx = struct {
    server: *UringServer,
    fd: sys.fd_t,
    gen: u32,
    acct: *protocol_v2.PushAcct,
    refs: std.atomic.Value(u32) = .init(1),
    active: std.atomic.Value(bool) = .init(true),

    fn retain(ctx: *anyopaque) void {
        const self: *UringSubCtx = @ptrCast(@alignCast(ctx));
        _ = self.refs.fetchAdd(1, .monotonic);
    }
    fn release(ctx: *anyopaque) void {
        const self: *UringSubCtx = @ptrCast(@alignCast(ctx));
        if (self.refs.fetchSub(1, .acq_rel) == 1) {
            self.acct.release(self.server.allocator);
            self.server.allocator.destroy(self);
        }
    }
    fn deactivate(ctx: *anyopaque) void {
        const self: *UringSubCtx = @ptrCast(@alignCast(ctx));
        self.active.store(false, .release);
    }
    fn deliver(ctx: *anyopaque, frame: []const u8) bool {
        const self: *UringSubCtx = @ptrCast(@alignCast(ctx));
        if (!self.active.load(.acquire)) return false;
        if (!self.acct.admit(frame.len)) {
            // Slow subscriber: GAP push flushed before close
            // (per-connection cap or global budget), once.
            if (self.active.swap(false, .acq_rel)) {
                self.acct.srv.notePushOverflow();
                const gap = protocol_v2.Server.buildGapFrame(
                    self.server.allocator,
                    frame,
                ) orelse self.server.allocator.alloc(u8, 0) catch return false;
                if (gap.len > 0) self.acct.srv.notePushGap();
                retain(self);
                self.server.enqueuePush(.{
                    .fd = self.fd,
                    .gen = self.gen,
                    .bytes = gap,
                    .sub = self,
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
        self.server.enqueuePush(.{ .fd = self.fd, .gen = self.gen, .bytes = bytes, .sub = self });
        return true;
    }
};

const PushMsg = struct {
    fd: sys.fd_t,
    gen: u32,
    bytes: []u8,
    sub: *UringSubCtx,
    /// Overflow: bytes are the GAP push; append, flush, close.
    close_conn: bool = false,
};

/// Opt-in io_uring path: epoll-multi speed at ~11x memory in CI,
/// so it stays behind --uring until buffers shrink.
pub const UringServer = struct {
    allocator: std.mem.Allocator,
    store: *Store,
    ring: IoUring,
    /// Provided-buffer ring. `buf_group.ring` points at the
    /// ring inside this struct; init returns the server by
    /// value, so the pointer is re-aimed in run()/deinit()
    /// before any use.
    buf_group: IoUring.BufferGroup,
    listen_fd: sys.fd_t,
    conns: std.AutoHashMap(sys.fd_t, *Conn),
    pool: std.ArrayList(*Conn) = .empty,
    /// Slab chunks of Conn structs: bump-allocated, never moved,
    /// freed whole in deinit. Peak connection count bounds the
    /// slab; pooled structs are reused before growing it.
    conn_chunks: std.ArrayList([]Conn) = .empty,
    conn_chunk_used: usize = 0,
    conns_created: usize = 0,
    /// Conns with replies queued this CQE batch; sent after the
    /// batch's single WAL barrier. Retained across batches.
    pending_sends: std.ArrayList(*Conn) = .empty,
    /// ENOBUFS conns to re-arm after the batch returns buffers.
    starved: std.ArrayList(*Conn) = .empty,
    worker_id: u32 = 0,
    accept_armed: bool = false,
    /// Accept hit EMFILE/ENFILE: do not re-arm (that spins on
    /// error CQEs) until a connection closes and frees an fd.
    accept_fd_blocked: bool = false,
    multishot_accept: bool = true,
    multishot_recv: bool = true,
    /// v2 push inbox (any thread -> this ring). Drained in
    /// flushPendingSends so pushes append after queued replies
    /// and never while a send SQE owns out_buf. A 2 ms timeout
    /// SQE polls it while v2 connections exist (no eventfd
    /// poll SQE in this ring yet).
    push_mutex: sys.Mutex = .{},
    push_inbox: std.ArrayList(PushMsg) = .empty,
    /// Push bytes in out buffers by (gen<<32|fd); see
    /// event_loop push_out. Ring thread only.
    push_out: ?std.AutoHashMap(u64, PushOut) = null,
    v2_conn_count: usize = 0,
    /// Highest durability executed since last barrier (see
    /// event_loop round_durability); seen_* mirror its seqs.
    round_durability: u8 = 0,
    seen_barrier_seq: u64 = 0,
    seen_external_seq: u64 = 0,
    timeout_pending: bool = false,
    timeout_ts: linux.kernel_timespec = .{ .sec = 0, .nsec = 2_000_000 },
    crashes: std.atomic.Value(u64) = .init(0),

    /// Create the listen socket, the ring and the buffer ring.
    /// Fails when io_uring (or provided buffers) is unavailable
    /// — the caller must fall back to the epoll event loop.
    pub const Options = struct {
        reuse_port: bool = false,
        worker_id: u32 = 0,
    };

    pub fn init(allocator: std.mem.Allocator, store: *Store, port: u16) !UringServer {
        return initOptions(allocator, store, port, .{});
    }

    pub fn initOptions(
        allocator: std.mem.Allocator,
        store: *Store,
        port: u16,
        opts: Options,
    ) !UringServer {
        const fd = try sys.socket(posix.AF.INET, posix.SOCK.STREAM, 0);
        errdefer sys.close(fd);
        try posix.setsockopt(fd, posix.SOL.SOCKET, posix.SO.REUSEADDR, &std.mem.toBytes(@as(c_int, 1)));
        if (opts.reuse_port) try sys.setReusePort(fd);
        // Inherited by accepted sockets: no per-accept setsockopt.
        // No SO_RCVBUF/SO_SNDBUF caps (autotuning stays on): the
        // old 32 KiB effective sndbuf paced large replies in
        // ~40 ms delayed-ACK quanta; see event_loop initOptions.
        sys.setTcpNoDelay(fd);
        const addr = sys.ipv4Any(port);
        try sys.bind(fd, @ptrCast(&addr), @sizeOf(sys.SockaddrIn));
        try sys.listen(fd, 65535);

        var ring = try IoUring.init(8192, 0);
        errdefer ring.deinit();
        var buf_group = try IoUring.BufferGroup.init(
            &ring,
            allocator,
            pbuf_group_id,
            pbuf_size,
            pbuf_count,
        );
        errdefer buf_group.deinit(allocator);

        return .{
            .allocator = allocator,
            .store = store,
            .ring = ring,
            .buf_group = buf_group,
            .listen_fd = fd,
            .conns = std.AutoHashMap(sys.fd_t, *Conn).init(allocator),
            .worker_id = opts.worker_id,
        };
    }

    pub fn deinit(self: *UringServer) void {
        for (self.push_inbox.items) |msg| {
            if (!msg.close_conn) msg.sub.acct.releaseBytes(msg.bytes.len);
            self.allocator.free(msg.bytes);
            UringSubCtx.release(msg.sub);
        }
        self.push_inbox.deinit(self.allocator);
        if (self.push_out) |*map| {
            var pit = map.valueIterator();
            while (pit.next()) |entry| {
                entry.acct.releaseBytes(entry.bytes);
                entry.acct.release(self.allocator);
            }
            map.deinit();
        }
        var it = self.conns.valueIterator();
        while (it.next()) |conn| sys.close(conn.*.fd);
        self.conns.deinit();
        // Every slab Conn ever created owns its line/out buffers
        // (active, pooled, or dropped); release them once here.
        var remaining = self.conns_created;
        for (self.conn_chunks.items) |chunk| {
            const n = @min(remaining, chunk.len);
            for (chunk[0..n]) |*conn| {
                if (conn.v2_conn) |v2| v2.deinit();
                if (conn.v2_ctx) |ctx| {
                    ctx.acct.release(self.allocator);
                    self.allocator.destroy(ctx);
                }
                conn.line_buf.deinit(self.allocator);
                conn.out_buf.deinit(self.allocator);
            }
            remaining -= n;
            self.allocator.free(chunk);
        }
        self.conn_chunks.deinit(self.allocator);
        self.pool.deinit(self.allocator);
        self.pending_sends.deinit(self.allocator);
        self.starved.deinit(self.allocator);
        self.buf_group.ring = &self.ring;
        self.buf_group.deinit(self.allocator);
        self.ring.deinit();
        sys.close(self.listen_fd);
    }

    pub fn totalCrashes(self: *UringServer) u64 {
        return self.crashes.load(.monotonic);
    }

    fn allocConn(self: *UringServer) !*Conn {
        if (self.pool.pop()) |pooled| return pooled;
        if (self.conn_chunks.items.len == 0 or
            self.conn_chunk_used == self.conn_chunks.items[self.conn_chunks.items.len - 1].len)
        {
            const chunk = try self.allocator.alloc(Conn, conn_chunk_len);
            for (chunk) |*conn| conn.* = .{};
            try self.conn_chunks.append(self.allocator, chunk);
            self.conn_chunk_used = 0;
        }
        const chunk = self.conn_chunks.items[self.conn_chunks.items.len - 1];
        const conn = &chunk[self.conn_chunk_used];
        self.conn_chunk_used += 1;
        self.conns_created += 1;
        return conn;
    }

    fn submitAccept(self: *UringServer) void {
        if (self.accept_armed or self.accept_fd_blocked) return;
        const ud = userData(.accept, 0, 0);
        const result = if (self.multishot_accept)
            self.ring.accept_multishot(ud, self.listen_fd, null, null, 0)
        else
            self.ring.accept(ud, self.listen_fd, null, null, 0);
        _ = result catch |err| {
            if (err == error.SubmissionQueueFull) {
                _ = self.ring.submit() catch return;
                self.submitAccept();
            }
            return;
        };
        self.accept_armed = true;
    }

    fn submitRecv(self: *UringServer, conn: *Conn) void {
        if (conn.recv_armed or conn.read_paused or conn.close_after_send) return;
        if (conn.fd < 0) return;
        const ud = userData(.recv, conn.fd, conn.gen);
        const result = if (self.multishot_recv)
            self.buf_group.recv_multishot(ud, conn.fd, 0)
        else
            self.buf_group.recv(ud, conn.fd, 0);
        _ = result catch |err| {
            if (err == error.SubmissionQueueFull) {
                _ = self.ring.submit() catch {
                    self.closeConn(conn.fd);
                    return;
                };
                self.submitRecv(conn);
                return;
            }
            self.closeConn(conn.fd);
            return;
        };
        conn.recv_armed = true;
        conn.recv_starved = false;
    }

    fn cancelRecv(self: *UringServer, conn: *Conn) void {
        if (!conn.recv_armed) return;
        _ = self.ring.cancel(
            userData(.cancel, conn.fd, conn.gen),
            userData(.recv, conn.fd, conn.gen),
            0,
        ) catch {};
    }

    /// Pause reads for backpressure: cancel the live recv; the
    /// termination CQE clears recv_armed. Bytes already queued
    /// still arrive and stash without executing.
    fn pauseReads(self: *UringServer, conn: *Conn) void {
        if (conn.read_paused) return;
        conn.read_paused = true;
        self.cancelRecv(conn);
    }

    fn submitSend(self: *UringServer, conn: *Conn) !void {
        const pending = conn.out_buf.items[conn.send_off..];
        std.debug.assert(pending.len > 0);
        _ = self.ring.send(userData(.send, conn.fd, conn.gen), conn.fd, pending, 0) catch |err| {
            if (err == error.SubmissionQueueFull) {
                _ = try self.ring.submit();
                _ = try self.ring.send(userData(.send, conn.fd, conn.gen), conn.fd, pending, 0);
                conn.send_pending = true;
                return;
            }
            return err;
        };
        conn.send_pending = true;
    }

    fn shrinkBuf(self: *UringServer, buf: *std.ArrayList(u8)) void {
        if (buf.capacity > max_retained_buf_bytes) {
            buf.deinit(self.allocator);
            buf.* = .empty;
        } else {
            buf.clearRetainingCapacity();
        }
    }

    fn closeConn(self: *UringServer, fd: sys.fd_t) void {
        const kv = self.conns.fetchRemove(fd) orelse return;
        const conn = kv.value;
        if (conn.v2_conn) |v2| {
            v2.deinit();
            conn.v2_conn = null;
            self.v2_conn_count -= 1;
        }
        self.pushOutRelease(fd, conn.gen);
        if (conn.v2_ctx) |ctx| {
            ctx.acct.release(self.allocator);
            self.allocator.destroy(ctx);
            conn.v2_ctx = null;
        }
        conn.mode = .undecided;
        // Generation bump invalidates every SQE still in flight
        // for this fd (multishot recv, send, cancel): their
        // CQEs are dropped even if the fd number is reused.
        conn.gen +%= 1;
        sys.close(conn.fd);
        conn.fd = -1;
        self.shrinkBuf(&conn.line_buf);
        self.shrinkBuf(&conn.out_buf);
        conn.send_off = 0;
        conn.send_pending = false;
        conn.close_after_send = false;
        conn.in_pending = false;
        conn.recv_armed = false;
        conn.read_paused = false;
        conn.recv_starved = false;
        conn.push_dead = false;
        if (self.pool.items.len < max_pooled_conns) {
            self.pool.append(self.allocator, conn) catch {};
        }
        // An fd just freed: a fd-blocked accept may proceed.
        if (self.accept_fd_blocked) {
            self.accept_fd_blocked = false;
            self.submitAccept();
        }
    }

    fn maybeSubmitWalTimeout(self: *UringServer) void {
        if (self.timeout_pending) return;
        if (!self.store.walHasUnsynced() and self.v2_conn_count == 0) return;
        _ = self.ring.timeout(
            userData(.timeout, 0, 0),
            &self.timeout_ts,
            0,
            0,
        ) catch return;
        self.timeout_pending = true;
    }

    const PushOut = struct { bytes: usize, acct: *protocol_v2.PushAcct };

    fn pushKey(fd: sys.fd_t, gen: u32) u64 {
        return (@as(u64, gen) << 32) | @as(u32, @bitCast(fd));
    }
    fn pushOutAdd(self: *UringServer, fd: sys.fd_t, gen: u32, acct: *protocol_v2.PushAcct, n: usize) void {
        if (self.push_out == null)
            self.push_out = std.AutoHashMap(u64, PushOut).init(self.allocator);
        const gop = self.push_out.?.getOrPut(pushKey(fd, gen)) catch return;
        if (!gop.found_existing) {
            acct.retain();
            gop.value_ptr.* = .{ .bytes = 0, .acct = acct };
        }
        gop.value_ptr.bytes += n;
    }
    fn pushOutSent(self: *UringServer, fd: sys.fd_t, gen: u32, sent: usize) void {
        if (sent == 0) return;
        const map = if (self.push_out) |*m| m else return;
        const entry = map.getPtr(pushKey(fd, gen)) orelse return;
        const n = @min(sent, entry.bytes);
        entry.bytes -= n;
        entry.acct.releaseBytes(n);
        if (entry.bytes == 0) {
            const acct = entry.acct;
            _ = map.remove(pushKey(fd, gen));
            acct.release(self.allocator);
        }
    }
    fn pushOutRelease(self: *UringServer, fd: sys.fd_t, gen: u32) void {
        const map = if (self.push_out) |*m| m else return;
        if (map.fetchRemove(pushKey(fd, gen))) |entry| {
            entry.value.acct.releaseBytes(entry.value.bytes);
            entry.value.acct.release(self.allocator);
        }
    }

    fn enqueuePush(self: *UringServer, msg: PushMsg) void {
        self.push_mutex.lock();
        defer self.push_mutex.unlock();
        self.push_inbox.append(self.allocator, msg) catch {
            if (!msg.close_conn) msg.sub.acct.releaseBytes(msg.bytes.len);
            self.allocator.free(msg.bytes);
            UringSubCtx.release(msg.sub);
        };
    }

    /// Append queued pushes to connection out buffers (ring
    /// thread, before the batch barrier/send submission).
    /// Conns with a send in flight keep their pushes queued:
    /// appending would dangle the kernel's out_buf pointer.
    fn drainPushes(self: *UringServer) void {
        var msgs: std.ArrayList(PushMsg) = .empty;
        {
            self.push_mutex.lock();
            defer self.push_mutex.unlock();
            if (self.push_inbox.items.len == 0) return;
            std.mem.swap(std.ArrayList(PushMsg), &msgs, &self.push_inbox);
        }
        defer msgs.deinit(self.allocator);
        var deferred: std.ArrayList(PushMsg) = .empty;
        defer deferred.deinit(self.allocator);
        for (msgs.items) |msg| {
            const conn = self.conns.get(msg.fd);
            const live = conn != null and conn.?.gen == msg.gen;
            // Send in flight: appending would dangle the
            // kernel's out_buf pointer; defer (GAP included,
            // order preserved by the merge below).
            if (live and conn.?.send_pending and
                (msg.close_conn or msg.sub.active.load(.acquire)))
            {
                deferred.append(self.allocator, msg) catch {
                    if (!msg.close_conn)
                        msg.sub.acct.releaseBytes(msg.bytes.len);
                    self.allocator.free(msg.bytes);
                    UringSubCtx.release(msg.sub);
                };
                continue;
            }
            var transferred = false;
            if (msg.close_conn) {
                // GAP first: append, flush, then close.
                if (live and !conn.?.push_dead) {
                    conn.?.push_dead = true;
                    conn.?.close_after_send = true;
                    if (msg.bytes.len > 0) {
                        conn.?.out_buf.appendSlice(self.allocator, msg.bytes) catch {};
                    }
                    if (conn.?.unsent() > 0) {
                        self.queuePendingSend(conn.?);
                    } else {
                        self.closeConn(msg.fd);
                    }
                }
            } else if (live and msg.sub.active.load(.acquire) and
                !conn.?.push_dead)
            {
                if (conn.?.unsent() + msg.bytes.len >
                    msg.sub.acct.srv.pushQueueCap())
                {
                    // Unsent bound at drain: GAP + close.
                    msg.sub.acct.srv.notePushOverflow();
                    conn.?.push_dead = true;
                    conn.?.close_after_send = true;
                    if (protocol_v2.Server.buildGapFrame(
                        self.allocator,
                        msg.bytes,
                    )) |gap| {
                        msg.sub.acct.srv.notePushGap();
                        conn.?.out_buf.appendSlice(self.allocator, gap) catch {};
                        self.allocator.free(gap);
                    }
                    if (conn.?.unsent() > 0) self.queuePendingSend(conn.?);
                } else {
                    conn.?.out_buf.appendSlice(self.allocator, msg.bytes) catch {
                        self.closeConn(msg.fd);
                    };
                    if (self.conns.get(msg.fd)) |live_conn| {
                        transferred = true;
                        self.pushOutAdd(msg.fd, msg.gen, msg.sub.acct, msg.bytes.len);
                        self.queuePendingSend(live_conn);
                    }
                }
            }
            if (!msg.close_conn and !transferred)
                msg.sub.acct.releaseBytes(msg.bytes.len);
            self.allocator.free(msg.bytes);
            UringSubCtx.release(msg.sub);
        }
        if (deferred.items.len > 0) {
            self.push_mutex.lock();
            defer self.push_mutex.unlock();
            // Deferred (send in flight) go back ahead of newer
            // arrivals to preserve per-channel order.
            var merged: std.ArrayList(PushMsg) = .empty;
            merged.appendSlice(self.allocator, deferred.items) catch {};
            merged.appendSlice(self.allocator, self.push_inbox.items) catch {};
            self.push_inbox.deinit(self.allocator);
            self.push_inbox = merged;
        }
    }

    fn ensureV2(self: *UringServer, conn: *Conn) bool {
        if (conn.v2_conn != null) return true;
        const ctx = self.allocator.create(UringConnCtx) catch return false;
        const acct = protocol_v2.PushAcct.create(
            self.allocator,
            protocol_v2.serverFor(self.store),
        ) catch {
            self.allocator.destroy(ctx);
            return false;
        };
        ctx.* = .{ .server = self, .fd = conn.fd, .gen = conn.gen, .acct = acct };
        conn.v2_ctx = ctx;
        conn.v2_conn = protocol_v2.Conn.initWithShard(
            self.allocator,
            protocol_v2.serverFor(self.store),
            false,
            .{ .ctx = ctx, .create_fn = UringConnCtx.createSink },
            self.worker_id,
        ) catch {
            acct.release(self.allocator);
            self.allocator.destroy(ctx);
            conn.v2_ctx = null;
            return false;
        };
        self.v2_conn_count += 1;
        return true;
    }

    /// Execute buffered bytes: split into lines, queue replies.
    /// At most 32 commands per call for fairness; buffered lines
    /// continue after the queued replies are sent. Caller must
    /// guarantee no send SQE owns out_buf (send_pending false):
    /// execution appends replies. Returns false when the
    /// connection must die (CRASH / OOM / oversized frame).
    fn executeBuffered(self: *UringServer, conn: *Conn) bool {
        std.debug.assert(!conn.send_pending);
        if (conn.close_after_send) return true;
        if (conn.mode == .undecided and conn.line_buf.items.len > 0) {
            const b = conn.line_buf.items[0];
            conn.mode = if ((b < 0x20 and b != '\r' and b != '\n') or b > 0x7e)
                .v2
            else
                .v1;
        }
        if (conn.mode == .v2) return self.executeBufferedV2(conn);
        var commands: usize = 0;
        while (commands < 32) {
            const nl = simd_mod.indexOfNewline(conn.line_buf.items) orelse break;
            if (nl > 8192) {
                conn.out_buf.appendSlice(self.allocator, "-ERR line too long\n") catch return false;
                conn.line_buf.clearRetainingCapacity();
                conn.close_after_send = true;
                break;
            }
            const line = conn.line_buf.items[0..nl];
            if (std.mem.eql(u8, std.mem.trim(u8, line, " \r"), "HELLO 2")) {
                if (!self.ensureV2(conn)) return false;
                conn.v2_conn.?.helloTextUpgrade(&conn.out_buf) catch return false;
                const rest_len = conn.line_buf.items.len - (nl + 1);
                std.mem.copyForwards(u8, conn.line_buf.items[0..rest_len], conn.line_buf.items[nl + 1 ..]);
                conn.line_buf.shrinkRetainingCapacity(rest_len);
                conn.mode = .v2;
                return self.executeBufferedV2(conn);
            }
            const result = blk: {
                break :blk self.store.executeInto(line, &conn.out_buf) catch |err| {
                    if (err == error.ActorCrashed) {
                        _ = self.crashes.fetchAdd(1, .monotonic);
                        std.debug.print("uring: connection actor crashed (fd {d}); server continues\n", .{conn.fd});
                        return false;
                    }
                    conn.out_buf.appendSlice(self.allocator, "-ERR internal error\n") catch return false;
                    break :blk kv_mod.Store.ExecuteResult.replied;
                };
            };
            const rest_len = conn.line_buf.items.len - (nl + 1);
            std.mem.copyForwards(
                u8,
                conn.line_buf.items[0..rest_len],
                conn.line_buf.items[nl + 1 ..],
            );
            conn.line_buf.shrinkRetainingCapacity(rest_len);
            commands += 1;
            if (result == .quit) {
                conn.close_after_send = true;
                break;
            }
        }
        if (conn.line_buf.items.len > 8192 and
            simd_mod.indexOfNewline(conn.line_buf.items) == null)
        {
            conn.out_buf.appendSlice(self.allocator, "-ERR line too long\n") catch return false;
            conn.line_buf.clearRetainingCapacity();
            conn.close_after_send = true;
        }
        return true;
    }

    fn executeBufferedV2(self: *UringServer, conn: *Conn) bool {
        if (!self.ensureV2(conn)) return false;
        if (conn.line_buf.items.len > protocol_v2.max_frame_body + 12)
            return false;
        const result = conn.v2_conn.?.feedLimited(
            conn.line_buf.items,
            &conn.out_buf,
            sys.milliNow(),
            32,
        ) catch return false;
        self.round_durability = @max(self.round_durability, result.required_durability);
        if (result.consumed > 0) {
            const rest_len = conn.line_buf.items.len - result.consumed;
            std.mem.copyForwards(
                u8,
                conn.line_buf.items[0..rest_len],
                conn.line_buf.items[result.consumed..],
            );
            conn.line_buf.shrinkRetainingCapacity(rest_len);
        }
        if (result.close_after_send) conn.close_after_send = true;
        return true;
    }

    fn hasBufferedLine(conn: *const Conn) bool {
        if (conn.mode == .v2) {
            if (conn.line_buf.items.len < 8) return false;
            const body_len = std.mem.readInt(u32, conn.line_buf.items[4..8], .little);
            const has_id = conn.line_buf.items[1] & protocol_v2.flag_has_id != 0;
            return conn.line_buf.items.len >=
                8 + @as(usize, if (has_id) 4 else 0) + body_len;
        }
        return simd_mod.indexOfNewline(conn.line_buf.items) != null;
    }

    fn queuePendingSend(self: *UringServer, conn: *Conn) void {
        if (conn.in_pending) return;
        conn.in_pending = true;
        self.pending_sends.append(self.allocator, conn) catch {
            conn.in_pending = false;
            self.closeConn(conn.fd);
        };
    }

    /// After a CQE batch: ONE WAL barrier for every queued reply
    /// that needs one, then queue every send SQE. L3 fdatasyncs,
    /// L2 (incl. v1 mutations, via barrierSeq) writes to kernel,
    /// L0/L1-only batches ack without waiting (WAL sync tick
    /// flushes). A barrier failure closes the batch's
    /// connections: no reply may go out unacked.
    fn flushPendingSends(self: *UringServer) void {
        self.drainPushes();
        if (self.pending_sends.items.len == 0) {
            // An L3 executed while its conn's send was in flight
            // raises round_durability before its reply can queue;
            // honour the fsync now rather than leaking it into a
            // later batch (the reply itself still waits for the
            // send drain + its own barrier, so conservative).
            if (self.round_durability >= 3) {
                self.round_durability = 0;
                self.store.flushAndSyncWal() catch {};
            }
            return;
        }
        // Index loop: executing buffered commands that produced
        // no reply yet (QUIET v2, 32-command cap) re-queues the
        // conn, and those replies take the same barrier — the
        // barrier runs once per pass, and passes only repeat
        // while buffered work keeps producing replies.
        var pass: usize = 0;
        while (self.pending_sends.items.len > 0 and pass < 64) : (pass += 1) {
            var batch: std.ArrayList(*Conn) = .empty;
            std.mem.swap(std.ArrayList(*Conn), &batch, &self.pending_sends);
            defer batch.deinit(self.allocator);
            const barrier_seq = self.store.barrierSeq();
            const external_seq = self.store.externalWalSeq();
            const flush_result = if (self.round_durability >= 3)
                self.store.flushAndSyncWal()
            else if (self.round_durability >= 2 or
                barrier_seq != self.seen_barrier_seq or
                external_seq != self.seen_external_seq)
                self.store.flushWalForReplies()
            else blk: {
                self.store.syncWalIfDue() catch {};
                break :blk @as(anyerror!void, {});
            };
            self.round_durability = 0;
            self.seen_barrier_seq = barrier_seq;
            self.seen_external_seq = external_seq;
            flush_result catch {
                for (batch.items) |conn| {
                    if (conn.in_pending) self.closeConn(conn.fd);
                }
                continue;
            };
            for (batch.items) |conn| {
                if (!conn.in_pending) continue; // closed/reused
                conn.in_pending = false;
                if (conn.fd < 0 or conn.send_pending) continue;
                if (conn.unsent() > 0) {
                    if (conn.unsent() > read_pause_bytes)
                        self.pauseReads(conn);
                    self.submitSend(conn) catch self.closeConn(conn.fd);
                } else if (conn.close_after_send) {
                    self.closeConn(conn.fd);
                } else if (hasBufferedLine(conn)) {
                    // Buffered commands remain (32-cap / QUIET):
                    // execute now instead of stalling until the
                    // client happens to send more bytes.
                    if (!self.executeBuffered(conn)) {
                        self.closeConn(conn.fd);
                        continue;
                    }
                    self.queuePendingSend(conn);
                } else {
                    if (conn.read_paused and conn.unsent() < read_resume_bytes)
                        conn.read_paused = false;
                    self.submitRecv(conn);
                }
            }
        }
        // Pass cap hit with work still queued: leave it pending;
        // the next batch's flush (timeout/push/recv CQE) resumes.
        // Replies are never sent without their barrier.
    }

    fn liveConn(self: *UringServer, fd: sys.fd_t, gen: u32) ?*Conn {
        const conn = self.conns.get(fd) orelse return null;
        if (conn.gen & gen_mask != gen) return null;
        return conn;
    }

    fn onAccept(self: *UringServer, cqe: linux.io_uring_cqe) void {
        if (cqe.flags & linux.IORING_CQE_F_MORE == 0)
            self.accept_armed = false;
        const res = cqe.res;
        if (res < 0) {
            switch (cqe.err()) {
                .INVAL, .OPNOTSUPP => {
                    if (self.multishot_accept) {
                        // Pre-5.19 kernel: single-shot accept.
                        self.multishot_accept = false;
                        self.submitAccept();
                        return;
                    }
                },
                .MFILE, .NFILE => {
                    // Out of fds: re-arming spins on error CQEs.
                    // closeConn re-arms when an fd frees up.
                    self.accept_fd_blocked = true;
                    return;
                },
                else => {},
            }
            std.debug.print("uring: accept failed: {}\n", .{cqe.err()});
            self.submitAccept();
            return;
        }
        const conn_fd: sys.fd_t = @intCast(res);
        const conn = self.allocConn() catch {
            sys.close(conn_fd);
            self.submitAccept();
            return;
        };
        const gen = conn.gen;
        const line_buf = conn.line_buf;
        const out_buf = conn.out_buf;
        conn.* = .{ .fd = conn_fd, .gen = gen, .line_buf = line_buf, .out_buf = out_buf };
        conn.line_buf.clearRetainingCapacity();
        conn.out_buf.clearRetainingCapacity();
        self.conns.put(conn_fd, conn) catch {
            sys.close(conn_fd);
            conn.fd = -1;
            if (self.pool.items.len < max_pooled_conns)
                self.pool.append(self.allocator, conn) catch {};
            self.submitAccept();
            return;
        };
        self.submitRecv(conn);
        self.submitAccept();
    }

    fn onRecv(self: *UringServer, cqe: linux.io_uring_cqe) void {
        const fd = decodeFd(cqe.user_data);
        const gen = decodeGen(cqe.user_data);
        const more = cqe.flags & linux.IORING_CQE_F_MORE != 0;
        const conn = self.liveConn(fd, gen);
        if (conn) |c| {
            if (!more) c.recv_armed = false;
        }
        // Return the provided buffer on every path, including
        // stale-generation CQEs: leaking ring buffers starves
        // every other connection into ENOBUFS.
        const has_buffer = cqe.flags & linux.IORING_CQE_F_BUFFER != 0;
        defer if (has_buffer) {
            var put_cqe = cqe;
            if (put_cqe.res < 0) put_cqe.res = 0;
            self.buf_group.put(put_cqe) catch {};
        };
        const c = conn orelse return; // stale fd/gen: dropped
        if (cqe.res == 0) {
            self.closeConn(fd); // peer EOF
            return;
        }
        if (cqe.res < 0) {
            switch (cqe.err()) {
                .NOBUFS => {
                    // Ring exhausted by this batch; re-arm after
                    // the batch returns its buffers.
                    if (!c.recv_starved) {
                        c.recv_starved = true;
                        self.starved.append(self.allocator, c) catch {
                            c.recv_starved = false;
                            self.closeConn(fd);
                        };
                    }
                },
                .CANCELED => {}, // backpressure pause landed
                .INVAL, .OPNOTSUPP => {
                    if (self.multishot_recv) {
                        // Pre-6.0 kernel: single-shot PBUF recv.
                        self.multishot_recv = false;
                        self.submitRecv(c);
                    } else {
                        self.closeConn(fd);
                    }
                },
                else => self.closeConn(fd),
            }
            return;
        }
        const data = self.buf_group.get(cqe) catch {
            self.closeConn(fd);
            return;
        };
        if (c.close_after_send) {
            // QUIT / line-too-long already queued: drop input,
            // never execute past the close.
            c.line_buf.clearRetainingCapacity();
            return;
        }
        c.line_buf.appendSlice(self.allocator, data) catch {
            self.closeConn(fd);
            return;
        };
        if (c.line_buf.items.len > protocol_v2.max_frame_body + 12) {
            self.closeConn(fd);
            return;
        }
        if (c.send_pending or c.read_paused) {
            // Stash only: executing would append to out_buf
            // while a send SQE points into it (or deepen the
            // backpressure that paused reads). The send drain
            // executes buffered commands.
            return;
        }
        if (!self.executeBuffered(c)) {
            self.closeConn(fd);
            return;
        }
        if (c.unsent() > read_pause_bytes) self.pauseReads(c);
        self.queuePendingSend(c);
        // Single-shot mode: re-arm for the next chunk now.
        // Multishot stays armed (recv_armed still true).
        self.submitRecv(c);
    }

    fn onSend(self: *UringServer, cqe: linux.io_uring_cqe) void {
        const fd = decodeFd(cqe.user_data);
        const gen = decodeGen(cqe.user_data);
        const conn = self.liveConn(fd, gen) orelse return;
        if (cqe.res < 0) {
            self.closeConn(fd);
            return;
        }
        conn.send_off += @intCast(cqe.res);
        conn.send_pending = false;
        self.pushOutSent(fd, gen, @intCast(cqe.res));
        if (conn.unsent() > 0) {
            // Partial send: remainder via the batch path (it
            // re-checks the WAL barrier before sending).
            self.queuePendingSend(conn);
            return;
        }
        self.shrinkBuf(&conn.out_buf);
        conn.send_off = 0;
        if (conn.close_after_send) {
            self.closeConn(fd);
            return;
        }
        if (conn.read_paused) conn.read_paused = false;
        if (hasBufferedLine(conn)) {
            if (!self.executeBuffered(conn)) {
                self.closeConn(fd);
                return;
            }
            if (conn.unsent() > read_pause_bytes) self.pauseReads(conn);
            self.queuePendingSend(conn);
        }
        self.submitRecv(conn);
    }

    /// Run the event loop forever. Prints the listening line first
    /// (worker 0 only in multi mode; caller prints the summary).
    pub fn run(self: *UringServer, port: u16) !void {
        // init returned this server by value; re-aim the buffer
        // group's ring pointer at the ring's final address.
        self.buf_group.ring = &self.ring;
        self.submitAccept();
        if (self.worker_id == 0) {
            std.debug.print("listening on 0.0.0.0:{d}\n", .{port});
            std.debug.print(
                "net: io_uring path active (pbuf ring {d}x{d}B, multishot recv/accept)\n",
                .{ pbuf_count, pbuf_size },
            );
        }

        var cqes: [1024]linux.io_uring_cqe = undefined;
        while (true) {
            self.maybeSubmitWalTimeout();
            // One io_uring_enter submits every queued SQE (accepts,
            // recvs, sends from last batch) and waits for >=1 CQE.
            _ = self.ring.submit_and_wait(1) catch |err| {
                std.debug.print("uring: submit_and_wait failed: {}\n", .{err});
                continue;
            };
            const n = self.ring.copy_cqes(&cqes, 0) catch |err| {
                std.debug.print("uring: copy_cqes failed: {}\n", .{err});
                continue;
            };
            for (cqes[0..n]) |cqe| {
                switch (decodeOp(cqe.user_data)) {
                    .accept => self.onAccept(cqe),
                    .recv => self.onRecv(cqe),
                    .send => self.onSend(cqe),
                    .cancel => {},
                    .timeout => {
                        self.timeout_pending = false;
                        self.store.syncWalIfDue() catch {};
                    },
                }
            }
            self.flushPendingSends();
            // ENOBUFS re-arms: this batch's buffers are back in
            // the ring now, so re-armed recvs can select one.
            if (self.starved.items.len > 0) {
                var retry: std.ArrayList(*Conn) = .empty;
                std.mem.swap(std.ArrayList(*Conn), &retry, &self.starved);
                defer retry.deinit(self.allocator);
                for (retry.items) |conn| {
                    const live = conn.fd >= 0 and
                        self.conns.get(conn.fd) == conn;
                    conn.recv_starved = false;
                    if (live) self.submitRecv(conn);
                }
            }
            self.store.syncWalIfDue() catch {};
        }
    }
};

/// Multi-reactor io_uring: `workers` rings on SO_REUSEPORT, one
/// thread each, sharded store under shard mutexes (same model as
/// epoll serveMulti). Setup failure returns before any thread
/// starts so the caller can fall back to epoll; a reactor failure
/// after start is fatal to the process.
pub fn serveUringMulti(
    allocator: std.mem.Allocator,
    store: *Store,
    port: u16,
    workers: usize,
) !void {
    std.debug.assert(workers > 1);
    const servers = try allocator.alloc(UringServer, workers);
    defer allocator.free(servers);
    var initialized: usize = 0;
    defer for (servers[0..initialized]) |*server| server.deinit();
    for (servers, 0..) |*server, i| {
        server.* = try UringServer.initOptions(allocator, store, port, .{
            .reuse_port = true,
            .worker_id = @intCast(i),
        });
        initialized += 1;
    }
    std.debug.print(
        "net: io_uring multi-reactor path active ({d} workers, SO_REUSEPORT, sharded store)\n",
        .{workers},
    );
    const threads = try allocator.alloc(std.Thread, workers - 1);
    defer allocator.free(threads);
    var spawned: usize = 0;
    for (threads, 1..) |*thread, i| {
        thread.* = std.Thread.spawn(.{}, uringReactorMain, .{ &servers[i], port }) catch |err| {
            std.debug.print("uring: cannot spawn reactor {d}: {}; exiting\n", .{ i, err });
            std.process.exit(1);
        };
        spawned += 1;
    }
    uringReactorMain(&servers[0], port);
    for (threads[0..spawned]) |thread| thread.join();
}

fn uringReactorMain(server: *UringServer, port: u16) void {
    server.run(port) catch |err| {
        std.debug.print(
            "uring: reactor {d} failed: {}; exiting\n",
            .{ server.worker_id, err },
        );
        std.process.exit(1);
    };
}

test "uring: userData roundtrip carries op, gen, fd" {
    const ud = userData(.recv, 12345, 7);
    try std.testing.expectEqual(Op.recv, decodeOp(ud));
    try std.testing.expectEqual(@as(u32, 7), decodeGen(ud));
    try std.testing.expectEqual(@as(i32, 12345), decodeFd(ud));
    // Same fd, next generation: a stale CQE must not match.
    try std.testing.expect(userData(.recv, 12345, 7) != userData(.recv, 12345, 8));
}

test "uring: pbuf ring shape is power-of-two and batch-sized" {
    try std.testing.expect(std.math.isPowerOfTwo(pbuf_count));
    // Ring memory per reactor stays a small fixed cost, not
    // per-connection: 2 MiB at the current shape.
    try std.testing.expectEqual(@as(usize, 2 * 1024 * 1024), @as(usize, pbuf_count) * pbuf_size);
    try std.testing.expect(@sizeOf(Conn) <= 112);
}
