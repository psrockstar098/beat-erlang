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
//! A single-threaded event loop per ring on `std.os.linux.IoUring`:
//! accept -> recv -> execute -> send, all as SQEs, completions drained
//! with `copy_cqes`. One `Conn` per fd; the recv buffer and the pending
//! send buffer live in the Conn until their CQEs land, so no buffer is
//! ever reused while the kernel still owns it.
//!
//! `CRASH` closes just that connection (the "actor" dies) and the loop
//! keeps serving everyone else. A partial send is re-submitted from its
//! offset. `UringServer.init` returns an error when io_uring cannot be
//! created (seccomp, old kernel, ...), and the caller falls back to
//! the epoll event loop. Replies use the same allocation-light
//! executeInto path and WAL group-commit barrier as epoll.

const std = @import("std");
const posix = std.posix;
const linux = std.os.linux;
const sys = @import("sys.zig");
const IoUring = linux.IoUring;
const kv_mod = @import("kv.zig");
const simd_mod = @import("simd.zig");
const protocol_v2 = @import("protocol_v2.zig");

const Store = kv_mod.Store;

const Op = enum(u32) { accept = 1, recv = 2, send = 3, timeout = 4 };

fn userData(op: Op, fd: i32) u64 {
    return (@as(u64, @backingInt(op)) << 32) | @as(u32, @bitCast(fd));
}

const Conn = struct {
    fd: sys.fd_t,
    recv_buf: [2048]u8 = undefined,
    line_buf: std.ArrayList(u8),
    out_buf: std.ArrayList(u8),
    send_off: usize = 0,
    send_pending: bool = false,
    close_after_send: bool = false,
    /// In this batch's pending-send list (dedupe + stale-entry guard).
    in_pending: bool = false,
    /// Protocol v2 state (null until first v2 byte / HELLO 2).
    mode: enum { undecided, v1, v2 } = .undecided,
    v2_conn: ?*protocol_v2.Conn = null,
    v2_ctx: ?*UringConnCtx = null,
    gen: u64 = 0,
};

/// Sink-factory context for one v2 connection on this ring.
const UringConnCtx = struct {
    server: *UringServer,
    fd: sys.fd_t,
    gen: u64,

    fn createSink(ctx: *anyopaque, allocator: std.mem.Allocator) anyerror!protocol_v2.Sink {
        const self: *UringConnCtx = @ptrCast(@alignCast(ctx));
        const sub = try allocator.create(UringSubCtx);
        sub.* = .{ .server = self.server, .fd = self.fd, .gen = self.gen };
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
    gen: u64,
    refs: std.atomic.Value(u32) = .init(1),
    queued_bytes: std.atomic.Value(usize) = .init(0),
    active: std.atomic.Value(bool) = .init(true),

    fn retain(ctx: *anyopaque) void {
        const self: *UringSubCtx = @ptrCast(@alignCast(ctx));
        _ = self.refs.fetchAdd(1, .monotonic);
    }
    fn release(ctx: *anyopaque) void {
        const self: *UringSubCtx = @ptrCast(@alignCast(ctx));
        if (self.refs.fetchSub(1, .acq_rel) == 1)
            self.server.allocator.destroy(self);
    }
    fn deactivate(ctx: *anyopaque) void {
        const self: *UringSubCtx = @ptrCast(@alignCast(ctx));
        self.active.store(false, .release);
    }
    fn deliver(ctx: *anyopaque, frame: []const u8) bool {
        const self: *UringSubCtx = @ptrCast(@alignCast(ctx));
        if (!self.active.load(.acquire)) return false;
        if (self.queued_bytes.load(.monotonic) + frame.len >
            protocol_v2.push_queue_bytes)
        {
            // Slow subscriber: disconnect (spec 8), once.
            if (self.active.swap(false, .acq_rel)) {
                const empty = self.server.allocator.alloc(u8, 0) catch return false;
                retain(self);
                self.server.enqueuePush(.{
                    .fd = self.fd,
                    .gen = self.gen,
                    .bytes = empty,
                    .sub = self,
                    .close_conn = true,
                });
            }
            return false;
        }
        const bytes = self.server.allocator.dupe(u8, frame) catch return false;
        _ = self.queued_bytes.fetchAdd(frame.len, .monotonic);
        retain(self);
        self.server.enqueuePush(.{ .fd = self.fd, .gen = self.gen, .bytes = bytes, .sub = self });
        return true;
    }
};

const PushMsg = struct {
    fd: sys.fd_t,
    gen: u64,
    bytes: []u8,
    sub: *UringSubCtx,
    close_conn: bool = false,
};

pub const UringServer = struct {
    allocator: std.mem.Allocator,
    store: *Store,
    ring: IoUring,
    listen_fd: sys.fd_t,
    conns: std.AutoHashMap(sys.fd_t, *Conn),
    pool: std.ArrayList(*Conn) = .empty,
    /// Conns with replies queued this CQE batch; sent after the
    /// batch's single WAL barrier. Retained across batches.
    pending_sends: std.ArrayList(*Conn) = .empty,
    worker_id: u32 = 0,
    /// v2 push inbox (any thread -> this ring). Drained in
    /// flushPendingSends so pushes append after queued replies
    /// and never while a send SQE owns out_buf. A 2 ms timeout
    /// SQE polls it while v2 connections exist (no eventfd
    /// poll SQE in this ring yet).
    push_mutex: sys.Mutex = .{},
    push_inbox: std.ArrayList(PushMsg) = .empty,
    v2_conn_count: usize = 0,
    need_fsync: bool = false,
    timeout_pending: bool = false,
    timeout_ts: linux.kernel_timespec = .{ .sec = 0, .nsec = 2_000_000 },
    crashes: std.atomic.Value(u64) = .init(0),

    /// Create the listen socket and the ring. Fails when io_uring is
    /// unavailable — the caller must fall back to the threaded server.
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
        // Inherited by accepted sockets: no per-accept setsockopt,
        // small kernel buffers (same reasoning as event_loop pass 6).
        sys.setTcpNoDelay(fd);
        posix.setsockopt(fd, posix.SOL.SOCKET, posix.SO.RCVBUF, &std.mem.toBytes(@as(c_int, 16 * 1024))) catch {};
        posix.setsockopt(fd, posix.SOL.SOCKET, posix.SO.SNDBUF, &std.mem.toBytes(@as(c_int, 16 * 1024))) catch {};
        const addr = sys.ipv4Any(port);
        try sys.bind(fd, @ptrCast(&addr), @sizeOf(sys.SockaddrIn));
        try sys.listen(fd, 65535);

        var ring = IoUring.init(8192, 0) catch |err| {
            sys.close(fd);
            return err;
        };
        errdefer ring.deinit();

        return .{
            .allocator = allocator,
            .store = store,
            .ring = ring,
            .listen_fd = fd,
            .conns = std.AutoHashMap(sys.fd_t, *Conn).init(allocator),
            .worker_id = opts.worker_id,
        };
    }

    pub fn deinit(self: *UringServer) void {
        for (self.push_inbox.items) |msg| {
            self.allocator.free(msg.bytes);
            UringSubCtx.release(msg.sub);
        }
        self.push_inbox.deinit(self.allocator);
        var it = self.conns.valueIterator();
        while (it.next()) |conn| {
            sys.close(conn.*.fd);
            if (conn.*.v2_conn) |v2| v2.deinit();
            if (conn.*.v2_ctx) |ctx| self.allocator.destroy(ctx);
            conn.*.line_buf.deinit(self.allocator);
            conn.*.out_buf.deinit(self.allocator);
            self.allocator.destroy(conn.*);
        }
        self.conns.deinit();
        for (self.pool.items) |conn| {
            conn.line_buf.deinit(self.allocator);
            conn.out_buf.deinit(self.allocator);
            self.allocator.destroy(conn);
        }
        self.pool.deinit(self.allocator);
        self.pending_sends.deinit(self.allocator);
        self.ring.deinit();
        sys.close(self.listen_fd);
    }

    pub fn totalCrashes(self: *UringServer) u64 {
        return self.crashes.load(.monotonic);
    }

    fn submitAccept(self: *UringServer) !void {
        _ = self.ring.accept(userData(.accept, 0), self.listen_fd, null, null, 0) catch |err| {
            if (err == error.SubmissionQueueFull) {
                _ = try self.ring.submit();
                _ = try self.ring.accept(userData(.accept, 0), self.listen_fd, null, null, 0);
                return;
            }
            return err;
        };
    }

    fn submitRecv(self: *UringServer, conn: *Conn) !void {
        _ = self.ring.recv(userData(.recv, conn.fd), conn.fd, .{ .buffer = &conn.recv_buf }, 0) catch |err| {
            if (err == error.SubmissionQueueFull) {
                _ = try self.ring.submit();
                _ = try self.ring.recv(userData(.recv, conn.fd), conn.fd, .{ .buffer = &conn.recv_buf }, 0);
                return;
            }
            return err;
        };
    }

    fn submitSend(self: *UringServer, conn: *Conn) !void {
        const pending = conn.out_buf.items[conn.send_off..];
        std.debug.assert(pending.len > 0);
        _ = self.ring.send(userData(.send, conn.fd), conn.fd, pending, 0) catch |err| {
            if (err == error.SubmissionQueueFull) {
                _ = try self.ring.submit();
                _ = try self.ring.send(userData(.send, conn.fd), conn.fd, pending, 0);
                return;
            }
            return err;
        };
        conn.send_pending = true;
    }

    fn closeConn(self: *UringServer, fd: sys.fd_t) void {
        if (self.conns.fetchRemove(fd)) |kv| {
            const conn = kv.value;
            if (conn.v2_conn) |v2| {
                v2.deinit();
                conn.v2_conn = null;
                self.v2_conn_count -= 1;
            }
            if (conn.v2_ctx) |ctx| {
                self.allocator.destroy(ctx);
                conn.v2_ctx = null;
            }
            conn.mode = .undecided;
            conn.gen += 1;
            sys.close(conn.fd);
            conn.fd = -1;
            conn.line_buf.clearRetainingCapacity();
            conn.out_buf.clearRetainingCapacity();
            conn.send_off = 0;
            conn.send_pending = false;
            conn.close_after_send = false;
            conn.in_pending = false;
            if (self.pool.items.len < 8192) {
                self.pool.append(self.allocator, conn) catch {
                    conn.line_buf.deinit(self.allocator);
                    conn.out_buf.deinit(self.allocator);
                    self.allocator.destroy(conn);
                };
            } else {
                conn.line_buf.deinit(self.allocator);
                conn.out_buf.deinit(self.allocator);
                self.allocator.destroy(conn);
            }
        }
    }

    fn maybeSubmitWalTimeout(self: *UringServer) void {
        if (self.timeout_pending) return;
        if (!self.store.walHasUnsynced() and self.v2_conn_count == 0) return;
        _ = self.ring.timeout(
            userData(.timeout, 0),
            &self.timeout_ts,
            0,
            0,
        ) catch return;
        self.timeout_pending = true;
    }

    fn enqueuePush(self: *UringServer, msg: PushMsg) void {
        self.push_mutex.lock();
        defer self.push_mutex.unlock();
        self.push_inbox.append(self.allocator, msg) catch {
            self.allocator.free(msg.bytes);
            _ = msg.sub.queued_bytes.fetchSub(msg.bytes.len, .monotonic);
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
            if (msg.close_conn) {
                if (self.conns.get(msg.fd)) |conn| {
                    if (conn.gen == msg.gen) self.closeConn(msg.fd);
                }
                self.allocator.free(msg.bytes);
                _ = msg.sub.queued_bytes.fetchSub(msg.bytes.len, .monotonic);
                UringSubCtx.release(msg.sub);
                continue;
            }
            const conn = self.conns.get(msg.fd);
            const deliverable = msg.sub.active.load(.acquire) and
                conn != null and conn.?.gen == msg.gen;
            if (deliverable and conn.?.send_pending) {
                deferred.append(self.allocator, msg) catch {
                    self.allocator.free(msg.bytes);
                    _ = msg.sub.queued_bytes.fetchSub(msg.bytes.len, .monotonic);
                    UringSubCtx.release(msg.sub);
                };
                continue;
            }
            if (deliverable) {
                conn.?.out_buf.appendSlice(self.allocator, msg.bytes) catch {
                    self.closeConn(msg.fd);
                };
                if (self.conns.get(msg.fd)) |live| self.queuePendingSend(live);
            }
            self.allocator.free(msg.bytes);
            _ = msg.sub.queued_bytes.fetchSub(msg.bytes.len, .monotonic);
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
        ctx.* = .{ .server = self, .fd = conn.fd, .gen = conn.gen };
        conn.v2_ctx = ctx;
        conn.v2_conn = protocol_v2.Conn.initWithShard(
            self.allocator,
            protocol_v2.serverFor(self.store),
            false,
            .{ .ctx = ctx, .create_fn = UringConnCtx.createSink },
            self.worker_id,
        ) catch return false;
        self.v2_conn_count += 1;
        return true;
    }

    /// Process received bytes: split into lines, execute, queue replies.
    /// At most 32 commands are executed per completion for fairness;
    /// buffered lines continue after the queued replies are sent.
    /// Returns false when the connection must die (CRASH).
    fn onRecvData(self: *UringServer, conn: *Conn, data: []const u8) bool {
        conn.line_buf.appendSlice(self.allocator, data) catch return false;
        if (conn.mode == .undecided and conn.line_buf.items.len > 0) {
            const b = conn.line_buf.items[0];
            conn.mode = if ((b < 0x20 and b != '\r' and b != '\n') or b > 0x7e)
                .v2
            else
                .v1;
        }
        if (conn.mode == .v2) return self.onRecvDataV2(conn);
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
                return self.onRecvDataV2(conn);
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

    fn onRecvDataV2(self: *UringServer, conn: *Conn) bool {
        if (!self.ensureV2(conn)) return false;
        if (conn.line_buf.items.len > protocol_v2.max_frame_body + 12)
            return false;
        const result = conn.v2_conn.?.feedLimited(
            conn.line_buf.items,
            &conn.out_buf,
            sys.milliNow(),
            32,
        ) catch return false;
        if (result.required_durability >= 3) self.need_fsync = true;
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

    /// After a CQE batch: ONE WAL barrier for every queued reply,
    /// then queue every send SQE. The next loop iteration's single
    /// submit_and_wait enters the kernel once for all of them.
    fn flushPendingSends(self: *UringServer) void {
        self.drainPushes();
        if (self.pending_sends.items.len == 0) return;
        const flush_result = if (self.need_fsync)
            self.store.flushAndSyncWal()
        else
            self.store.flushWalForReplies();
        self.need_fsync = false;
        flush_result catch {
            // Durability barrier failed: no reply may go out.
            for (self.pending_sends.items) |conn| {
                if (conn.in_pending) self.closeConn(conn.fd);
            }
            self.pending_sends.clearRetainingCapacity();
            return;
        };
        for (self.pending_sends.items) |conn| {
            if (!conn.in_pending) continue; // closed/reused this batch
            conn.in_pending = false;
            if (conn.fd < 0 or conn.send_pending) continue;
            if (conn.send_off < conn.out_buf.items.len) {
                self.submitSend(conn) catch self.closeConn(conn.fd);
            } else if (conn.close_after_send) {
                self.closeConn(conn.fd);
            } else {
                self.submitRecv(conn) catch self.closeConn(conn.fd);
            }
        }
        self.pending_sends.clearRetainingCapacity();
    }

    /// Run the event loop forever. Prints the listening line first
    /// (worker 0 only in multi mode; caller prints the summary).
    pub fn run(self: *UringServer, port: u16) !void {
        try self.submitAccept();
        if (self.worker_id == 0) {
            std.debug.print("listening on 0.0.0.0:{d}\n", .{port});
            std.debug.print("net: io_uring path active\n", .{});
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
                const op: Op = @fromBackingInt(@intCast(@as(u32, @intCast(cqe.user_data >> 32))));
                const fd: sys.fd_t = @bitCast(@as(u32, @truncate(cqe.user_data)));
                const res = cqe.res;
                switch (op) {
                    .accept => {
                        if (res < 0) {
                            std.debug.print("uring: accept failed: {}\n", .{cqe.err()});
                            self.submitAccept() catch {};
                            continue;
                        }
                        const conn_fd: sys.fd_t = @intCast(res);
                        const conn = if (self.pool.pop()) |pooled| pooled else blk: {
                            const fresh = self.allocator.create(Conn) catch {
                                sys.close(conn_fd);
                                self.submitAccept() catch {};
                                continue;
                            };
                            fresh.* = .{
                                .fd = conn_fd,
                                .line_buf = .empty,
                                .out_buf = .empty,
                            };
                            break :blk fresh;
                        };
                        conn.fd = conn_fd;
                        conn.line_buf.clearRetainingCapacity();
                        conn.out_buf.clearRetainingCapacity();
                        conn.send_off = 0;
                        conn.send_pending = false;
                        conn.close_after_send = false;
                        conn.in_pending = false;
                        self.conns.put(conn_fd, conn) catch {
                            conn.line_buf.deinit(self.allocator);
                            conn.out_buf.deinit(self.allocator);
                            self.allocator.destroy(conn);
                            sys.close(conn_fd);
                            self.submitAccept() catch {};
                            continue;
                        };
                        self.submitRecv(conn) catch {
                            self.closeConn(conn_fd);
                        };
                        self.submitAccept() catch {};
                    },
                    .recv => {
                        const conn = self.conns.get(fd) orelse continue;
                        if (res <= 0) {
                            self.closeConn(fd);
                            continue;
                        }
                        if (!self.onRecvData(conn, conn.recv_buf[0..@intCast(res)])) {
                            self.closeConn(fd);
                            continue;
                        }
                        // Replies wait for the batch WAL barrier in
                        // flushPendingSends. No recv re-arm while a
                        // send will be in flight: appending to
                        // out_buf would dangle the kernel pointer.
                        if (!conn.send_pending) self.queuePendingSend(conn);
                    },
                    .send => {
                        const conn = self.conns.get(fd) orelse continue;
                        if (res < 0) {
                            self.closeConn(fd);
                            continue;
                        }
                        conn.send_off += @intCast(res);
                        conn.send_pending = false;
                        if (conn.send_off < conn.out_buf.items.len) {
                            // Partial send: remainder via batch path.
                            self.queuePendingSend(conn);
                        } else {
                            conn.out_buf.clearRetainingCapacity();
                            conn.send_off = 0;
                            if (conn.close_after_send) {
                                self.closeConn(fd);
                            } else if (hasBufferedLine(conn)) {
                                if (!self.onRecvData(conn, "")) {
                                    self.closeConn(fd);
                                    continue;
                                }
                                self.queuePendingSend(conn);
                            } else {
                                self.submitRecv(conn) catch {
                                    self.closeConn(fd);
                                };
                            }
                        }
                    },
                    .timeout => {
                        self.timeout_pending = false;
                        self.store.syncWalIfDue() catch {};
                    },
                }
            }
            self.flushPendingSends();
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

test "uring: userData roundtrip" {
    const ud = userData(.recv, 12345);
    try std.testing.expectEqual(@as(u32, 2), @as(u32, @intCast(ud >> 32)));
    try std.testing.expectEqual(@as(i32, 12345), @as(i32, @bitCast(@as(u32, @truncate(ud)))));
}
