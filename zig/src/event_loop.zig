//! Optimized epoll TCP server.
//!
//! This is the measured fallback when io_uring is unavailable (the
//! sandbox VM blocks `io_uring_setup` with EPERM). It replaces the old
//! thread-per-connection path with one nonblocking event loop:
//!
//! * no thread or 16 KiB read/write buffers per connection;
//! * connection objects and their input/output buffers are pooled and
//!   reused, so steady-state request handling does not allocate per op;
//! * ready connections are served round-robin with a per-connection
//!   command budget, so one pipelining client cannot monopolize the loop;
//! * replies are held until the WAL group-commit buffer has been
//!   written to the kernel (see wal.zig for the 2 ms fdatasync window);
//! * output backpressure pauses reads instead of buffering without bound.
//!
//! A connection is a small state machine here rather than an OS thread.
//! `CRASH` destroys only that connection state; the loop and every other
//! connection keep serving.

const std = @import("std");
const posix = std.posix;
const sys = @import("sys.zig");
const kv_mod = @import("kv.zig");
const simd_mod = @import("simd.zig");

const Store = kv_mod.Store;

// Batch limits sized so sweeping 20k-100k ready connections takes
// a handful of loop rounds, not dozens (each round pays epoll_wait
// + WAL flush + send pass). The per-connection cap of 32 is the
// fairness guard: one pipelining client still cannot monopolize.
const max_events = 4096;
const max_accepts_per_round = 512;
const max_conn_visits_per_round = 8192;
const max_commands_per_conn_round = 32;
const max_commands_per_round = 32768;
const max_send_per_conn_round = 64 * 1024;
const max_line_len = 8192;
const read_pause_bytes = 1024 * 1024;
const read_resume_bytes = 256 * 1024;
const max_pooled_conns = 8192;
/// Idle connections hold no heap I/O buffers: drained in/out buffers
/// go back to this bounded pool and are re-obtained on next use, so
/// RSS scales with active connections, not held ones. Oversized
/// buffers (backpressure) are freed instead of pooled.
const max_pooled_bufs = 1024;
const max_pooled_buf_bytes = 128 * 1024;

const Conn = struct {
    fd: sys.fd_t = -1,
    in_buf: std.ArrayList(u8) = .empty,
    /// Consumed prefix of in_buf. Lines are executed in place and
    /// the offset advances; the buffer is compacted only when the
    /// offset grows large, instead of memmoving the remainder after
    /// every command.
    in_off: usize = 0,
    out_buf: std.ArrayList(u8) = .empty,
    out_off: usize = 0,
    /// Epoll interest mask currently registered with the kernel.
    /// updateInterest skips the epoll_ctl syscall when the desired
    /// mask is unchanged (the common case: a reply that sends in
    /// full leaves interest at IN|RDHUP).
    interest: u32 = 0,
    /// Index into EpollServer.conns for O(1) swap-removal.
    list_idx: usize = 0,
    close_after_send: bool = false,
    read_paused: bool = false,
    queued: bool = false,
    dirty: bool = false,
    dead: bool = false,
    /// Intrusive list for conns whose dead-list append failed (OOM):
    /// kept alive (dead=true, fd closed) until deinit so ready/dirty
    /// queues never dereference recycled/freed memory.
    orphan_next: ?*Conn = null,

    fn reset(self: *Conn, fd: sys.fd_t) void {
        self.fd = fd;
        self.in_buf.clearRetainingCapacity();
        self.in_off = 0;
        self.out_buf.clearRetainingCapacity();
        self.out_off = 0;
        self.interest = 0;
        self.close_after_send = false;
        self.read_paused = false;
        self.queued = false;
        self.dirty = false;
        self.dead = false;
    }

    fn pendingOut(self: *const Conn) usize {
        return self.out_buf.items.len - self.out_off;
    }
};

pub const EpollServer = struct {
    allocator: std.mem.Allocator,
    store: *Store,
    epoll_fd: sys.fd_t,
    listen_fd: sys.fd_t,
    /// Live connections. Only iterated at deinit and swap-removed
    /// on close, so an array beats a hash map here: no hashing on
    /// accept/close and less memory per connection.
    conns: std.ArrayList(*Conn) = .empty,
    pool: std.ArrayList(*Conn) = .empty,
    ready: std.ArrayList(*Conn) = .empty,
    ready_head: usize = 0,
    dirty: std.ArrayList(*Conn) = .empty,
    dead: std.ArrayList(*Conn) = .empty,
    orphans: ?*Conn = null,
    buf_pool: std.ArrayList(std.ArrayList(u8)) = .empty,
    /// Heap-allocated: 4096 epoll events do not belong on the stack.
    events: []sys.EpollEvent,
    crashes: std.atomic.Value(u64) = .init(0),

    pub fn init(allocator: std.mem.Allocator, store: *Store, port: u16) !EpollServer {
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
        const addr = sys.ipv4Any(port);
        try sys.bind(listen_fd, @ptrCast(&addr), @sizeOf(sys.SockaddrIn));
        try sys.listen(listen_fd, 4096);

        const epoll_fd = try sys.epollCreate();
        errdefer sys.close(epoll_fd);
        const events = try allocator.alloc(sys.EpollEvent, max_events);
        errdefer allocator.free(events);
        var event = sys.EpollEvent{
            .events = sys.EPOLL.IN,
            .data = .{ .ptr = 0 },
        };
        try sys.epollCtl(epoll_fd, sys.EPOLL.CTL_ADD, listen_fd, &event);

        return .{
            .allocator = allocator,
            .store = store,
            .epoll_fd = epoll_fd,
            .listen_fd = listen_fd,
            .events = events,
        };
    }

    pub fn deinit(self: *EpollServer) void {
        for (self.conns.items) |conn| {
            sys.close(conn.fd);
            conn.in_buf.deinit(self.allocator);
            conn.out_buf.deinit(self.allocator);
            self.allocator.destroy(conn);
        }
        self.conns.deinit(self.allocator);
        for (self.pool.items) |conn| {
            conn.in_buf.deinit(self.allocator);
            conn.out_buf.deinit(self.allocator);
            self.allocator.destroy(conn);
        }
        self.pool.deinit(self.allocator);
        self.ready.deinit(self.allocator);
        self.dirty.deinit(self.allocator);
        // Conns still on the dead list (run() exited via error before
        // recycleDead) and OOM orphans are in neither conns nor pool.
        for (self.dead.items) |conn| {
            conn.in_buf.deinit(self.allocator);
            conn.out_buf.deinit(self.allocator);
            self.allocator.destroy(conn);
        }
        self.dead.deinit(self.allocator);
        var orphan = self.orphans;
        while (orphan) |conn| {
            orphan = conn.orphan_next;
            conn.in_buf.deinit(self.allocator);
            conn.out_buf.deinit(self.allocator);
            self.allocator.destroy(conn);
        }
        for (self.buf_pool.items) |*buf| buf.deinit(self.allocator);
        self.buf_pool.deinit(self.allocator);
        self.allocator.free(self.events);
        sys.close(self.listen_fd);
        sys.close(self.epoll_fd);
    }

    pub fn totalCrashes(self: *EpollServer) u64 {
        return self.crashes.load(.monotonic);
    }

    fn obtainConn(self: *EpollServer, fd: sys.fd_t) !*Conn {
        const conn = if (self.pool.pop()) |pooled| pooled else blk: {
            const fresh = try self.allocator.create(Conn);
            fresh.* = .{}; // create() does not apply field defaults
            break :blk fresh;
        };
        std.valgrind.memcheck.makeMemDefined(conn.in_buf.allocatedSlice());
        std.valgrind.memcheck.makeMemDefined(conn.out_buf.allocatedSlice());
        conn.reset(fd);
        return conn;
    }

    /// Take a drained buffer from the pool (or an empty one). Pooled
    /// buffers were marked undefined on release; mark defined again
    /// so memcheck catches use-after-recycle, not legitimate reuse.
    fn obtainBuf(self: *EpollServer) std.ArrayList(u8) {
        var buf = self.buf_pool.pop() orelse return .empty;
        std.valgrind.memcheck.makeMemDefined(buf.allocatedSlice());
        return buf;
    }

    /// Return a drained buffer to the bounded pool. The caller must
    /// have consumed/reset it; contents are discarded.
    fn releaseBuf(self: *EpollServer, buf: *std.ArrayList(u8)) void {
        if (buf.capacity == 0) return;
        if (buf.capacity > max_pooled_buf_bytes or
            self.buf_pool.items.len >= max_pooled_bufs)
        {
            buf.deinit(self.allocator);
            buf.* = .empty;
            return;
        }
        buf.clearRetainingCapacity();
        std.valgrind.memcheck.makeMemUndefined(buf.allocatedSlice());
        self.buf_pool.append(self.allocator, buf.*) catch {
            buf.deinit(self.allocator);
        };
        buf.* = .empty;
    }

    fn ensureInBuf(self: *EpollServer, conn: *Conn) void {
        if (conn.in_buf.capacity == 0) conn.in_buf = self.obtainBuf();
    }

    fn ensureOutBuf(self: *EpollServer, conn: *Conn) void {
        if (conn.out_buf.capacity == 0) conn.out_buf = self.obtainBuf();
    }

    fn recycleConn(self: *EpollServer, conn: *Conn) void {
        // Valgrind annotations (no-ops unless running under
        // valgrind): pooled buffers become undefined on recycle and
        // defined again on obtain, so a use-after-recycle read is
        // caught by memcheck instead of silently reading stale data.
        conn.fd = -1;
        // Buffers go to the shared pool, not with the pooled conn:
        // 8192 pooled conns retaining buffers would defeat the pool.
        self.releaseBuf(&conn.in_buf);
        conn.in_off = 0;
        self.releaseBuf(&conn.out_buf);
        conn.out_off = 0;
        conn.interest = 0;
        conn.close_after_send = false;
        conn.read_paused = false;
        conn.queued = false;
        conn.dirty = false;
        conn.dead = false;
        if (self.pool.items.len < max_pooled_conns) {
            self.pool.append(self.allocator, conn) catch {
                conn.in_buf.deinit(self.allocator);
                conn.out_buf.deinit(self.allocator);
                self.allocator.destroy(conn);
            };
        } else {
            conn.in_buf.deinit(self.allocator);
            conn.out_buf.deinit(self.allocator);
            self.allocator.destroy(conn);
        }
    }

    fn markDead(self: *EpollServer, conn: *Conn) void {
        if (conn.dead) return;
        conn.dead = true;
        // Swap-remove from the live list in O(1).
        const last = self.conns.pop().?;
        if (last != conn) {
            self.conns.items[conn.list_idx] = last;
            last.list_idx = conn.list_idx;
        }
        sys.epollCtl(self.epoll_fd, sys.EPOLL.CTL_DEL, conn.fd, null) catch {};
        sys.close(conn.fd);
        conn.fd = -1;
        self.dead.append(self.allocator, conn) catch {
            // OOM: do NOT recycle here. conn may still sit in the
            // ready/dirty queues for this round; recycling would set
            // dead=false (or free it) under those queues. Park it on
            // the orphan list, dead=true, until deinit.
            conn.orphan_next = self.orphans;
            self.orphans = conn;
        };
    }

    fn recycleDead(self: *EpollServer) void {
        for (self.dead.items) |conn| self.recycleConn(conn);
        self.dead.clearRetainingCapacity();
    }

    fn queueReady(self: *EpollServer, conn: *Conn) void {
        if (conn.dead or conn.queued) return;
        conn.queued = true;
        self.ready.append(self.allocator, conn) catch {
            conn.queued = false;
            self.markDead(conn);
        };
    }

    fn markDirty(self: *EpollServer, conn: *Conn) void {
        if (conn.dead or conn.dirty or conn.pendingOut() == 0) return;
        conn.dirty = true;
        self.dirty.append(self.allocator, conn) catch {
            conn.dirty = false;
            self.markDead(conn);
        };
    }

    fn updateInterest(self: *EpollServer, conn: *Conn) void {
        if (conn.dead) return;
        var events: u32 = sys.EPOLL.RDHUP;
        if (!conn.read_paused and !conn.close_after_send) {
            events |= sys.EPOLL.IN;
        }
        if (conn.pendingOut() > 0) events |= sys.EPOLL.OUT;
        if (events == conn.interest) return;
        var event = sys.EpollEvent{
            .events = events,
            .data = .{ .ptr = @intFromPtr(conn) },
        };
        sys.epollCtl(
            self.epoll_fd,
            sys.EPOLL.CTL_MOD,
            conn.fd,
            &event,
        ) catch {
            self.markDead(conn);
            return;
        };
        conn.interest = events;
    }

    fn acceptReady(self: *EpollServer) void {
        var accepted: usize = 0;
        while (accepted < max_accepts_per_round) : (accepted += 1) {
            const fd = sys.accept4(
                self.listen_fd,
                posix.SOCK.NONBLOCK | posix.SOCK.CLOEXEC,
            ) catch |err| {
                if (err == error.WouldBlock) return;
                std.debug.print("epoll: accept failed: {}\n", .{err});
                return;
            };
            sys.setTcpNoDelay(fd);
            const conn = self.obtainConn(fd) catch {
                sys.close(fd);
                continue;
            };
            conn.list_idx = self.conns.items.len;
            self.conns.append(self.allocator, conn) catch {
                sys.close(fd);
                self.recycleConn(conn);
                continue;
            };
            var event = sys.EpollEvent{
                .events = sys.EPOLL.IN | sys.EPOLL.RDHUP,
                .data = .{ .ptr = @intFromPtr(conn) },
            };
            sys.epollCtl(self.epoll_fd, sys.EPOLL.CTL_ADD, fd, &event) catch {
                self.markDead(conn);
                continue;
            };
            conn.interest = event.events;
        }
    }

    /// Process at most the fairness budget for one connection. Returns
    /// the number of commands executed. If work remains, the caller
    /// requeues the connection at the tail of the ready queue.
    fn processConn(self: *EpollServer, conn: *Conn) usize {
        var commands: usize = 0;
        // Level-triggered epoll re-notifies while data remains, so
        // one recv per visit is enough unless it filled the whole
        // spare capacity (more may already be queued). The old loop
        // recv'd again after every command and always collected a
        // WouldBlock, because the client waits for the reply: one
        // wasted syscall per request.
        var may_recv = true;
        while (commands < max_commands_per_conn_round) {
            if (conn.dead or conn.close_after_send) break;

            const buffered = conn.in_buf.items[conn.in_off..];
            if (simd_mod.indexOfNewline(buffered)) |nl| {
                const line = buffered[0..nl];
                self.ensureOutBuf(conn);
                const result = blk: { break :blk self.store.executeInto(line, &conn.out_buf) catch |err| {
                    if (err == error.ActorCrashed) {
                        _ = self.crashes.fetchAdd(1, .monotonic);
                        std.debug.print(
                            "epoll: connection actor crashed (fd {d}); server continues\n",
                            .{conn.fd},
                        );
                        self.markDead(conn);
                        return commands;
                    }
                    conn.out_buf.appendSlice(
                        self.allocator,
                        "-ERR internal error\n",
                    ) catch {
                        self.markDead(conn);
                        return commands;
                    };
                    break :blk kv_mod.Store.ExecuteResult.replied;
                };
                };
                // Advance the consumption offset; compact only when
                // the dead prefix is large or the buffer drained.
                conn.in_off += nl + 1;
                if (conn.in_off == conn.in_buf.items.len) {
                    // Drained: idle conns hold no heap buffer. The
                    // recv path re-obtains from the pool if more
                    // pipelined data is already queued.
                    self.releaseBuf(&conn.in_buf);
                    conn.in_off = 0;
                } else if (conn.in_off >= 4096) {
                    const rest = conn.in_buf.items[conn.in_off..];
                    std.mem.copyForwards(u8, conn.in_buf.items[0..rest.len], rest);
                    conn.in_buf.shrinkRetainingCapacity(rest.len);
                    conn.in_off = 0;
                }
                commands += 1;
                self.markDirty(conn);
                if (result == .quit) {
                    // No updateInterest: sendDirty sends +BYE and
                    // markDead does CTL_DEL; on WouldBlock sendDirty
                    // calls updateInterest itself. A MOD here would
                    // be a wasted syscall per QUIT.
                    conn.close_after_send = true;
                    break;
                }
                continue;
            }

            if (buffered.len > max_line_len) {
                self.ensureOutBuf(conn);
                conn.out_buf.appendSlice(
                    self.allocator,
                    "-ERR line too long\n",
                ) catch {
                    self.markDead(conn);
                    return commands;
                };
                self.releaseBuf(&conn.in_buf);
                conn.in_off = 0;
                conn.close_after_send = true;
                self.markDirty(conn);
                break;
            }

            if (conn.read_paused or !may_recv) break;
            // Recv directly into the buffer's spare capacity: no
            // scratch copy. Drained buffers were released to the
            // pool, so re-obtain one before recv.
            self.ensureInBuf(conn);
            conn.in_buf.ensureUnusedCapacity(self.allocator, 256) catch {
                self.markDead(conn);
                return commands;
            };
            const spare = conn.in_buf.allocatedSlice()[conn.in_buf.items.len..];
            const n = sys.recv(conn.fd, spare, 0) catch |err| {
                if (err == error.WouldBlock) break;
                self.markDead(conn);
                return commands;
            };
            if (n == 0) {
                self.markDead(conn);
                return commands;
            }
            conn.in_buf.items.len += n;
            may_recv = n == spare.len;
            // Loop to extract complete lines.
        }

        if (!conn.dead and conn.pendingOut() > read_pause_bytes and
            !conn.read_paused)
        {
            conn.read_paused = true;
            self.updateInterest(conn);
        }
        return commands;
    }

    fn hasBufferedLine(conn: *const Conn) bool {
        return simd_mod.indexOfNewline(conn.in_buf.items[conn.in_off..]) != null;
    }

    fn processReady(self: *EpollServer) !void {
        var visits: usize = 0;
        var commands: usize = 0;
        while (self.ready_head < self.ready.items.len and
            visits < max_conn_visits_per_round and
            commands < max_commands_per_round)
        {
            const conn = self.ready.items[self.ready_head];
            self.ready_head += 1;
            conn.queued = false;
            if (conn.dead) continue;
            visits += 1;
            commands += self.processConn(conn);
            // Fairness: a connection with more complete lines goes to
            // the tail, behind every other ready connection.
            if (!conn.dead and !conn.close_after_send and hasBufferedLine(conn)) {
                self.queueReady(conn);
            }
        }

        if (self.ready_head == self.ready.items.len) {
            self.ready.clearRetainingCapacity();
            self.ready_head = 0;
        } else if (self.ready_head > 4096) {
            const remaining = self.ready.items[self.ready_head..];
            std.mem.copyForwards(
                *Conn,
                self.ready.items[0..remaining.len],
                remaining,
            );
            self.ready.shrinkRetainingCapacity(remaining.len);
            self.ready_head = 0;
        }

        // Durability barrier for this batch: WAL records reach the
        // kernel before any reply produced above is sent.
        try self.store.flushWalForReplies();
    }

    fn sendDirty(self: *EpollServer) void {
        var i: usize = 0;
        while (i < self.dirty.items.len) : (i += 1) {
            const conn = self.dirty.items[i];
            conn.dirty = false;
            if (conn.dead) continue;

            var sent_total: usize = 0;
            while (conn.pendingOut() > 0 and
                sent_total < max_send_per_conn_round)
            {
                const pending = conn.out_buf.items[conn.out_off..];
                const chunk = pending[0..@min(
                    pending.len,
                    max_send_per_conn_round - sent_total,
                )];
                const sent = sys.send(conn.fd, chunk, sys.MSG.NOSIGNAL) catch |err| {
                    if (err == error.WouldBlock) break;
                    self.markDead(conn);
                    break;
                };
                if (sent == 0) break;
                conn.out_off += sent;
                sent_total += sent;
            }
            if (conn.dead) continue;

            if (conn.pendingOut() == 0) {
                conn.out_off = 0;
                if (conn.close_after_send) {
                    self.markDead(conn);
                    continue;
                }
                // Drained: return the buffer to the pool so an idle
                // connection retains no heap I/O memory.
                self.releaseBuf(&conn.out_buf);
            } else if (conn.out_off > 64 * 1024) {
                const rest = conn.out_buf.items[conn.out_off..];
                std.mem.copyForwards(u8, conn.out_buf.items[0..rest.len], rest);
                conn.out_buf.shrinkRetainingCapacity(rest.len);
                conn.out_off = 0;
            }

            if (conn.read_paused and conn.pendingOut() < read_resume_bytes) {
                conn.read_paused = false;
                self.queueReady(conn);
            }
            self.updateInterest(conn);
        }
        self.dirty.clearRetainingCapacity();
    }

    pub fn run(self: *EpollServer, port: u16) !void {
        std.debug.print("listening on 0.0.0.0:{d}\n", .{port});
        std.debug.print("net: epoll event-loop path active\n", .{});

        while (true) {
            const timeout_ms: i32 = if (self.ready_head < self.ready.items.len)
                0
            else if (self.store.walHasUnsynced())
                1
            else
                1000;
            const n = try sys.epollWait(self.epoll_fd, self.events, timeout_ms);
            for (self.events[0..n]) |event| {
                if (event.data.ptr == 0) {
                    self.acceptReady();
                    continue;
                }
                const conn: *Conn = @ptrFromInt(event.data.ptr);
                if (conn.dead) continue;
                if (event.events & sys.EPOLL.OUT != 0) {
                    self.markDirty(conn);
                }
                if (event.events & (sys.EPOLL.IN | sys.EPOLL.RDHUP) != 0) {
                    self.queueReady(conn);
                } else if (event.events & (sys.EPOLL.ERR | sys.EPOLL.HUP) != 0) {
                    self.markDead(conn);
                }
            }

            try self.processReady();
            self.sendDirty();
            try self.store.syncWalIfDue();
            self.recycleDead();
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
