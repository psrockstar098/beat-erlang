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

const max_events = 1024;
const max_accepts_per_round = 256;
const max_conn_visits_per_round = 1024;
const max_commands_per_conn_round = 32;
const max_commands_per_round = 8192;
const max_send_per_conn_round = 64 * 1024;
const max_line_len = 8192;
const read_pause_bytes = 1024 * 1024;
const read_resume_bytes = 256 * 1024;
const max_pooled_conns = 8192;

const Conn = struct {
    fd: sys.fd_t = -1,
    in_buf: std.ArrayList(u8) = .empty,
    out_buf: std.ArrayList(u8) = .empty,
    out_off: usize = 0,
    close_after_send: bool = false,
    read_paused: bool = false,
    queued: bool = false,
    dirty: bool = false,
    dead: bool = false,

    fn reset(self: *Conn, fd: sys.fd_t) void {
        self.fd = fd;
        self.in_buf.clearRetainingCapacity();
        self.out_buf.clearRetainingCapacity();
        self.out_off = 0;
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
    conns: std.AutoHashMap(sys.fd_t, *Conn),
    pool: std.ArrayList(*Conn) = .empty,
    ready: std.ArrayList(*Conn) = .empty,
    ready_head: usize = 0,
    dirty: std.ArrayList(*Conn) = .empty,
    dead: std.ArrayList(*Conn) = .empty,
    scratch: [16 * 1024]u8 = undefined,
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
            .conns = std.AutoHashMap(sys.fd_t, *Conn).init(allocator),
        };
    }

    pub fn deinit(self: *EpollServer) void {
        var it = self.conns.valueIterator();
        while (it.next()) |conn| {
            sys.close(conn.*.fd);
            conn.*.in_buf.deinit(self.allocator);
            conn.*.out_buf.deinit(self.allocator);
            self.allocator.destroy(conn.*);
        }
        self.conns.deinit();
        for (self.pool.items) |conn| {
            conn.in_buf.deinit(self.allocator);
            conn.out_buf.deinit(self.allocator);
            self.allocator.destroy(conn);
        }
        self.pool.deinit(self.allocator);
        self.ready.deinit(self.allocator);
        self.dirty.deinit(self.allocator);
        self.dead.deinit(self.allocator);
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

    fn recycleConn(self: *EpollServer, conn: *Conn) void {
        // Valgrind annotations (no-ops unless running under
        // valgrind): pooled buffers become undefined on recycle and
        // defined again on obtain, so a use-after-recycle read is
        // caught by memcheck instead of silently reading stale data.
        std.valgrind.memcheck.makeMemUndefined(conn.in_buf.allocatedSlice());
        std.valgrind.memcheck.makeMemUndefined(conn.out_buf.allocatedSlice());
        conn.fd = -1;
        conn.in_buf.clearRetainingCapacity();
        conn.out_buf.clearRetainingCapacity();
        conn.out_off = 0;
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
        _ = self.conns.remove(conn.fd);
        sys.epollCtl(self.epoll_fd, sys.EPOLL.CTL_DEL, conn.fd, null) catch {};
        sys.close(conn.fd);
        self.dead.append(self.allocator, conn) catch {
            self.recycleConn(conn);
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
        };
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
            self.conns.put(fd, conn) catch {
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
            };
        }
    }

    /// Process at most the fairness budget for one connection. Returns
    /// the number of commands executed. If work remains, the caller
    /// requeues the connection at the tail of the ready queue.
    fn processConn(self: *EpollServer, conn: *Conn) usize {
        var commands: usize = 0;
        while (commands < max_commands_per_conn_round) {
            if (conn.dead or conn.close_after_send) break;

            if (simd_mod.indexOfNewline(conn.in_buf.items)) |nl| {
                const line = conn.in_buf.items[0..nl];
                const result = blk: {
                    break :blk self.store.executeInto(line, &conn.out_buf) catch |err| {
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
                const rest_len = conn.in_buf.items.len - (nl + 1);
                std.mem.copyForwards(
                    u8,
                    conn.in_buf.items[0..rest_len],
                    conn.in_buf.items[nl + 1 ..],
                );
                conn.in_buf.shrinkRetainingCapacity(rest_len);
                commands += 1;
                self.markDirty(conn);
                if (result == .quit) {
                    conn.close_after_send = true;
                    self.updateInterest(conn);
                    break;
                }
                continue;
            }

            if (conn.in_buf.items.len > max_line_len) {
                conn.out_buf.appendSlice(
                    self.allocator,
                    "-ERR line too long\n",
                ) catch {
                    self.markDead(conn);
                    return commands;
                };
                conn.in_buf.clearRetainingCapacity();
                conn.close_after_send = true;
                self.markDirty(conn);
                self.updateInterest(conn);
                break;
            }

            if (conn.read_paused) break;
            const n = sys.recv(conn.fd, &self.scratch, 0) catch |err| {
                if (err == error.WouldBlock) break;
                self.markDead(conn);
                return commands;
            };
            if (n == 0) {
                self.markDead(conn);
                return commands;
            }
            conn.in_buf.appendSlice(
                self.allocator,
                self.scratch[0..n],
            ) catch {
                self.markDead(conn);
                return commands;
            };
            // Loop to extract complete lines. If this was a partial
            // line, the next iteration finds no newline and recv()
            // returns WouldBlock, ending this visit.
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
        return simd_mod.indexOfNewline(conn.in_buf.items) != null;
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
                const sent = sys.send(conn.fd, chunk, 0) catch |err| {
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
                conn.out_buf.clearRetainingCapacity();
                conn.out_off = 0;
                if (conn.close_after_send) {
                    self.markDead(conn);
                    continue;
                }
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

        var events: [max_events]sys.EpollEvent = undefined;
        while (true) {
            const timeout_ms: i32 = if (self.ready_head < self.ready.items.len)
                0
            else if (self.store.walHasUnsynced())
                1
            else
                1000;
            const n = try sys.epollWait(self.epoll_fd, &events, timeout_ms);
            for (events[0..n]) |event| {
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
