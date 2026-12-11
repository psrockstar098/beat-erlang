//! io_uring TCP server (hand-built, real io_uring).
//!
//! A single-threaded event loop on `std.os.linux.IoUring`:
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

const Store = kv_mod.Store;

const Op = enum(u32) { accept = 1, recv = 2, send = 3, timeout = 4 };

fn userData(op: Op, fd: i32) u64 {
    return (@as(u64, @intFromEnum(op)) << 32) | @as(u32, @bitCast(fd));
}

const Conn = struct {
    fd: sys.fd_t,
    recv_buf: [2048]u8 = undefined,
    line_buf: std.ArrayList(u8),
    out_buf: std.ArrayList(u8),
    send_off: usize = 0,
    send_pending: bool = false,
    close_after_send: bool = false,
};

pub const UringServer = struct {
    allocator: std.mem.Allocator,
    store: *Store,
    ring: IoUring,
    listen_fd: sys.fd_t,
    conns: std.AutoHashMap(sys.fd_t, *Conn),
    pool: std.ArrayList(*Conn) = .empty,
    timeout_pending: bool = false,
    timeout_ts: linux.kernel_timespec = .{ .sec = 0, .nsec = 2_000_000 },
    crashes: std.atomic.Value(u64) = .init(0),

    /// Create the listen socket and the ring. Fails when io_uring is
    /// unavailable — the caller must fall back to the threaded server.
    pub fn init(allocator: std.mem.Allocator, store: *Store, port: u16) !UringServer {
        const fd = try sys.socket(posix.AF.INET, posix.SOCK.STREAM, 0);
        errdefer sys.close(fd);
        try posix.setsockopt(fd, posix.SOL.SOCKET, posix.SO.REUSEADDR, &std.mem.toBytes(@as(c_int, 1)));
        const addr = sys.ipv4Any(port);
        try sys.bind(fd, @ptrCast(&addr), @sizeOf(sys.SockaddrIn));
        try sys.listen(fd, 4096);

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
        };
    }

    pub fn deinit(self: *UringServer) void {
        var it = self.conns.valueIterator();
        while (it.next()) |conn| {
            sys.close(conn.*.fd);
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
            sys.close(conn.fd);
            conn.fd = -1;
            conn.line_buf.clearRetainingCapacity();
            conn.out_buf.clearRetainingCapacity();
            conn.send_off = 0;
            conn.send_pending = false;
            conn.close_after_send = false;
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
        if (self.timeout_pending or !self.store.walHasUnsynced()) return;
        _ = self.ring.timeout(
            userData(.timeout, 0),
            &self.timeout_ts,
            0,
            0,
        ) catch return;
        self.timeout_pending = true;
    }

    /// Process received bytes: split into lines, execute, queue replies.
    /// At most 32 commands are executed per completion for fairness;
    /// buffered lines continue after the queued replies are sent.
    /// Returns false when the connection must die (CRASH).
    fn onRecvData(self: *UringServer, conn: *Conn, data: []const u8) bool {
        conn.line_buf.appendSlice(self.allocator, data) catch return false;
        var commands: usize = 0;
        while (commands < 32) {
            const nl = simd_mod.indexOfNewline(conn.line_buf.items) orelse break;
            const line = conn.line_buf.items[0..nl];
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

    fn hasBufferedLine(conn: *const Conn) bool {
        return simd_mod.indexOfNewline(conn.line_buf.items) != null;
    }

    /// Run the event loop forever. Prints the listening line first.
    pub fn run(self: *UringServer, port: u16) !void {
        try self.submitAccept();
        _ = try self.ring.submit();
        std.debug.print("listening on 0.0.0.0:{d}\n", .{port});
        std.debug.print("net: io_uring path active\n", .{});

        var cqes: [512]linux.io_uring_cqe = undefined;
        while (true) {
            // Submit anything queued, then wait for at least one CQE.
            self.maybeSubmitWalTimeout();
            _ = self.ring.submit() catch |err| {
                std.debug.print("uring: submit failed: {}\n", .{err});
                continue;
            };
            const n = self.ring.copy_cqes(&cqes, 1) catch |err| {
                std.debug.print("uring: copy_cqes failed: {}\n", .{err});
                continue;
            };
            for (cqes[0..n]) |cqe| {
                const op: Op = @enumFromInt(@as(u32, @intCast(cqe.user_data >> 32)));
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
                        sys.setTcpNoDelay(conn_fd);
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
                            // EOF (0) or error: peer is gone.
                            self.closeConn(fd);
                            continue;
                        }
                        const alive = self.onRecvData(conn, conn.recv_buf[0..@intCast(res)]);
                        if (!alive) {
                            self.closeConn(fd);
                            continue;
                        }
                        // WAL group-commit barrier before replies.
                        self.store.flushWalForReplies() catch {
                            self.closeConn(fd);
                            continue;
                        };
                        if (!conn.send_pending and conn.send_off < conn.out_buf.items.len) {
                            self.submitSend(conn) catch {
                                self.closeConn(fd);
                                continue;
                            };
                        }
                        // Only arm the next recv when no send is in flight:
                        // appending replies to out_buf while the kernel
                        // still owns a pointer into it would dangle.
                        if (!conn.close_after_send and !conn.send_pending) {
                            self.submitRecv(conn) catch {
                                self.closeConn(fd);
                            };
                        } else if (conn.close_after_send and !conn.send_pending) {
                            // QUIT with nothing to send: close now.
                            self.closeConn(fd);
                        }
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
                            // Partial send: re-submit the remainder.
                            self.submitSend(conn) catch {
                                self.closeConn(fd);
                                continue;
                            };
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
                                self.store.flushWalForReplies() catch {
                                    self.closeConn(fd);
                                    continue;
                                };
                                if (conn.send_off < conn.out_buf.items.len) {
                                    self.submitSend(conn) catch {
                                        self.closeConn(fd);
                                    };
                                } else {
                                    self.submitRecv(conn) catch {
                                        self.closeConn(fd);
                                    };
                                }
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
            self.store.syncWalIfDue() catch {};
        }
    }
};
