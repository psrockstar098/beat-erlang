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
//! net.zig — that is the runtime fallback the brief asks for.

const std = @import("std");
const posix = std.posix;
const linux = std.os.linux;
const sys = @import("sys.zig");
const IoUring = linux.IoUring;
const kv_mod = @import("kv.zig");

const Store = kv_mod.Store;

const Op = enum(u32) { accept = 1, recv = 2, send = 3 };

fn userData(op: Op, fd: i32) u64 {
    return (@as(u64, @intFromEnum(op)) << 32) | @as(u32, @bitCast(fd));
}

const Conn = struct {
    fd: sys.fd_t,
    recv_buf: [4096]u8 = undefined,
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
    crashes: std.atomic.Value(u64) = .init(0),

    /// Create the listen socket and the ring. Fails when io_uring is
    /// unavailable — the caller must fall back to the threaded server.
    pub fn init(allocator: std.mem.Allocator, store: *Store, port: u16) !UringServer {
        const fd = try sys.socket(posix.AF.INET, posix.SOCK.STREAM, 0);
        errdefer sys.close(fd);
        try posix.setsockopt(fd, posix.SOL.SOCKET, posix.SO.REUSEADDR, &std.mem.toBytes(@as(c_int, 1)));
        const addr = sys.ipv4Any(port);
        try sys.bind(fd, @ptrCast(&addr), @sizeOf(sys.SockaddrIn));
        try sys.listen(fd, 128);

        var ring = IoUring.init(256, 0) catch |err| {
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
            conn.line_buf.deinit(self.allocator);
            conn.out_buf.deinit(self.allocator);
            self.allocator.destroy(conn);
        }
    }

    /// Process received bytes: split into lines, execute, queue replies.
    /// Returns false when the connection must die (CRASH).
    fn onRecvData(self: *UringServer, conn: *Conn, data: []const u8) bool {
        conn.line_buf.appendSlice(self.allocator, data) catch return true;
        while (std.mem.indexOfScalar(u8, conn.line_buf.items, '\n')) |nl| {
            const line = conn.line_buf.items[0..nl];
            const owned_line = self.allocator.dupe(u8, line) catch return true;
            // Remove the consumed line (+ newline) from the buffer.
            const rest = conn.line_buf.items[nl + 1 ..];
            std.mem.copyForwards(u8, conn.line_buf.items[0..rest.len], rest);
            conn.line_buf.shrinkRetainingCapacity(rest.len);

            const reply = self.store.execute(owned_line, self.allocator) catch |err| {
                self.allocator.free(owned_line);
                if (err == error.ActorCrashed) {
                    _ = self.crashes.fetchAdd(1, .monotonic);
                    std.debug.print("uring: connection actor crashed (fd {d}); server continues\n", .{conn.fd});
                    return false;
                }
                conn.out_buf.appendSlice(self.allocator, "-ERR internal error\n") catch return true;
                return true;
            };
            self.allocator.free(owned_line);
            const quit = std.mem.eql(u8, reply, "+BYE");
            conn.out_buf.appendSlice(self.allocator, reply) catch {
                self.allocator.free(reply);
                return true;
            };
            conn.out_buf.append(self.allocator, '\n') catch {
                self.allocator.free(reply);
                return true;
            };
            self.allocator.free(reply);
            if (quit) conn.close_after_send = true;
        }
        return true;
    }

    /// Run the event loop forever. Prints the listening line first.
    pub fn run(self: *UringServer, port: u16) !void {
        try self.submitAccept();
        _ = try self.ring.submit();
        std.debug.print("listening on 0.0.0.0:{d}\n", .{port});
        std.debug.print("net: io_uring path active\n", .{});

        var cqes: [64]linux.io_uring_cqe = undefined;
        while (true) {
            // Submit anything queued, then wait for at least one CQE.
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
                        const conn = self.allocator.create(Conn) catch {
                            sys.close(conn_fd);
                            self.submitAccept() catch {};
                            continue;
                        };
                        conn.* = .{
                            .fd = conn_fd,
                            .line_buf = .empty,
                            .out_buf = .empty,
                        };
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
                        // Flush queued replies.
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
                            } else {
                                self.submitRecv(conn) catch {
                                    self.closeConn(fd);
                                };
                            }
                        }
                    },
                }
            }
        }
    }
};
