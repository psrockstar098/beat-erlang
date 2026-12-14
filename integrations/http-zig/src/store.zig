//! Raw store client for the http.zig integration.
//!
//! One small synchronous client speaking two wire protocols behind the
//! same command surface, so the example app (and the benchmark) runs
//! byte-identical routes against either backend:
//!   - .beat  : BEAT protocol v2.2.1 (text HELLO 2 upgrade, then
//!              8-byte-header binary frames, binary-safe keys to
//!              1 KiB and values to 1 MiB, SETEX/HSET/PUSH ops).
//!              See BEAT docs/protocol-v2.md. Note: the older
//!              docs/protocol.md describes a superseded interim
//!              verb-frame protocol the server no longer serves —
//!              this client speaks the frozen v2.2.1 wire format,
//!              verified against zig/tests/protocol_v2_golden.txt
//!              shapes. This is the deliverable client.
//!   - .redis : RESP2, present only as the benchmark baseline so the
//!              same http.zig app can be measured against Redis
//!              without changing a line of route/middleware code.
//!
//! No SDK, no dependency: POSIX sockets via std.os.linux syscalls
//! (Zig 0.17 std.posix has no socket/connect/send/recv wrappers).
//! Linux-only, like the BEAT server itself.
//!
//! Semantics that differ and are handled here, not hidden:
//!   - setEx() is one op on both: BEAT SETEX (ttl_ms + value),
//!     Redis SET .. EX. hsetEx() pipelines HSET+EXPIRE on both
//!     (neither has HSETEX in the versions used here).
//!   - Rate limiting: INCR, and only the caller that observes 1 sets
//!     EXPIRE. Both backends preserve expiry across INCR, so exactly
//!     one caller arms the window; no Lua / no transaction needed.
//!   - WAL durability: every write this client makes is cache,
//!     session, or rate-limit state, so BEAT writes carry the
//!     L1 durability extension (ack without waiting for the
//!     kernel WAL write; the ~2 ms sync tick flushes). Losing
//!     one in an immediate crash costs a cache miss, a session
//!     re-login, or a rate-limit window reset -- never data
//!     loss. Reads/publish/subscribe carry no extension (the
//!     server rejects durability on non-write ops).
//!   - BEAT v2 keys/channels are binary-safe to 1 KiB. The
//!     middleware still restricts path-derived keys to printable
//!     ASCII (validKey) so routes behave identically on both
//!     backends and keys stay log-safe.

const std = @import("std");
const posix = std.posix;
const linux = std.os.linux;

pub const Backend = enum { beat, redis };

pub const Reply = union(enum) {
    status: []u8, // owned
    int: i64,
    bulk: ?[]u8, // owned when non-null
    array: [][]u8, // owned items + slice (RESP subscribe ack / BEAT *)
    delivery: struct { channel: []u8, msg: []u8 }, // pub/sub push

    pub fn deinit(self: *Reply, allocator: std.mem.Allocator) void {
        switch (self.*) {
            .status => |s| allocator.free(s),
            .int => {},
            .bulk => |b| if (b) |v| allocator.free(v),
            .array => |items| {
                for (items) |it| allocator.free(it);
                allocator.free(items);
            },
            .delivery => |d| {
                allocator.free(d.channel);
                allocator.free(d.msg);
            },
        }
        self.* = undefined;
    }
};

fn checked(ret: usize) !usize {
    const err = linux.errno(ret);
    if (err == .SUCCESS) return ret;
    return switch (err) {
        .INTR => error.Interrupted,
        .AGAIN => error.WouldBlock,
        .PIPE => error.BrokenPipe,
        .CONNRESET => error.ConnectionResetByPeer,
        .CONNREFUSED => error.ConnectionRefused,
        .TIMEDOUT => error.ConnectionTimedOut,
        else => posix.unexpectedErrno(err),
    };
}

pub const Conn = struct {
    fd: posix.fd_t,
    backend: Backend,
    allocator: std.mem.Allocator,
    // Buffered reader: replies and pub/sub deliveries share the stream.
    rbuf: std.ArrayList(u8) = .empty,
    rpos: usize = 0,
    broken: bool = false,
    gen: u64 = 0, // pool generation at connect time

    pub fn connect(allocator: std.mem.Allocator, backend: Backend, port: u16, timeout_s: i64) !Conn {
        const fd: posix.fd_t = @intCast(try checked(linux.socket(posix.AF.INET, posix.SOCK.STREAM, 0)));
        errdefer _ = linux.close(fd);
        const tv = posix.timeval{ .sec = timeout_s, .usec = 0 };
        posix.setsockopt(fd, posix.SOL.SOCKET, posix.SO.RCVTIMEO, std.mem.asBytes(&tv)) catch {};
        posix.setsockopt(fd, posix.SOL.SOCKET, posix.SO.SNDTIMEO, std.mem.asBytes(&tv)) catch {};
        const one: c_int = 1;
        _ = linux.setsockopt(fd, posix.IPPROTO.TCP, posix.TCP.NODELAY, @ptrCast(&one), @sizeOf(c_int));
        var addr = posix.sockaddr.in{
            .port = std.mem.nativeToBig(u16, port),
            .addr = std.mem.nativeToBig(u32, 0x7f000001),
        };
        _ = try checked(linux.connect(fd, @ptrCast(&addr), @sizeOf(posix.sockaddr.in)));
        var conn = Conn{ .fd = fd, .backend = backend, .allocator = allocator };
        errdefer conn.deinit();
        if (backend == .beat) {
            // Text upgrade: HELLO 2\n -> one binary HELLO reply
            // frame (server features/limits; defaults accepted),
            // then every byte is a v2.2.1 frame.
            try conn.sendAll("HELLO 2\n");
            var hello = try conn.readBeatReply();
            hello.deinit(allocator);
        }
        return conn;
    }

    pub fn deinit(self: *Conn) void {
        _ = linux.close(self.fd);
        self.rbuf.deinit(self.allocator);
    }

    pub fn sendAll(self: *Conn, data: []const u8) !void {
        var off: usize = 0;
        while (off < data.len) {
            const n = checked(linux.sendto(self.fd, data[off..].ptr, data.len - off, linux.MSG.NOSIGNAL, null, 0)) catch |err| {
                if (err == error.Interrupted) continue;
                self.broken = true;
                return err;
            };
            if (n == 0) {
                self.broken = true;
                return error.BrokenPipe;
            }
            off += n;
        }
    }

    /// Fill the read buffer once. error.WouldBlock on recv timeout
    /// (used as the SSE heartbeat tick), error.Closed on EOF.
    fn fill(self: *Conn) !void {
        if (self.rpos > 0) {
            const rest = self.rbuf.items[self.rpos..];
            std.mem.copyForwards(u8, self.rbuf.items[0..rest.len], rest);
            self.rbuf.shrinkRetainingCapacity(rest.len);
            self.rpos = 0;
        }
        var chunk: [16384]u8 = undefined;
        while (true) {
            const n = checked(linux.recvfrom(self.fd, &chunk, chunk.len, 0, null, null)) catch |err| {
                if (err == error.Interrupted) continue;
                if (err != error.WouldBlock) self.broken = true;
                return err;
            };
            if (n == 0) {
                self.broken = true;
                return error.Closed;
            }
            try self.rbuf.appendSlice(self.allocator, chunk[0..n]);
            return;
        }
    }

    fn readExact(self: *Conn, out: []u8) !void {
        var off: usize = 0;
        while (off < out.len) {
            const avail = self.rbuf.items[self.rpos..];
            if (avail.len > 0) {
                const take = @min(avail.len, out.len - off);
                @memcpy(out[off .. off + take], avail[0..take]);
                self.rpos += take;
                off += take;
                continue;
            }
            try self.fill();
        }
    }

    fn readLine(self: *Conn) ![]u8 {
        while (true) {
            if (std.mem.indexOfScalar(u8, self.rbuf.items[self.rpos..], '\n')) |rel| {
                const line = self.rbuf.items[self.rpos .. self.rpos + rel];
                self.rpos += rel + 1;
                return self.allocator.dupe(u8, std.mem.trimEnd(u8, line, "\r"));
            }
            try self.fill();
        }
    }

    // ---- encoding -------------------------------------------------

    /// BEAT v2.2.1 request frame: opcode, flags, key_len u16le,
    /// body_len u32le, key, args. No HAS_ID: replies arrive in
    /// wire order per connection, which is all a synchronous
    /// pooled client needs.
    fn encodeBeatFrame(self: *Conn, out: *std.ArrayList(u8), opcode: u8, key: []const u8, args: []const u8) !void {
        try self.encodeBeatFrameDurability(out, opcode, key, args, null);
    }

    /// Write frame with the durability extension TLV
    /// (HAS_EXT flag, ext_len u16 incl. itself, TLV type 0x01
    /// len 1 level) ahead of key+args in the body.
    fn encodeBeatFrameDurability(self: *Conn, out: *std.ArrayList(u8), opcode: u8, key: []const u8, args: []const u8, durability: ?u8) !void {
        const ext_len: usize = if (durability != null) 6 else 0;
        try out.append(self.allocator, opcode);
        try out.append(self.allocator, if (durability != null) @as(u8, 0x10) else 0); // HAS_EXT
        var buf: [8]u8 = undefined;
        std.mem.writeInt(u16, buf[0..2], @intCast(key.len), .little);
        std.mem.writeInt(u32, buf[2..6], @intCast(ext_len + key.len + args.len), .little);
        try out.appendSlice(self.allocator, buf[0..6]);
        if (durability) |level| {
            try out.appendSlice(self.allocator, &.{ 6, 0, 0x01, 1, 0, level });
        }
        try out.appendSlice(self.allocator, key);
        try out.appendSlice(self.allocator, args);
    }

    fn encodeResp(self: *Conn, out: *std.ArrayList(u8), args: []const []const u8) !void {
        try out.print(self.allocator, "*{d}\r\n", .{args.len});
        for (args) |a| {
            try out.print(self.allocator, "${d}\r\n", .{a.len});
            try out.appendSlice(self.allocator, a);
            try out.appendSlice(self.allocator, "\r\n");
        }
    }

    // ---- decoding -------------------------------------------------

    /// BEAT v2.2.1 reply frame: type, flags, key_len u16le (0 in
    /// replies), body_len u32le, [id u32le if HAS_ID], body.
    /// Body may start with an extension block (HAS_EXT): ext_len
    /// u16le (including the prefix) + TLVs — skipped here; the
    /// durability-level TLV is the common case on write replies.
    fn readBeatReply(self: *Conn) !Reply {
        var hdr: [8]u8 = undefined;
        try self.readExact(&hdr);
        const rtype = hdr[0];
        const flags = hdr[1];
        const body_len = std.mem.readInt(u32, hdr[4..8], .little);
        if (body_len > 16 * 1024 * 1024) {
            self.broken = true;
            return error.MalformedReply;
        }
        if (flags & 0x02 != 0) { // HAS_ID
            var id: [4]u8 = undefined;
            try self.readExact(&id);
        }
        const raw = try self.allocator.alloc(u8, body_len);
        defer self.allocator.free(raw);
        try self.readExact(raw);
        var body = raw;
        if (flags & 0x10 != 0) { // HAS_EXT
            if (body.len < 2) return error.MalformedReply;
            const ext_len = std.mem.readInt(u16, body[0..2], .little);
            if (ext_len < 2 or ext_len > body.len) return error.MalformedReply;
            body = body[ext_len..];
        }
        switch (rtype) {
            0x00 => return .{ .status = try self.allocator.dupe(u8, "OK") }, // OK / HELLO
            0x01 => return .{ .bulk = try self.allocator.dupe(u8, body) }, // VALUE
            0x02 => { // INT i64le
                if (body.len != 8) return error.MalformedReply;
                return .{ .int = std.mem.readInt(i64, body[0..8], .little) };
            },
            0x03 => return .{ .int = if (body.len > 0 and body[0] != 0) 1 else 0 }, // BOOL
            0x04 => return .{ .bulk = null }, // NULL
            0x07 => { // ERROR: code u16, state u8, retryable u8, msg...
                std.log.warn("beat error frame: {s}", .{if (body.len > 4) body[4..] else ""});
                return error.StoreError;
            },
            0x08 => { // PUSH: chan_len u16 + chan, pat_len u16 + pat,
                // seq u64, epoch u64, payload
                if (body.len < 2) return error.MalformedReply;
                const chan_len = std.mem.readInt(u16, body[0..2], .little);
                var off: usize = 2 + chan_len;
                if (off + 2 > body.len) return error.MalformedReply;
                const pat_len = std.mem.readInt(u16, body[off..][0..2], .little);
                off += 2 + pat_len + 16;
                if (off > body.len) return error.MalformedReply;
                return .{ .delivery = .{
                    .channel = try self.allocator.dupe(u8, body[2 .. 2 + chan_len]),
                    .msg = try self.allocator.dupe(u8, body[off..]),
                } };
            },
            else => return error.MalformedReply,
        }
    }

    fn readRespReply(self: *Conn) !Reply {
        const line = try self.readLine();
        defer self.allocator.free(line);
        if (line.len == 0) return error.MalformedReply;
        switch (line[0]) {
            '+' => return .{ .status = try self.allocator.dupe(u8, line[1..]) },
            '-' => {
                std.log.warn("store error: {s}", .{line[1..]});
                return error.StoreError;
            },
            ':' => return .{ .int = try std.fmt.parseInt(i64, line[1..], 10) },
            '$' => {
                const len = try std.fmt.parseInt(i64, line[1..], 10);
                if (len < 0) return .{ .bulk = null };
                const buf = try self.allocator.alloc(u8, @intCast(len));
                errdefer self.allocator.free(buf);
                try self.readExact(buf);
                var crlf: [2]u8 = undefined;
                try self.readExact(&crlf);
                return .{ .bulk = buf };
            },
            '*' => {
                const count = try std.fmt.parseInt(i64, line[1..], 10);
                if (count < 0) return .{ .array = try self.allocator.alloc([]u8, 0) };
                const items = try self.allocator.alloc([]u8, @intCast(count));
                var filled: usize = 0;
                errdefer {
                    for (items[0..filled]) |it| self.allocator.free(it);
                    self.allocator.free(items);
                }
                while (filled < count) {
                    var sub = try self.readRespReply();
                    defer sub.deinit(self.allocator);
                    switch (sub) {
                        .bulk => |b| items[filled] = if (b) |v| try self.allocator.dupe(u8, v) else try self.allocator.dupe(u8, ""),
                        .int => |n| items[filled] = try std.fmt.allocPrint(self.allocator, "{d}", .{n}),
                        .status => |s| items[filled] = try self.allocator.dupe(u8, s),
                        else => return error.MalformedReply,
                    }
                    filled += 1;
                }
                // Redis pub/sub push: ["message", channel, payload]
                // or ["pmessage", pattern, channel, payload]
                if (items.len == 3 and std.mem.eql(u8, items[0], "message")) {
                    const channel = items[1];
                    const msg = items[2];
                    self.allocator.free(items[0]);
                    self.allocator.free(items);
                    return .{ .delivery = .{ .channel = channel, .msg = msg } };
                }
                if (items.len == 4 and std.mem.eql(u8, items[0], "pmessage")) {
                    const channel = items[2];
                    const msg = items[3];
                    self.allocator.free(items[0]);
                    self.allocator.free(items[1]);
                    self.allocator.free(items);
                    return .{ .delivery = .{ .channel = channel, .msg = msg } };
                }
                return .{ .array = items };
            },
            else => return error.MalformedReply,
        }
    }

    pub fn readReply(self: *Conn) !Reply {
        return switch (self.backend) {
            .beat => self.readBeatReply(),
            .redis => self.readRespReply(),
        };
    }

    /// Send one command, read one reply. Pub/sub deliveries arriving
    /// on a command connection would desync this; subscribe
    /// connections are dedicated and never pooled (see Pool).
    /// RESP-only generic command (Redis lane).
    pub fn cmd(self: *Conn, args: []const []const u8) !Reply {
        var out: std.ArrayList(u8) = .empty;
        defer out.deinit(self.allocator);
        try self.encodeResp(&out, args);
        try self.sendAll(out.items);
        return self.readReply() catch |err| {
            if (err != error.StoreError) self.broken = true;
            return err;
        };
    }

    /// One BEAT op: encode, send, read one reply.
    fn beatOp(self: *Conn, opcode: u8, key: []const u8, args: []const u8) !Reply {
        return self.beatOpDurability(opcode, key, args, null);
    }

    /// beatOp for writes: L1 (see header). All writes through
    /// this client are cache/session/rate-limit state.
    fn beatWriteL1(self: *Conn, opcode: u8, key: []const u8, args: []const u8) !Reply {
        return self.beatOpDurability(opcode, key, args, 1);
    }

    fn beatOpDurability(self: *Conn, opcode: u8, key: []const u8, args: []const u8, durability: ?u8) !Reply {
        var out: std.ArrayList(u8) = .empty;
        defer out.deinit(self.allocator);
        try self.encodeBeatFrameDurability(&out, opcode, key, args, durability);
        try self.sendAll(out.items);
        return self.readBeatReply() catch |err| {
            if (err != error.StoreError) self.broken = true;
            return err;
        };
    }

    const Op = struct {
        const get: u8 = 0x02;
        const incr: u8 = 0x05;
        const expire: u8 = 0x0e;
        const setex: u8 = 0x10;
        const publish: u8 = 0x12;
        const subscribe: u8 = 0x13;
        const psubscribe: u8 = 0x14;
        const hset: u8 = 0x20;
        const hget: u8 = 0x21;
    };

    fn ttlMs(ttl_s: u32) [8]u8 {
        var buf: [8]u8 = undefined;
        std.mem.writeInt(i64, &buf, @as(i64, ttl_s) * 1000, .little);
        return buf;
    }

    fn fieldArg(self: *Conn, field: []const u8, rest: []const u8) ![]u8 {
        const out = try self.allocator.alloc(u8, 2 + field.len + rest.len);
        std.mem.writeInt(u16, out[0..2], @intCast(field.len), .little);
        @memcpy(out[2 .. 2 + field.len], field);
        @memcpy(out[2 + field.len ..], rest);
        return out;
    }

    // ---- typed helpers (the middleware surface) -------------------

    pub fn get(self: *Conn, key: []const u8) !?[]u8 {
        var r = switch (self.backend) {
            .beat => try self.beatOp(Op.get, key, &.{}),
            .redis => try self.cmd(&.{ "GET", key }),
        };
        defer r.deinit(self.allocator);
        return switch (r) {
            .bulk => |b| if (b) |v| try self.allocator.dupe(u8, v) else null,
            else => error.MalformedReply,
        };
    }

    pub fn setEx(self: *Conn, key: []const u8, value: []const u8, ttl_s: u32) !void {
        switch (self.backend) {
            .redis => {
                var ttl_buf: [16]u8 = undefined;
                const ttl = std.fmt.bufPrint(&ttl_buf, "{d}", .{ttl_s}) catch unreachable;
                var r = try self.cmd(&.{ "SET", key, value, "EX", ttl });
                r.deinit(self.allocator);
            },
            .beat => {
                // SETEX args: ttl_ms i64le + value. One op, like Redis.
                const args = try self.allocator.alloc(u8, 8 + value.len);
                defer self.allocator.free(args);
                @memcpy(args[0..8], &ttlMs(ttl_s));
                @memcpy(args[8..], value);
                var r = try self.beatWriteL1(Op.setex, key, args);
                r.deinit(self.allocator);
            },
        }
    }

    pub fn hsetEx(self: *Conn, key: []const u8, field: []const u8, value: []const u8, ttl_s: u32) !void {
        // Neither backend has HSETEX here: pipeline HSET+EXPIRE in
        // one write, read both replies.
        var out: std.ArrayList(u8) = .empty;
        defer out.deinit(self.allocator);
        switch (self.backend) {
            .beat => {
                const args = try self.fieldArg(field, value);
                defer self.allocator.free(args);
                try self.encodeBeatFrameDurability(&out, Op.hset, key, args, 1);
                try self.encodeBeatFrameDurability(&out, Op.expire, key, &ttlMs(ttl_s), 1);
            },
            .redis => {
                var ttl_buf: [16]u8 = undefined;
                const ttl = std.fmt.bufPrint(&ttl_buf, "{d}", .{ttl_s}) catch unreachable;
                try self.encodeResp(&out, &.{ "HSET", key, field, value });
                try self.encodeResp(&out, &.{ "EXPIRE", key, ttl });
            },
        }
        try self.sendAll(out.items);
        var r1 = try self.readReply();
        r1.deinit(self.allocator);
        var r2 = try self.readReply();
        r2.deinit(self.allocator);
    }

    pub fn hget(self: *Conn, key: []const u8, field: []const u8) !?[]u8 {
        var r = switch (self.backend) {
            .beat => blk: {
                const args = try self.fieldArg(field, &.{});
                defer self.allocator.free(args);
                break :blk try self.beatOp(Op.hget, key, args);
            },
            .redis => try self.cmd(&.{ "HGET", key, field }),
        };
        defer r.deinit(self.allocator);
        return switch (r) {
            .bulk => |b| if (b) |v| try self.allocator.dupe(u8, v) else null,
            else => error.MalformedReply,
        };
    }

    fn expire(self: *Conn, key: []const u8, ttl_s: u32) !void {
        var r = switch (self.backend) {
            .beat => try self.beatWriteL1(Op.expire, key, &ttlMs(ttl_s)),
            .redis => blk: {
                var ttl_buf: [16]u8 = undefined;
                const ttl = std.fmt.bufPrint(&ttl_buf, "{d}", .{ttl_s}) catch unreachable;
                break :blk try self.cmd(&.{ "EXPIRE", key, ttl });
            },
        };
        r.deinit(self.allocator);
    }

    /// Fixed-window rate-limit primitive: INCR, arm EXPIRE only on
    /// the first hit of the window. Returns the new count.
    pub fn incrWindow(self: *Conn, key: []const u8, window_s: u32) !i64 {
        const n = try self.incr(key);
        if (n == 1) try self.expire(key, window_s);
        return n;
    }

    pub fn incr(self: *Conn, key: []const u8) !i64 {
        var r = switch (self.backend) {
            .beat => try self.beatWriteL1(Op.incr, key, &.{}),
            .redis => try self.cmd(&.{ "INCR", key }),
        };
        defer r.deinit(self.allocator);
        return switch (r) {
            .int => |v| v,
            else => error.MalformedReply,
        };
    }

    pub fn publish(self: *Conn, channel: []const u8, msg: []const u8) !i64 {
        var r = switch (self.backend) {
            .beat => try self.beatOp(Op.publish, channel, msg),
            .redis => try self.cmd(&.{ "PUBLISH", channel, msg }),
        };
        defer r.deinit(self.allocator);
        return switch (r) {
            .int => |v| v,
            else => error.MalformedReply,
        };
    }

    /// Subscribe on this (dedicated) connection. Consumes the ack.
    /// After this, readReply returns .delivery pushes
    /// (error.WouldBlock on recv timeout = heartbeat tick).
    pub fn subscribe(self: *Conn, channel: []const u8) !void {
        var r = switch (self.backend) {
            .beat => try self.beatOp(Op.subscribe, channel, &.{}),
            .redis => try self.cmd(&.{ "SUBSCRIBE", channel }),
        };
        r.deinit(self.allocator);
    }

    pub fn psubscribe(self: *Conn, pattern: []const u8) !void {
        var r = switch (self.backend) {
            .beat => try self.beatOp(Op.psubscribe, pattern, &.{}),
            .redis => try self.cmd(&.{ "PSUBSCRIBE", pattern }),
        };
        r.deinit(self.allocator);
    }
};

/// Fixed-size blocking pool. Checkout waits on a condition; a broken
/// connection is replaced on checkin (reconnect lazily on checkout),
/// so a store kill/restart degrades to errors during the outage and
/// recovers without an app restart — the bench measures exactly that.
pub const Pool = struct {
    io: std.Io,
    allocator: std.mem.Allocator,
    backend: Backend,
    port: u16,
    mutex: std.Io.Mutex = .init,
    cond: std.Io.Condition = .init,
    idle: std.ArrayList(*Conn) = .empty,
    total: usize = 0,
    max: usize,
    // Bumped whenever a connection breaks: every idle connection
    // from an older generation is presumed stale (store restart
    // kills them all) and discarded on checkout, so recovery
    // costs one failed request, not one per pooled connection.
    gen: u64 = 0,

    pub fn init(io: std.Io, allocator: std.mem.Allocator, backend: Backend, port: u16, max: usize) Pool {
        return .{ .io = io, .allocator = allocator, .backend = backend, .port = port, .max = max };
    }

    pub fn checkout(self: *Pool) !*Conn {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        while (true) {
            if (self.idle.pop()) |conn| {
                if (!conn.broken and conn.gen == self.gen) return conn;
                conn.deinit();
                self.allocator.destroy(conn);
                self.total -= 1;
                continue;
            }
            if (self.total < self.max) {
                self.total += 1;
                // Connect outside the lock would race total accounting
                // on failure; loopback connect is fast, keep it simple
                // and correct. (Documented limit: pool growth is
                // serialized; steady state never connects.)
                const conn = self.allocator.create(Conn) catch |err| {
                    self.total -= 1;
                    return err;
                };
                conn.* = Conn.connect(self.allocator, self.backend, self.port, 5) catch |err| {
                    self.allocator.destroy(conn);
                    self.total -= 1;
                    self.cond.signal(self.io);
                    return err;
                };
                conn.gen = self.gen;
                return conn;
            }
            self.cond.waitUncancelable(self.io, &self.mutex);
        }
    }

    pub fn checkin(self: *Pool, conn: *Conn) void {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        if (conn.broken) {
            self.gen += 1;
            conn.deinit();
            self.allocator.destroy(conn);
            self.total -= 1;
        } else {
            self.idle.append(self.allocator, conn) catch {
                conn.deinit();
                self.allocator.destroy(conn);
                self.total -= 1;
            };
        }
        self.cond.signal(self.io);
    }

    /// Dedicated (unpooled) connection for subscriptions.
    pub fn dedicated(self: *Pool, timeout_s: i64) !Conn {
        return Conn.connect(self.allocator, self.backend, self.port, timeout_s);
    }
};

/// BEAT keys/channels must be printable ASCII, 1-256 bytes. Path- and
/// user-derived keys are checked before they reach the store; Redis
/// would accept more, but identical validation keeps routes honest
/// on both backends.
pub fn validKey(key: []const u8) bool {
    if (key.len == 0 or key.len > 256) return false;
    for (key) |c| {
        if (c < 0x21 or c > 0x7E) return false;
    }
    return true;
}

test "validKey" {
    try std.testing.expect(validKey("cache:/cached/1"));
    try std.testing.expect(!validKey(""));
    try std.testing.expect(!validKey("has space"));
    try std.testing.expect(!validKey("tab\there"));
}

test "beat frame encoding" {
    var conn = Conn{ .fd = -1, .backend = .beat, .allocator = std.testing.allocator };
    var out: std.ArrayList(u8) = .empty;
    defer out.deinit(std.testing.allocator);
    // SETEX k1 = ttl_ms(60000) + "v1": golden-vector shape
    // (opcode 0x10, flags 0, key_len 2, body_len 2+8+2=12)
    const args = Conn.ttlMs(60) ++ "v1".*;
    try conn.encodeBeatFrame(&out, Conn.Op.setex, "k1", &args);
    try std.testing.expectEqual(@as(u8, 0x10), out.items[0]);
    try std.testing.expectEqual(@as(u8, 0), out.items[1]);
    try std.testing.expectEqual(@as(u16, 2), std.mem.readInt(u16, out.items[2..4], .little));
    try std.testing.expectEqual(@as(u32, 12), std.mem.readInt(u32, out.items[4..8], .little));
    try std.testing.expectEqualStrings("k1", out.items[8..10]);
}

test "beat L1 write frame encoding" {
    var conn = Conn{ .fd = -1, .backend = .beat, .allocator = std.testing.allocator };
    var out: std.ArrayList(u8) = .empty;
    defer out.deinit(std.testing.allocator);
    // SETEX k1 L1: HAS_EXT flag, body = ext(6) + key(2) + args(10)
    const args = Conn.ttlMs(60) ++ "v1".*;
    try conn.encodeBeatFrameDurability(&out, Conn.Op.setex, "k1", &args, 1);
    try std.testing.expectEqual(@as(u8, 0x10), out.items[1]);
    try std.testing.expectEqual(@as(u32, 18), std.mem.readInt(u32, out.items[4..8], .little));
    try std.testing.expectEqualSlices(u8, &.{ 6, 0, 0x01, 1, 0, 1 }, out.items[8..14]);
    try std.testing.expectEqualStrings("k1", out.items[14..16]);
}

test "resp encoding" {
    var conn = Conn{ .fd = -1, .backend = .redis, .allocator = std.testing.allocator };
    var out: std.ArrayList(u8) = .empty;
    defer out.deinit(std.testing.allocator);
    try conn.encodeResp(&out, &.{ "GET", "k" });
    try std.testing.expectEqualStrings("*2\r\n$3\r\nGET\r\n$1\r\nk\r\n", out.items);
}
