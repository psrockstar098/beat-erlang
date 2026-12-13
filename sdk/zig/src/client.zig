//! BEAT v2.2.1 Zig client. One connection per Client (not
//! thread-safe; use Pool or MuxClient for concurrent callers).
//! Negotiates v2 HELLO by default and falls back to the v1 line
//! protocol against v1-only servers (never when an auth token is
//! set). No hidden retries: timeout/IO after a frame is flushed is
//! reported with last_error.state = .maybe_committed; mutations are
//! never auto-retried (spec section 22).
//!
//! Transport: raw Linux syscalls, TCP_NODELAY, explicit allocator.
//! mTLS: std.crypto.tls in Zig 0.17 has no client-certificate
//! support, so mTLS is not available in this SDK yet; AUTH tokens
//! are refused over plaintext unless allow_insecure_auth is set.

const std = @import("std");
const linux = std.os.linux;
const posix = std.posix;
pub const codec = @import("codec.zig");

pub const Op = codec.Op;
pub const Durability = codec.Durability;
pub const ExecutionState = codec.ExecutionState;
pub const ErrorCode = codec.ErrorCode;
pub const ErrorInfo = codec.ErrorInfo;
pub const HelloInfo = codec.HelloInfo;
pub const Push = codec.Push;
pub const Value = codec.Value;
pub const MapEntry = codec.MapEntry;
pub const Feature = codec.Feature;

pub const Error = error{
    ServerError, // see client.last_error (code/state/retryable)
    IoError, // see client.last_error.state
    Timeout,
    Closed,
    ProtocolError,
    Unsupported, // op not available on negotiated protocol; nothing sent
    InvalidArgument,
    OutOfMemory,
};

pub const Protocol = enum { auto, v2, v1 };

pub const Options = struct {
    timeout_ms: u32 = 5000,
    protocol: Protocol = .auto,
    auth_token: ?[]const u8 = null,
    allow_insecure_auth: bool = false,
    client_id: ?[16]u8 = null,
    client_name: ?[]const u8 = null,
    features_required: u32 = 0,
    max_frame_body_recv: u32 = codec.default_max_frame_body,
    max_value_recv: u32 = codec.default_max_value,
    max_push_payload_recv: u32 = codec.default_max_push,
    on_push: ?*const fn (ctx: ?*anyopaque, push: Push) void = null,
    on_push_ctx: ?*anyopaque = null,
    on_reconnect: ?*const fn (ctx: ?*anyopaque, client: *Client) Error!void = null,
    on_reconnect_ctx: ?*anyopaque = null,
};

pub const OpOptions = struct {
    durability: Durability = .server_default,
    deadline_ms: u32 = 0, // server-side deadline; 0 = none
    idempotency_key: ?[16]u8 = null,
    trace_id: ?[16]u8 = null,
    quiet: bool = false,
};

pub const Pair = struct { key: []const u8, value: []const u8 };
/// Futex mutex (Zig 0.17 removed std.Thread.Mutex; std.Io.Mutex
/// needs an Io instance). Uncontended path is one atomic.
pub const Mutex = struct {
    state: std.atomic.Value(u32) = .init(0),
    waiters: std.atomic.Value(u32) = .init(0),

    pub fn lock(self: *Mutex) void {
        if (self.state.cmpxchgStrong(0, 1, .acquire, .monotonic) == null) return;
        var spins: usize = 0;
        while (spins < 64) : (spins += 1) {
            std.atomic.spinLoopHint();
            if (self.state.load(.monotonic) == 0 and
                self.state.cmpxchgStrong(0, 1, .acquire, .monotonic) == null)
                return;
        }
        // Register before sleeping so unlock knows a wake is needed
        // (state alone loses wakeups when a woken waiter re-locks
        // as state=1 while others still sleep).
        _ = self.waiters.fetchAdd(1, .seq_cst);
        while (true) {
            if (self.state.cmpxchgStrong(0, 1, .seq_cst, .seq_cst) == null) {
                _ = self.waiters.fetchSub(1, .monotonic);
                return;
            }
            _ = self.state.cmpxchgStrong(1, 2, .seq_cst, .seq_cst);
            _ = linux.futex_4arg(@ptrCast(&self.state), .{ .cmd = .WAIT, .private = true }, 2, null);
        }
    }

    pub fn unlock(self: *Mutex) void {
        _ = self.state.swap(0, .seq_cst);
        if (self.waiters.load(.seq_cst) != 0) {
            _ = linux.futex_3arg(@ptrCast(&self.state), .{ .cmd = .WAKE, .private = true }, 1);
        }
    }
};

/// Futex condition variable paired with Mutex above.
pub const Condition = struct {
    seq: std.atomic.Value(u32) = .init(0),

    pub fn wait(self: *Condition, mutex: *Mutex) void {
        const s = self.seq.load(.acquire);
        mutex.unlock();
        _ = linux.futex_4arg(@ptrCast(&self.seq), .{ .cmd = .WAIT, .private = true }, s, null);
        mutex.lock();
    }

    pub fn timedWait(self: *Condition, mutex: *Mutex, timeout_ms: u64) error{Timeout}!void {
        const s = self.seq.load(.acquire);
        mutex.unlock();
        var ts = linux.timespec{
            .sec = @intCast(timeout_ms / 1000),
            .nsec = @intCast((timeout_ms % 1000) * 1_000_000),
        };
        const ret = linux.futex_4arg(@ptrCast(&self.seq), .{ .cmd = .WAIT, .private = true }, s, &ts);
        mutex.lock();
        if (linux.errno(ret) == .TIMEDOUT) return error.Timeout;
    }

    pub fn signal(self: *Condition) void {
        _ = self.seq.fetchAdd(1, .release);
        _ = linux.futex_3arg(@ptrCast(&self.seq), .{ .cmd = .WAKE, .private = true }, 1);
    }

    pub fn broadcast(self: *Condition) void {
        _ = self.seq.fetchAdd(1, .release);
        _ = linux.futex_3arg(@ptrCast(&self.seq), .{ .cmd = .WAKE, .private = true }, std.math.maxInt(i32));
    }
};


pub const Cmd = struct {
    op: Op,
    key: []const u8 = "",
    value: []const u8 = "",
    field: []const u8 = "",
    delta: i64 = 0,
    ttl_ms: i64 = 0,
    cursor: u64 = 0,
    count: u32 = 0,
    keys: []const []const u8 = &.{},
    pairs: []const Pair = &.{},
    opts: OpOptions = .{},

    pub fn ping() Cmd {
        return .{ .op = .ping };
    }
    pub fn pingPayload(payload: []const u8) Cmd {
        return .{ .op = .ping, .value = payload };
    }
    pub fn get(key: []const u8) Cmd {
        return .{ .op = .get, .key = key };
    }
    pub fn set(key: []const u8, value: []const u8) Cmd {
        return .{ .op = .set, .key = key, .value = value };
    }
    pub fn del(key: []const u8) Cmd {
        return .{ .op = .del, .key = key };
    }
    pub fn incr(key: []const u8) Cmd {
        return .{ .op = .incr, .key = key };
    }
    pub fn incrBy(key: []const u8, delta: i64) Cmd {
        return .{ .op = .incrby, .key = key, .delta = delta };
    }
    pub fn decrBy(key: []const u8, delta: i64) Cmd {
        return .{ .op = .decrby, .key = key, .delta = delta };
    }
    pub fn setCtr(key: []const u8, value: i64) Cmd {
        return .{ .op = .setctr, .key = key, .delta = value };
    }
    pub fn addSet(key: []const u8, member: []const u8) Cmd {
        return .{ .op = .addset, .key = key, .value = member };
    }
    pub fn delSet(key: []const u8, member: []const u8) Cmd {
        return .{ .op = .delset, .key = key, .value = member };
    }
    pub fn hasSet(key: []const u8, member: []const u8) Cmd {
        return .{ .op = .hasset, .key = key, .value = member };
    }
    pub fn card(key: []const u8) Cmd {
        return .{ .op = .card, .key = key };
    }
    pub fn members(key: []const u8, cursor: u64, count: u32) Cmd {
        return .{ .op = .members, .key = key, .cursor = cursor, .count = count };
    }
    pub fn expire(key: []const u8, ttl_ms: i64) Cmd {
        return .{ .op = .expire, .key = key, .ttl_ms = ttl_ms };
    }
    pub fn ttl(key: []const u8) Cmd {
        return .{ .op = .ttl, .key = key };
    }
    pub fn setEx(key: []const u8, value: []const u8, ttl_ms: i64) Cmd {
        return .{ .op = .setex, .key = key, .value = value, .ttl_ms = ttl_ms };
    }
    pub fn addSetEx(key: []const u8, member: []const u8, ttl_ms: i64) Cmd {
        return .{ .op = .addsetex, .key = key, .value = member, .ttl_ms = ttl_ms };
    }
    pub fn publish(channel: []const u8, payload: []const u8) Cmd {
        return .{ .op = .publish, .key = channel, .value = payload };
    }
    pub fn subscribe(channel: []const u8) Cmd {
        return .{ .op = .subscribe, .key = channel };
    }
    pub fn psubscribe(pattern: []const u8) Cmd {
        return .{ .op = .psubscribe, .key = pattern };
    }
    pub fn unsubscribe(channel: []const u8) Cmd {
        return .{ .op = .unsubscribe, .key = channel };
    }
    pub fn channels(pattern: []const u8) Cmd {
        return .{ .op = .channels, .key = pattern };
    }
    pub fn stats() Cmd {
        return .{ .op = .stats };
    }
    pub fn cancel(id: u32) Cmd {
        return .{ .op = .cancel, .delta = id };
    }
    pub fn hset(key: []const u8, field: []const u8, value: []const u8) Cmd {
        return .{ .op = .hset, .key = key, .field = field, .value = value };
    }
    pub fn hget(key: []const u8, field: []const u8) Cmd {
        return .{ .op = .hget, .key = key, .field = field };
    }
    pub fn hdel(key: []const u8, field: []const u8) Cmd {
        return .{ .op = .hdel, .key = key, .field = field };
    }
    pub fn hgetall(key: []const u8) Cmd {
        return .{ .op = .hgetall, .key = key };
    }
    pub fn hlen(key: []const u8) Cmd {
        return .{ .op = .hlen, .key = key };
    }
    pub fn hincrBy(key: []const u8, field: []const u8, delta: i64) Cmd {
        return .{ .op = .hincrby, .key = key, .field = field, .delta = delta };
    }
    pub fn scan(prefix: []const u8, cursor: u64, count: u32) Cmd {
        return .{ .op = .scan, .key = prefix, .cursor = cursor, .count = count };
    }
    pub fn mget(keys: []const []const u8) Cmd {
        return .{ .op = .mget, .keys = keys };
    }
    pub fn mset(pairs: []const Pair) Cmd {
        return .{ .op = .mset, .pairs = pairs };
    }
    pub fn withOptions(self: Cmd, opts: OpOptions) Cmd {
        var c = self;
        c.opts = opts;
        return c;
    }
    pub fn quiet(self: Cmd) Cmd {
        var c = self;
        c.opts.quiet = true;
        return c;
    }
};

pub const Result = struct {
    err: ?Error = null,
    found: bool = false,
    total: i64 = 0,
    boolean: bool = false,
    value: ?[]u8 = null, // owned, unless value_borrowed
    value_borrowed: bool = false, // pipeline arena: valid until next call, do not free
    array: ?[]Value = null, // owned
    map: ?[]MapEntry = null, // owned
    cursor: u64 = 0,
    durability_achieved: i8 = -1,
    deduped: bool = false,

    pub fn deinit(self: *Result, allocator: std.mem.Allocator) void {
        if (self.value) |v| {
            if (!self.value_borrowed) allocator.free(v);
        }
        if (self.array) |arr| {
            for (arr) |*e| e.deinit(allocator);
            allocator.free(arr);
        }
        if (self.map) |m| {
            for (m) |*e| e.deinit(allocator);
            allocator.free(m);
        }
        self.* = .{};
    }
};

// ---- raw socket helpers ----

fn errnoOf(ret: usize) linux.E {
    return linux.errno(ret);
}

const SockaddrIn = extern struct {
    family: u16,
    port: u16,
    addr: u32,
    zero: [8]u8,
};

const AddrInfo = extern struct {
    flags: c_int,
    family: c_int,
    socktype: c_int,
    protocol: c_int,
    addrlen: u32,
    addr: ?*posix.sockaddr,
    canonname: ?[*:0]u8,
    next: ?*AddrInfo,
};

extern "c" fn getaddrinfo(node: [*:0]const u8, service: [*:0]const u8, hints: ?*const AddrInfo, res: **AddrInfo) c_int;
extern "c" fn freeaddrinfo(res: *AddrInfo) void;

fn dial(allocator: std.mem.Allocator, host: []const u8, port: u16, timeout_ms: u32) Error!linux.fd_t {
    const host_buf = allocator.alloc(u8, host.len + 1) catch return error.OutOfMemory;
    defer allocator.free(host_buf);
    @memcpy(host_buf[0..host.len], host);
    host_buf[host.len] = 0;
    const host_z: [*:0]const u8 = @ptrCast(host_buf.ptr);
    var port_buf: [8]u8 = undefined;
    const port_str = std.fmt.bufPrint(&port_buf, "{d}", .{port}) catch unreachable;
    port_buf[port_str.len] = 0;
    const port_s: [*:0]const u8 = @ptrCast(&port_buf);
    const hints = AddrInfo{
        .flags = 0,
        .family = posix.AF.INET,
        .socktype = posix.SOCK.STREAM,
        .protocol = 0,
        .addrlen = 0,
        .addr = null,
        .canonname = null,
        .next = null,
    };
    var res: *AddrInfo = undefined;
    if (getaddrinfo(host_z, port_s, &hints, &res) != 0) return error.IoError;
    defer freeaddrinfo(res);
    var it: ?*AddrInfo = res;
    while (it) |ai| : (it = ai.next) {
        const fd_ret = linux.socket(@intCast(ai.family), @intCast(ai.socktype), @intCast(ai.protocol));
        if (errnoOf(fd_ret) != .SUCCESS) continue;
        const fd: linux.fd_t = @intCast(fd_ret);
        const one: c_int = 1;
        _ = linux.setsockopt(fd, posix.IPPROTO.TCP, posix.TCP.NODELAY, @ptrCast(&one), @sizeOf(c_int));
        setTimeout(fd, timeout_ms);
        const addr = ai.addr orelse {
            _ = linux.close(fd);
            continue;
        };
        const conn_ret = linux.connect(fd, addr, ai.addrlen);
        if (errnoOf(conn_ret) == .SUCCESS) return fd;
        _ = linux.close(fd);
    }
    return error.IoError;
}

const Timeval = extern struct { sec: i64, usec: i64 };

fn setTimeout(fd: linux.fd_t, timeout_ms: u32) void {
    const tv = Timeval{
        .sec = @intCast(timeout_ms / 1000),
        .usec = @intCast((timeout_ms % 1000) * 1000),
    };
    _ = linux.setsockopt(fd, posix.SOL.SOCKET, posix.SO.RCVTIMEO, @ptrCast(&tv), @sizeOf(Timeval));
    _ = linux.setsockopt(fd, posix.SOL.SOCKET, posix.SO.SNDTIMEO, @ptrCast(&tv), @sizeOf(Timeval));
}

fn sendAll(fd: linux.fd_t, buf: []const u8) Error!void {
    var off: usize = 0;
    while (off < buf.len) {
        const ret = linux.sendto(fd, buf[off..].ptr, buf.len - off, linux.MSG.NOSIGNAL, null, 0);
        switch (errnoOf(ret)) {
            .SUCCESS => {
                if (ret == 0) return error.IoError;
                off += ret;
            },
            .INTR => continue,
            .AGAIN => return error.Timeout,
            else => return error.IoError,
        }
    }
}

fn recvSome(fd: linux.fd_t, buf: []u8) Error!usize {
    while (true) {
        const ret = linux.recvfrom(fd, buf.ptr, buf.len, 0, null, null);
        switch (errnoOf(ret)) {
            .SUCCESS => return ret,
            .INTR => continue,
            .AGAIN => return error.Timeout,
            else => return error.IoError,
        }
    }
}

const Sub = struct { channel: []u8, pattern: bool };

pub const Client = struct {
    allocator: std.mem.Allocator,
    fd: linux.fd_t = -1,
    host: []u8,
    port: u16,
    options: Options,
    proto: u8 = 1,
    hello: ?HelloInfo = null,
    client_id: [16]u8 = std.mem.zeroes([16]u8),
    last_error: ErrorInfo = .{},
    closed: bool = false,
    rbuf: []u8,
    rlo: usize = 0,
    rhi: usize = 0,
    wbuf: std.ArrayList(u8) = .empty,
    sub_buf: std.ArrayList(u8) = .empty,
    value_arena: std.ArrayList(u8) = .empty,
    arena_mode: bool = false,
    push_queue: std.ArrayList(OwnedPush) = .empty,
    push_dropped: i64 = 0,
    subs: std.ArrayList(Sub) = .empty,
    // Prepared-frame cache: last single command frame.
    cache_cmd: ?Cmd = null,
    cache_frame: std.ArrayList(u8) = .empty,

    pub const OwnedPush = struct {
        channel: []u8,
        pattern: []u8,
        seq: u64,
        epoch: u64,
        payload: []u8,

        pub fn deinit(self: *OwnedPush, allocator: std.mem.Allocator) void {
            allocator.free(self.channel);
            allocator.free(self.pattern);
            allocator.free(self.payload);
        }
    };

    pub fn connect(allocator: std.mem.Allocator, host: []const u8, port: u16, options: Options) Error!Client {
        var c = Client{
            .allocator = allocator,
            .host = allocator.dupe(u8, host) catch return error.OutOfMemory,
            .port = port,
            .options = options,
            .rbuf = allocator.alloc(u8, 8192) catch return error.OutOfMemory,
        };
        errdefer c.deinit();
        if (options.client_id) |cid| {
            c.client_id = cid;
        } else {
            _ = linux.getrandom(&c.client_id, 16, 0);
            // '\n' byte: a v1 line server replies -ERR immediately
            // to the binary HELLO instead of waiting for a newline.
            c.client_id[0] = '\n';
        }
        try c.dialAndNegotiate();
        return c;
    }

    pub fn deinit(self: *Client) void {
        self.closeTransport();
        self.allocator.free(self.host);
        self.allocator.free(self.rbuf);
        self.wbuf.deinit(self.allocator);
        self.sub_buf.deinit(self.allocator);
        self.value_arena.deinit(self.allocator);
        for (self.push_queue.items) |*p| p.deinit(self.allocator);
        self.push_queue.deinit(self.allocator);
        for (self.subs.items) |s| self.allocator.free(s.channel);
        self.subs.deinit(self.allocator);
        self.cache_frame.deinit(self.allocator);
    }

    fn closeTransport(self: *Client) void {
        if (self.fd >= 0) {
            _ = linux.close(self.fd);
            self.fd = -1;
        }
    }

    pub fn isClosed(self: *const Client) bool {
        return self.closed;
    }

    fn redial(self: *Client) Error!void {
        self.closeTransport();
        self.rlo = 0;
        self.rhi = 0;
        self.fd = try dial(self.allocator, self.host, self.port, self.options.timeout_ms);
        self.closed = false;
    }

    fn dialAndNegotiate(self: *Client) Error!void {
        try self.redial();
        if (self.options.protocol == .v1) {
            self.proto = 1;
            return;
        }
        const no_fallback = self.options.protocol == .v2 or self.options.auth_token != null;
        if (self.tryBinaryHello()) |_| {
            return self.afterHello();
        } else |err| {
            if (no_fallback and err == error.ServerError) return err;
        }
        // Attempt 2: text entry on a fresh connection.
        try self.redial();
        if (self.tryTextHello()) |_| {
            return self.afterHello();
        } else |_| {}
        if (no_fallback) {
            self.setError(.version, .not_executed, "server does not speak protocol v2");
            return error.ServerError;
        }
        try self.redial();
        self.proto = 1;
        self.hello = null;
    }

    fn setError(self: *Client, code: ErrorCode, state: ExecutionState, msg: []const u8) void {
        self.last_error = .{ .code = code, .state = state };
        self.last_error.setMessage(msg);
    }

    fn probeTimeoutMs(self: *Client) u32 {
        if (self.options.timeout_ms > 0 and self.options.timeout_ms < 5000)
            return self.options.timeout_ms;
        return 5000;
    }

    fn readMore(self: *Client) Error!void {
        if (self.rlo > 0) {
            const n = self.rhi - self.rlo;
            std.mem.copyForwards(u8, self.rbuf[0..n], self.rbuf[self.rlo..self.rhi]);
            self.rhi = n;
            self.rlo = 0;
        }
        if (self.rhi == self.rbuf.len) {
            const nb = self.allocator.alloc(u8, self.rbuf.len * 2) catch return error.OutOfMemory;
            @memcpy(nb[0..self.rhi], self.rbuf[0..self.rhi]);
            self.allocator.free(self.rbuf);
            self.rbuf = nb;
        }
        const n = try recvSome(self.fd, self.rbuf[self.rhi..]);
        if (n == 0) return error.IoError;
        self.rhi += n;
    }

    /// Read one raw reply frame; body aliases rbuf until next read.
    fn readRawFrame(self: *Client, cap_body: u32) Error!codec.Frame {
        while (true) {
            const buf = self.rbuf[self.rlo..self.rhi];
            const total = codec.frameTotal(buf, cap_body) catch {
                self.setError(.none, .maybe_committed, "protocol error in frame header");
                return error.ProtocolError;
            };
            if (total > 0) {
                const f = codec.decodeFrame(buf[0..total]) catch {
                    self.setError(.none, .maybe_committed, "protocol error in frame");
                    return error.ProtocolError;
                };
                self.rlo += total;
                if (self.rlo == self.rhi) {
                    self.rlo = 0;
                    self.rhi = 0;
                }
                return f;
            }
            try self.readMore();
        }
    }

    fn readReply(self: *Client) Error!codec.Frame {
        while (true) {
            const f = try self.readRawFrame(self.hello.?.max_frame_body);
            if (f.typ != .push) return f;
            self.deliverPush(f);
        }
    }

    fn deliverPush(self: *Client, f: codec.Frame) void {
        const p = codec.decodePush(f) catch {
            self.push_dropped += 1;
            return;
        };
        if (self.options.on_push) |cb| {
            cb(self.options.on_push_ctx, p);
            return;
        }
        if (self.push_queue.items.len >= 1024) {
            self.push_dropped += 1;
            return;
        }
        const owned = OwnedPush{
            .channel = self.allocator.dupe(u8, p.channel) catch return,
            .pattern = self.allocator.dupe(u8, p.pattern) catch return,
            .seq = p.seq,
            .epoch = p.epoch,
            .payload = self.allocator.dupe(u8, p.payload) catch return,
        };
        self.push_queue.append(self.allocator, owned) catch {
            var o = owned;
            o.deinit(self.allocator);
        };
    }

    /// Pop a queued push (when no on_push callback). Caller owns it.
    pub fn nextPush(self: *Client) ?OwnedPush {
        if (self.push_queue.items.len == 0) return null;
        return self.push_queue.orderedRemove(0);
    }

    fn tryBinaryHello(self: *Client) Error!void {
        setTimeout(self.fd, self.probeTimeoutMs());
        defer setTimeout(self.fd, self.options.timeout_ms);
        var list: std.ArrayList(u8) = .empty;
        defer list.deinit(self.allocator);
        codec.buildHelloRequest(&list, self.allocator, self.options.features_required,
            self.options.max_frame_body_recv, self.options.max_value_recv,
            self.options.max_push_payload_recv, self.client_id, self.options.client_name) catch
            return error.OutOfMemory;
        try sendAll(self.fd, list.items);
        while (self.rhi - self.rlo < 1) try self.readMore();
        const b = self.rbuf[self.rlo];
        if (b == '-' or b == '+') return error.Unsupported; // text reply
        const f = try self.readRawFrame(self.options.max_frame_body_recv);
        switch (f.typ) {
            .ok => {
                const h = codec.parseHelloReply(f) catch return error.ProtocolError;
                if (h.proto != 2) {
                    self.setError(.version, .not_executed, "server selected other proto");
                    return error.ServerError;
                }
                self.hello = h;
                self.proto = 2;
            },
            .err => {
                codec.decodeError(f, &self.last_error);
                return error.ServerError;
            },
            else => return error.ProtocolError,
        }
    }

    fn tryTextHello(self: *Client) Error!void {
        setTimeout(self.fd, self.probeTimeoutMs());
        defer setTimeout(self.fd, self.options.timeout_ms);
        var list: std.ArrayList(u8) = .empty;
        defer list.deinit(self.allocator);
        list.appendSlice(self.allocator, "HELLO 2\n") catch return error.OutOfMemory;
        codec.buildHelloRequest(&list, self.allocator, self.options.features_required,
            self.options.max_frame_body_recv, self.options.max_value_recv,
            self.options.max_push_payload_recv, self.client_id, self.options.client_name) catch
            return error.OutOfMemory;
        try sendAll(self.fd, list.items);
        while (self.rhi - self.rlo < 1) try self.readMore();
        const b = self.rbuf[self.rlo];
        if (b == '-' or b == '+') return error.Unsupported;
        const f = try self.readRawFrame(self.options.max_frame_body_recv);
        if (f.typ == .err) {
            codec.decodeError(f, &self.last_error);
            return error.ServerError;
        }
        if (f.typ != .ok) return error.ProtocolError;
        const h = codec.parseHelloReply(f) catch return error.ProtocolError;
        self.hello = h;
        self.proto = 2;
        // Consume possible ALREADY_NEGOTIATED for the binary frame.
        setTimeout(self.fd, 100);
        const f2 = self.readRawFrame(self.options.max_frame_body_recv) catch |err| {
            if (err == error.Timeout) return;
            return err;
        };
        if (f2.typ == .err) {
            var info: ErrorInfo = .{};
            codec.decodeError(f2, &info);
            if (info.code != .already_negotiated) return error.ProtocolError;
        }
    }

    fn afterHello(self: *Client) Error!void {
        if (self.options.auth_token == null) {
            if (self.hello.?.auth_required) {
                self.setError(.unauthenticated, .not_executed, "server requires AUTH; set auth_token");
                return error.ServerError;
            }
            return;
        }
        if (!self.options.allow_insecure_auth) {
            // No TLS transport in this SDK yet (see file header), so
            // a token would go plaintext: refuse by default.
            self.setError(.forbidden, .not_executed, "refusing plaintext AUTH (allow_insecure_auth for loopback dev)");
            return error.ServerError;
        }
        var res: [1]Result = .{.{}};
        _ = try self.execV2(&.{.{ .op = .auth, .value = self.options.auth_token.? }}, &res, false);
        if (res[0].err) |e| return e;
    }

    pub fn close(self: *Client) void {
        if (!self.closed) {
            self.closed = true;
            if (self.fd >= 0) {
                setTimeout(self.fd, 2000);
                if (self.proto == 2) {
                    var list: std.ArrayList(u8) = .empty;
                    defer list.deinit(self.allocator);
                    codec.appendFrame(&list, self.allocator, .quit, 0, "", "", null, &.{}) catch {};
                    sendAll(self.fd, list.items) catch {};
                    _ = self.readReply() catch {};
                } else {
                    sendAll(self.fd, "QUIT\n") catch {};
                }
            }
        }
        self.closeTransport();
    }

    pub const Backoff = struct {
        max_attempts: u32 = 5,
        initial_ms: u32 = 100,
        max_ms: u32 = 5000,
    };

    /// Redial + renegotiate + resubscribe. Never replays writes.
    pub fn reconnect(self: *Client, backoff: Backoff) Error!void {
        self.closeTransport();
        self.closed = true;
        var attempt: u32 = 0;
        var delay = backoff.initial_ms;
        while (true) {
            attempt += 1;
            if (self.dialAndNegotiate()) |_| {
                break;
            } else |err| {
                if (attempt >= backoff.max_attempts) return err;
                sleepMs(delay);
                delay = @min(delay * 2, backoff.max_ms);
            }
        }
        self.closed = false;
        if (self.proto == 2) {
            for (self.subs.items) |s| {
                const cmd = if (s.pattern) Cmd.psubscribe(s.channel) else Cmd.subscribe(s.channel);
                var res: [1]Result = .{.{}};
                _ = try self.execV2(&.{cmd}, &res, false);
                if (res[0].err) |e| return e;
            }
        }
        if (self.options.on_reconnect) |cb| {
            try cb(self.options.on_reconnect_ctx, self);
        }
    }

    fn sleepMs(ms: u32) void {
        var ts = linux.timespec{ .sec = @intCast(ms / 1000), .nsec = @intCast((ms % 1000) * 1_000_000) };
        _ = linux.nanosleep(&ts, &ts);
    }

    // ---- encoding ----

    fn extsFor(self: *Client, cmd: Cmd, storage: *[4]codec.Ext, scratch: *[4][16]u8) Error![]codec.Ext {
        var n: usize = 0;
        const o = cmd.opts;
        if (o.durability != .server_default) {
            if (!self.hello.?.hasFeature(Feature.durability_levels)) {
                self.setError(.feature, .not_executed, "DURABILITY_LEVELS not negotiated");
                return error.ServerError;
            }
            scratch[n][0] = @intCast(@intFromEnum(o.durability));
            storage[n] = .{ .typ = 0x01, .val = scratch[n][0..1] };
            n += 1;
        }
        if (o.deadline_ms > 0) {
            if (!self.hello.?.hasFeature(Feature.deadline)) {
                self.setError(.feature, .not_executed, "DEADLINE not negotiated");
                return error.ServerError;
            }
            if (o.deadline_ms > 600000) {
                self.setError(.malformed, .not_executed, "deadline over cap");
                return error.InvalidArgument;
            }
            std.mem.writeInt(u32, scratch[n][0..4], o.deadline_ms, .little);
            storage[n] = .{ .typ = 0x02, .val = scratch[n][0..4] };
            n += 1;
        }
        if (o.idempotency_key) |k| {
            if (!self.hello.?.hasFeature(Feature.idempotency)) {
                self.setError(.feature, .not_executed, "IDEMPOTENCY not negotiated");
                return error.ServerError;
            }
            scratch[n] = k;
            storage[n] = .{ .typ = 0x03, .val = scratch[n][0..16] };
            n += 1;
        }
        if (o.trace_id) |t| {
            scratch[n] = t;
            storage[n] = .{ .typ = 0x04, .val = scratch[n][0..16] };
            n += 1;
        }
        return storage[0..n];
    }

    fn encodeCmdV2(self: *Client, list: *std.ArrayList(u8), cmd: Cmd, id: ?u32) Error!void {
        var storage: [4]codec.Ext = undefined;
        var scratch: [4][16]u8 = undefined;
        const exts = try self.extsFor(cmd, &storage, &scratch);
        var flags: u8 = 0;
        if (cmd.opts.quiet) {
            if (!self.hello.?.hasFeature(Feature.quiet)) {
                self.setError(.feature, .not_executed, "QUIET not negotiated");
                return error.ServerError;
            }
            flags |= codec.flag_quiet;
        }
        const h = self.hello.?;
        const checkKey = struct {
            fn f(c: *Client, key: []const u8, max: u32) Error!void {
                if (key.len == 0 or key.len > max) {
                    c.setError(.too_large, .not_executed, "key empty or over max_key");
                    return error.InvalidArgument;
                }
            }
        }.f;
        const a = self.allocator;
        // Args are built in sub_buf scratch via a small stack buffer
        // where fixed-size, else appended directly.
        switch (cmd.op) {
            .ping => try codec.appendFrame(list, a, .ping, flags, "", cmd.value, id, exts),
            .get, .del, .incr, .card, .ttl, .hgetall, .hlen, .subscribe, .psubscribe => {
                try checkKey(self, cmd.key, h.max_key);
                try codec.appendFrame(list, a, cmd.op, flags, cmd.key, "", id, exts);
            },
            .unsubscribe, .channels, .scan => {
                if (cmd.op == .scan) {
                    var args: [12]u8 = undefined;
                    std.mem.writeInt(u64, args[0..8], cmd.cursor, .little);
                    std.mem.writeInt(u32, args[8..12], cmd.count, .little);
                    try codec.appendFrame(list, a, cmd.op, flags, cmd.key, &args, id, exts);
                } else {
                    try codec.appendFrame(list, a, cmd.op, flags, cmd.key, "", id, exts);
                }
            },
            .set => {
                try checkKey(self, cmd.key, h.max_key);
                if (cmd.value.len > h.max_value_to_server) {
                    self.setError(.too_large, .not_executed, "value over max_value");
                    return error.InvalidArgument;
                }
                try codec.appendFrame(list, a, .set, flags, cmd.key, cmd.value, id, exts);
            },
            .incrby, .decrby, .setctr, .expire => {
                try checkKey(self, cmd.key, h.max_key);
                var args: [8]u8 = undefined;
                const v = if (cmd.op == .expire) cmd.ttl_ms else cmd.delta;
                std.mem.writeInt(i64, &args, v, .little);
                try codec.appendFrame(list, a, cmd.op, flags, cmd.key, &args, id, exts);
            },
            .addset, .delset, .hasset, .hget, .hdel => {
                try checkKey(self, cmd.key, h.max_key);
                const member = if (cmd.op == .hget or cmd.op == .hdel) cmd.field else cmd.value;
                if (member.len > 65535) return error.InvalidArgument;
                var args: std.ArrayList(u8) = .empty;
                defer args.deinit(a);
                var lenb: [2]u8 = undefined;
                std.mem.writeInt(u16, &lenb, @intCast(member.len), .little);
                args.appendSlice(a, &lenb) catch return error.OutOfMemory;
                args.appendSlice(a, member) catch return error.OutOfMemory;
                try codec.appendFrame(list, a, cmd.op, flags, cmd.key, args.items, id, exts);
            },
            .members => {
                try checkKey(self, cmd.key, h.max_key);
                var args: [12]u8 = undefined;
                std.mem.writeInt(u64, args[0..8], cmd.cursor, .little);
                std.mem.writeInt(u32, args[8..12], cmd.count, .little);
                try codec.appendFrame(list, a, .members, flags, cmd.key, &args, id, exts);
            },
            .setex, .addsetex, .hset, .hincrby => {
                try checkKey(self, cmd.key, h.max_key);
                var args: std.ArrayList(u8) = .empty;
                defer args.deinit(a);
                switch (cmd.op) {
                    .setex => {
                        var tb: [8]u8 = undefined;
                        std.mem.writeInt(i64, &tb, cmd.ttl_ms, .little);
                        args.appendSlice(a, &tb) catch return error.OutOfMemory;
                        args.appendSlice(a, cmd.value) catch return error.OutOfMemory;
                    },
                    .addsetex => {
                        var tb: [8]u8 = undefined;
                        std.mem.writeInt(i64, &tb, cmd.ttl_ms, .little);
                        args.appendSlice(a, &tb) catch return error.OutOfMemory;
                        var lenb: [2]u8 = undefined;
                        std.mem.writeInt(u16, &lenb, @intCast(cmd.value.len), .little);
                        args.appendSlice(a, &lenb) catch return error.OutOfMemory;
                        args.appendSlice(a, cmd.value) catch return error.OutOfMemory;
                    },
                    .hset => {
                        var lenb: [2]u8 = undefined;
                        std.mem.writeInt(u16, &lenb, @intCast(cmd.field.len), .little);
                        args.appendSlice(a, &lenb) catch return error.OutOfMemory;
                        args.appendSlice(a, cmd.field) catch return error.OutOfMemory;
                        args.appendSlice(a, cmd.value) catch return error.OutOfMemory;
                    },
                    .hincrby => {
                        var lenb: [2]u8 = undefined;
                        std.mem.writeInt(u16, &lenb, @intCast(cmd.field.len), .little);
                        args.appendSlice(a, &lenb) catch return error.OutOfMemory;
                        args.appendSlice(a, cmd.field) catch return error.OutOfMemory;
                        var db: [8]u8 = undefined;
                        std.mem.writeInt(i64, &db, cmd.delta, .little);
                        args.appendSlice(a, &db) catch return error.OutOfMemory;
                    },
                    else => unreachable,
                }
                try codec.appendFrame(list, a, cmd.op, flags, cmd.key, args.items, id, exts);
            },
            .publish => {
                try checkKey(self, cmd.key, h.max_key);
                if (cmd.value.len > h.max_push_payload) {
                    self.setError(.too_large, .not_executed, "publish payload over max_push_payload");
                    return error.InvalidArgument;
                }
                try codec.appendFrame(list, a, .publish, flags, cmd.key, cmd.value, id, exts);
            },
            .stats, .quit => try codec.appendFrame(list, a, cmd.op, flags, "", "", id, exts),
            .auth => try codec.appendFrame(list, a, .auth, flags, "", cmd.value, id, exts),
            .cancel => {
                var args: [4]u8 = undefined;
                std.mem.writeInt(u32, &args, @intCast(cmd.delta), .little);
                try codec.appendFrame(list, a, .cancel, flags, "", &args, id, exts);
            },
            .mget => {
                if (cmd.keys.len == 0 or cmd.keys.len > 10000) return error.InvalidArgument;
                var args: std.ArrayList(u8) = .empty;
                defer args.deinit(a);
                var cb: [4]u8 = undefined;
                std.mem.writeInt(u32, &cb, @intCast(cmd.keys.len), .little);
                args.appendSlice(a, &cb) catch return error.OutOfMemory;
                for (cmd.keys) |k| {
                    try checkKey(self, k, h.max_key);
                    var lenb: [2]u8 = undefined;
                    std.mem.writeInt(u16, &lenb, @intCast(k.len), .little);
                    args.appendSlice(a, &lenb) catch return error.OutOfMemory;
                    args.appendSlice(a, k) catch return error.OutOfMemory;
                }
                try codec.appendFrame(list, a, .mget, flags, "", args.items, id, exts);
            },
            .mset => {
                if (cmd.pairs.len == 0 or cmd.pairs.len > 10000) return error.InvalidArgument;
                var args: std.ArrayList(u8) = .empty;
                defer args.deinit(a);
                var cb: [4]u8 = undefined;
                std.mem.writeInt(u32, &cb, @intCast(cmd.pairs.len), .little);
                args.appendSlice(a, &cb) catch return error.OutOfMemory;
                for (cmd.pairs) |p| {
                    try checkKey(self, p.key, h.max_key);
                    if (p.value.len > h.max_value_to_server) return error.InvalidArgument;
                    var lenb: [2]u8 = undefined;
                    std.mem.writeInt(u16, &lenb, @intCast(p.key.len), .little);
                    args.appendSlice(a, &lenb) catch return error.OutOfMemory;
                    args.appendSlice(a, p.key) catch return error.OutOfMemory;
                    var vlb: [4]u8 = undefined;
                    std.mem.writeInt(u32, &vlb, @intCast(p.value.len), .little);
                    args.appendSlice(a, &vlb) catch return error.OutOfMemory;
                    args.appendSlice(a, p.value) catch return error.OutOfMemory;
                }
                try codec.appendFrame(list, a, .mset, flags, "", args.items, id, exts);
            },
            .hello, .batch => return error.Unsupported,
        }
    }

    fn resultFromFrame(self: *Client, cmd: Cmd, f: codec.Frame, r: *Result) void {
        r.* = .{};
        if (f.extVal(0x41)) |v| {
            if (v.len == 1) r.durability_achieved = @intCast(v[0]);
        }
        if (f.extVal(0x43)) |v| {
            if (v.len == 1) r.deduped = v[0] != 0;
        }
        switch (f.typ) {
            .ok => r.found = true,
            .value => {
                r.found = true;
                if (self.arena_mode) {
                    const off = self.value_arena.items.len;
                    self.value_arena.appendSlice(self.allocator, f.body) catch {
                        r.err = error.OutOfMemory;
                        return;
                    };
                    r.value = self.value_arena.items[off..];
                    r.value_borrowed = true;
                } else {
                    r.value = self.allocator.dupe(u8, f.body) catch {
                        r.err = error.OutOfMemory;
                        return;
                    };
                }
            },
            .null => r.found = false,
            .int => {
                if (f.body.len != 8) {
                    r.err = error.ProtocolError;
                    return;
                }
                r.total = std.mem.readInt(i64, f.body[0..8], .little);
                r.found = r.total != 0;
            },
            .boolean => {
                if (f.body.len != 1 or f.body[0] > 1) {
                    r.err = error.ProtocolError;
                    return;
                }
                r.boolean = f.body[0] == 1;
                r.found = r.boolean;
            },
            .array => {
                var body = f.body;
                if (cmd.op == .members or cmd.op == .scan) {
                    if (body.len < 8) {
                        r.err = error.ProtocolError;
                        return;
                    }
                    r.cursor = std.mem.readInt(u64, body[0..8], .little);
                    body = body[8..];
                }
                r.array = codec.decodeArray(self.allocator, body) catch |e| {
                    r.err = if (e == error.OutOfMemory) error.OutOfMemory else error.ProtocolError;
                    return;
                };
                r.found = true;
            },
            .map => {
                r.map = codec.decodeMap(self.allocator, f.body) catch |e| {
                    r.err = if (e == error.OutOfMemory) error.OutOfMemory else error.ProtocolError;
                    return;
                };
                r.found = true;
            },
            .err => {
                codec.decodeError(f, &self.last_error);
                r.err = error.ServerError;
            },
            else => r.err = error.ProtocolError,
        }
    }

    /// Pipeline (envelope=false) or BATCH envelope (true). Results
    /// slice must hold cmds.len entries; caller deinits each Result.
    /// Returns number of results filled.
    pub fn execV2(self: *Client, cmds: []const Cmd, results: []Result, envelope: bool) Error!usize {
        if (self.closed) return error.Closed;
        self.wbuf.clearRetainingCapacity();
        if (envelope) {
            if (!self.hello.?.hasFeature(Feature.batch)) {
                self.setError(.feature, .not_executed, "BATCH not negotiated");
                return error.ServerError;
            }
            self.sub_buf.clearRetainingCapacity();
            for (cmds) |cmd| try self.encodeCmdV2(&self.sub_buf, cmd, null);
            if (self.sub_buf.items.len > self.hello.?.max_frame_body_to_server) {
                self.setError(.too_large, .not_executed, "batch over max_frame_body");
                return error.InvalidArgument;
            }
            var hdr: [8]u8 = .{ @intFromEnum(Op.batch), codec.flag_batch, 0, 0, 0, 0, 0, 0 };
            std.mem.writeInt(u32, hdr[4..8], @intCast(self.sub_buf.items.len), .little);
            self.wbuf.appendSlice(self.allocator, &hdr) catch return error.OutOfMemory;
            self.wbuf.appendSlice(self.allocator, self.sub_buf.items) catch return error.OutOfMemory;
        } else {
            for (cmds) |cmd| try self.encodeCmdV2(&self.wbuf, cmd, null);
        }
        sendAll(self.fd, self.wbuf.items) catch |err| {
            self.closed = true;
            self.setError(.none, .maybe_committed, "write failed");
            return err;
        };
        if (envelope) return self.readBatchReply(cmds, results);
        // Pipeline values share one arena allocation (borrowed
        // slices, valid until the next call on this client).
        self.arena_mode = cmds.len > 1;
        if (self.arena_mode) self.value_arena.clearRetainingCapacity();
        defer self.arena_mode = false;
        // Arena may reallocate while appending: record offsets and
        // fix borrowed slices up at the end.
        var fixups: std.ArrayList(struct { idx: usize, off: usize, len: usize }) = .empty;
        defer fixups.deinit(self.allocator);
        for (cmds, 0..) |cmd, i| {
            if (cmd.opts.quiet) {
                results[i] = .{};
                continue;
            }
            const f = self.readReply() catch |err| {
                self.closed = true;
                self.setError(.none, .maybe_committed, "read failed");
                return err;
            };
            self.resultFromFrame(cmd, f, &results[i]);
            if (results[i].value_borrowed) {
                if (results[i].value) |v| {
                    const off = @intFromPtr(v.ptr) - @intFromPtr(self.value_arena.items.ptr);
                    fixups.append(self.allocator, .{ .idx = i, .off = off, .len = v.len }) catch return error.OutOfMemory;
                }
            }
            if (results[i].err != null and results[i].err.? == error.ProtocolError) {
                self.closed = true;
                return error.ProtocolError;
            }
        }
        for (fixups.items) |fx| {
            results[fx.idx].value = self.value_arena.items[fx.off .. fx.off + fx.len];
        }
        return cmds.len;
    }

    fn readBatchReply(self: *Client, cmds: []const Cmd, results: []Result) Error!usize {
        var non_quiet: usize = 0;
        for (cmds, 0..) |cmd, i| {
            results[i] = .{};
            if (!cmd.opts.quiet) non_quiet += 1;
        }
        var slot: usize = 0;
        while (true) {
            const f = self.readReply() catch |err| {
                self.closed = true;
                self.setError(.none, .maybe_committed, "batch read failed");
                return err;
            };
            if (f.typ == .err) {
                codec.decodeError(f, &self.last_error);
                for (cmds, 0..) |cmd, i| {
                    if (!cmd.opts.quiet) results[i].err = error.ServerError;
                }
                return cmds.len;
            }
            if (f.typ != .batch_reply) {
                self.closed = true;
                return error.ProtocolError;
            }
            var body = f.body;
            while (body.len > 0) {
                const total = codec.frameTotal(body, self.hello.?.max_frame_body) catch {
                    self.closed = true;
                    return error.ProtocolError;
                };
                if (total == 0 or total > body.len) {
                    self.closed = true;
                    return error.ProtocolError;
                }
                const sf = codec.decodeFrame(body[0..total]) catch {
                    self.closed = true;
                    return error.ProtocolError;
                };
                body = body[total..];
                // Map slot to next non-quiet cmd.
                var idx: usize = 0;
                var seen: usize = 0;
                for (cmds, 0..) |cmd, i| {
                    if (cmd.opts.quiet) continue;
                    if (seen == slot) {
                        idx = i;
                        break;
                    }
                    seen += 1;
                }
                if (slot >= non_quiet) {
                    self.closed = true;
                    return error.ProtocolError;
                }
                slot += 1;
                self.resultFromFrame(cmds[idx], sf, &results[idx]);
            }
            if (f.flags & codec.flag_more == 0) break;
        }
        if (slot != non_quiet) {
            self.closed = true;
            return error.ProtocolError;
        }
        return cmds.len;
    }

    // ---- v1 line protocol ----

    fn validToken(s: []const u8) bool {
        if (s.len == 0 or s.len > 256) return false;
        for (s) |ch| {
            if (ch < 0x21 or ch > 0x7e) return false;
        }
        return true;
    }

    fn appendCmdV1(self: *Client, list: *std.ArrayList(u8), cmd: Cmd) Error!void {
        const a = self.allocator;
        if (cmd.opts.quiet or cmd.opts.durability != .server_default or
            cmd.opts.deadline_ms > 0 or cmd.opts.idempotency_key != null)
        {
            self.setError(.none, .not_executed, "v2 options on v1 connection");
            return error.Unsupported;
        }
        const w = struct {
            fn f(l: *std.ArrayList(u8), al: std.mem.Allocator, parts: []const []const u8) Error!void {
                for (parts) |p| l.appendSlice(al, p) catch return error.OutOfMemory;
            }
        }.f;
        switch (cmd.op) {
            .ping => {
                if (cmd.value.len > 0) return error.Unsupported;
                try w(list, a, &.{"PING\n"});
            },
            .get, .del, .incr, .card, .ttl => {
                if (!validToken(cmd.key)) return error.InvalidArgument;
                const name = switch (cmd.op) {
                    .get => "GET ",
                    .del => "DEL ",
                    .incr => "INCR ",
                    .card => "CARD ",
                    .ttl => "TTL ",
                    else => unreachable,
                };
                try w(list, a, &.{ name, cmd.key, "\n" });
            },
            .set, .addset, .hasset, .delset, .publish => {
                if (!validToken(cmd.key) or !validToken(cmd.value)) return error.InvalidArgument;
                const name = switch (cmd.op) {
                    .set => "SET ",
                    .addset => "ADDSET ",
                    .hasset => "HASSET ",
                    .delset => "DELSET ",
                    .publish => "PUBLISH ",
                    else => unreachable,
                };
                try w(list, a, &.{ name, cmd.key, " ", cmd.value, "\n" });
            },
            .incrby => {
                if (!validToken(cmd.key)) return error.InvalidArgument;
                var nb: [24]u8 = undefined;
                const ns = std.fmt.bufPrint(&nb, "{d}", .{cmd.delta}) catch unreachable;
                try w(list, a, &.{ "INCRBY ", cmd.key, " ", ns, "\n" });
            },
            .expire => {
                if (!validToken(cmd.key) or cmd.ttl_ms <= 0) return error.InvalidArgument;
                var nb: [24]u8 = undefined;
                const secs = @divTrunc(cmd.ttl_ms + 999, 1000);
                const ns = std.fmt.bufPrint(&nb, "{d}", .{secs}) catch unreachable;
                try w(list, a, &.{ "EXPIRE ", cmd.key, " ", ns, "\n" });
            },
            else => {
                self.setError(.none, .not_executed, "operation requires protocol v2");
                return error.Unsupported;
            },
        }
    }

    fn readLine(self: *Client) Error![]const u8 {
        while (true) {
            const buf = self.rbuf[self.rlo..self.rhi];
            if (std.mem.indexOfScalar(u8, buf, '\n')) |i| {
                const line = buf[0..i];
                self.rlo += i + 1;
                if (self.rlo == self.rhi) {
                    self.rlo = 0;
                    self.rhi = 0;
                }
                return line;
            }
            if (buf.len > 8192 + 256) return error.ProtocolError;
            try self.readMore();
        }
    }

    fn parseReplyV1(self: *Client, cmd: Cmd, line_in: []const u8, r: *Result) void {
        r.* = .{};
        var line = line_in;
        if (line.len > 0 and line[line.len - 1] == '\r') line = line[0 .. line.len - 1];
        if (line.len == 0) {
            r.err = error.ProtocolError;
            return;
        }
        switch (line[0]) {
            '-' => {
                self.setError(.none, .executed_failed, if (line.len > 5) line[5..] else "server error");
                r.err = error.ServerError;
            },
            '+' => {
                if (cmd.op == .ping and std.mem.eql(u8, line, "+PONG")) return;
                if ((cmd.op == .set or cmd.op == .addset) and std.mem.eql(u8, line, "+OK")) return;
                r.err = error.ProtocolError;
            },
            '$' => {
                if (cmd.op != .get) {
                    r.err = error.ProtocolError;
                    return;
                }
                if (std.mem.eql(u8, line, "$-1")) return;
                r.found = true;
                r.value = self.allocator.dupe(u8, line[1..]) catch {
                    r.err = error.OutOfMemory;
                    return;
                };
            },
            ':' => {
                const n = std.fmt.parseInt(i64, line[1..], 10) catch {
                    r.err = error.ProtocolError;
                    return;
                };
                r.total = n;
                r.found = n != 0;
                r.boolean = n != 0;
            },
            else => r.err = error.ProtocolError,
        }
    }

    pub fn execV1(self: *Client, cmds: []const Cmd, results: []Result) Error!usize {
        if (self.closed) return error.Closed;
        self.wbuf.clearRetainingCapacity();
        for (cmds) |cmd| try self.appendCmdV1(&self.wbuf, cmd);
        sendAll(self.fd, self.wbuf.items) catch |err| {
            self.closed = true;
            self.setError(.none, .maybe_committed, "write failed");
            return err;
        };
        for (cmds, 0..) |cmd, i| {
            const line = self.readLine() catch |err| {
                self.closed = true;
                self.setError(.none, .maybe_committed, "read failed");
                return err;
            };
            // Copy line: parseReplyV1 dupes value, but line aliases
            // rbuf which readLine may compact on next call only.
            self.parseReplyV1(cmd, line, &results[i]);
        }
        return cmds.len;
    }

    /// Pipeline cmds in one write; results filled in order.
    pub fn pipeline(self: *Client, cmds: []const Cmd, results: []Result) Error!usize {
        if (self.proto == 2) return self.execV2(cmds, results, false);
        return self.execV1(cmds, results);
    }

    /// BATCH envelope (v2; pipeline on v1). Not a transaction.
    pub fn batchEnvelope(self: *Client, cmds: []const Cmd, results: []Result) Error!usize {
        if (self.proto == 2) return self.execV2(cmds, results, true);
        return self.execV1(cmds, results);
    }

    fn one(self: *Client, cmd: Cmd) Error!Result {
        var results: [1]Result = .{.{}};
        _ = try self.pipeline(&.{cmd}, &results);
        if (results[0].err) |e| {
            var r = results[0];
            r.deinit(self.allocator);
            return e;
        }
        return results[0];
    }

    // ---- typed operations ----

    pub fn ping(self: *Client) Error!void {
        var r = try self.one(Cmd.ping());
        r.deinit(self.allocator);
    }

    /// Owned echo payload; caller frees.
    pub fn pingPayload(self: *Client, payload: []const u8) Error![]u8 {
        var r = try self.one(Cmd.pingPayload(payload));
        defer r.deinit(self.allocator);
        const v = r.value orelse return self.allocator.dupe(u8, "") catch error.OutOfMemory;
        r.value = null;
        return v;
    }

    /// Owned value or null; caller frees.
    pub fn get(self: *Client, key: []const u8) Error!?[]u8 {
        var r = try self.one(Cmd.get(key));
        defer r.deinit(self.allocator);
        if (!r.found) return null;
        const v = r.value.?;
        r.value = null;
        return v;
    }

    /// Zero-alloc GET into caller buffer (v2; v1 copies from line).
    /// Returns slice of buf, or null on miss. BufferTooSmall via
    /// error.InvalidArgument when value does not fit.
    pub fn getInto(self: *Client, key: []const u8, buf: []u8) Error!?[]u8 {
        if (self.proto != 2) {
            const v = (try self.get(key)) orelse return null;
            defer self.allocator.free(v);
            if (v.len > buf.len) return error.InvalidArgument;
            @memcpy(buf[0..v.len], v);
            return buf[0..v.len];
        }
        if (self.closed) return error.Closed;
        self.wbuf.clearRetainingCapacity();
        try self.encodeCmdV2(&self.wbuf, Cmd.get(key), null);
        sendAll(self.fd, self.wbuf.items) catch |err| {
            self.closed = true;
            self.setError(.none, .maybe_committed, "write failed");
            return err;
        };
        const f = self.readReply() catch |err| {
            self.closed = true;
            self.setError(.none, .maybe_committed, "read failed");
            return err;
        };
        switch (f.typ) {
            .null => return null,
            .value => {
                if (f.body.len > buf.len) return error.InvalidArgument;
                @memcpy(buf[0..f.body.len], f.body);
                return buf[0..f.body.len];
            },
            .err => {
                codec.decodeError(f, &self.last_error);
                return error.ServerError;
            },
            else => return error.ProtocolError,
        }
    }

    pub fn set(self: *Client, key: []const u8, value: []const u8) Error!void {
        var r = try self.one(Cmd.set(key, value));
        r.deinit(self.allocator);
    }

    /// Fire-and-forget SET: success means flushed, not applied.
    pub fn setQuiet(self: *Client, key: []const u8, value: []const u8) Error!void {
        var r = try self.one(Cmd.set(key, value).quiet());
        r.deinit(self.allocator);
    }

    pub fn del(self: *Client, key: []const u8) Error!bool {
        var r = try self.one(Cmd.del(key));
        defer r.deinit(self.allocator);
        return if (self.proto == 2) r.total != 0 else r.found;
    }

    pub fn incr(self: *Client, key: []const u8) Error!i64 {
        var r = try self.one(Cmd.incr(key));
        defer r.deinit(self.allocator);
        return r.total;
    }

    pub fn incrBy(self: *Client, key: []const u8, delta: i64) Error!i64 {
        var r = try self.one(Cmd.incrBy(key, delta));
        defer r.deinit(self.allocator);
        return r.total;
    }

    pub fn decrBy(self: *Client, key: []const u8, delta: i64) Error!i64 {
        var r = try self.one(Cmd.decrBy(key, delta));
        defer r.deinit(self.allocator);
        return r.total;
    }

    pub fn setCtr(self: *Client, key: []const u8, value: i64) Error!void {
        var r = try self.one(Cmd.setCtr(key, value));
        r.deinit(self.allocator);
    }

    pub fn addSet(self: *Client, key: []const u8, member: []const u8) Error!void {
        var r = try self.one(Cmd.addSet(key, member));
        r.deinit(self.allocator);
    }

    pub fn delSet(self: *Client, key: []const u8, member: []const u8) Error!bool {
        var r = try self.one(Cmd.delSet(key, member));
        defer r.deinit(self.allocator);
        return if (self.proto == 2) r.total != 0 else r.found;
    }

    pub fn hasSet(self: *Client, key: []const u8, member: []const u8) Error!bool {
        var r = try self.one(Cmd.hasSet(key, member));
        defer r.deinit(self.allocator);
        return if (self.proto == 2) r.boolean else r.found;
    }

    pub fn card(self: *Client, key: []const u8) Error!i64 {
        var r = try self.one(Cmd.card(key));
        defer r.deinit(self.allocator);
        return r.total;
    }

    pub fn members(self: *Client, key: []const u8, cursor: u64, count: u32) Error!Result {
        return self.one(Cmd.members(key, cursor, count));
    }

    pub fn expire(self: *Client, key: []const u8, ttl_ms: i64) Error!bool {
        var r = try self.one(Cmd.expire(key, ttl_ms));
        defer r.deinit(self.allocator);
        return if (self.proto == 2) r.boolean else r.found;
    }

    /// Remaining TTL ms; -1 no expiry, -2 no key (v1 seconds scaled).
    pub fn ttl(self: *Client, key: []const u8) Error!i64 {
        var r = try self.one(Cmd.ttl(key));
        defer r.deinit(self.allocator);
        if (self.proto == 2 or r.total < 0) return r.total;
        return r.total * 1000;
    }

    pub fn setEx(self: *Client, key: []const u8, value: []const u8, ttl_ms: i64) Error!void {
        var r = try self.one(Cmd.setEx(key, value, ttl_ms));
        r.deinit(self.allocator);
    }

    pub fn addSetEx(self: *Client, key: []const u8, member: []const u8, ttl_ms: i64) Error!void {
        var r = try self.one(Cmd.addSetEx(key, member, ttl_ms));
        r.deinit(self.allocator);
    }

    pub fn publish(self: *Client, channel: []const u8, payload: []const u8) Error!i64 {
        var r = try self.one(Cmd.publish(channel, payload));
        defer r.deinit(self.allocator);
        return r.total;
    }

    pub fn publishQuiet(self: *Client, channel: []const u8, payload: []const u8) Error!void {
        var r = try self.one(Cmd.publish(channel, payload).quiet());
        r.deinit(self.allocator);
    }

    pub fn subscribe(self: *Client, channel: []const u8) Error!void {
        if (self.proto != 2) return error.Unsupported;
        var r = try self.one(Cmd.subscribe(channel));
        r.deinit(self.allocator);
        try self.trackSub(channel, false);
    }

    pub fn psubscribe(self: *Client, pattern: []const u8) Error!void {
        if (self.proto != 2) return error.Unsupported;
        var r = try self.one(Cmd.psubscribe(pattern));
        r.deinit(self.allocator);
        try self.trackSub(pattern, true);
    }

    fn trackSub(self: *Client, channel: []const u8, pattern: bool) Error!void {
        for (self.subs.items) |s| {
            if (s.pattern == pattern and std.mem.eql(u8, s.channel, channel)) return;
        }
        const dup = self.allocator.dupe(u8, channel) catch return error.OutOfMemory;
        self.subs.append(self.allocator, .{ .channel = dup, .pattern = pattern }) catch
            return error.OutOfMemory;
    }

    pub fn unsubscribe(self: *Client, channel: []const u8) Error!void {
        if (self.proto != 2) return error.Unsupported;
        var r = try self.one(Cmd.unsubscribe(channel));
        r.deinit(self.allocator);
        if (channel.len == 0) {
            for (self.subs.items) |s| self.allocator.free(s.channel);
            self.subs.clearRetainingCapacity();
        } else {
            var i: usize = 0;
            while (i < self.subs.items.len) {
                if (std.mem.eql(u8, self.subs.items[i].channel, channel)) {
                    self.allocator.free(self.subs.items[i].channel);
                    _ = self.subs.orderedRemove(i);
                } else i += 1;
            }
        }
    }

    /// Wait for the next push (queued or arriving). timeout_ms 0 =
    /// poll once. Caller owns the returned push.
    pub fn waitPush(self: *Client, timeout_ms: u32) Error!?OwnedPush {
        if (self.nextPush()) |p| return p;
        if (self.proto != 2) return error.Unsupported;
        setTimeout(self.fd, timeout_ms);
        defer setTimeout(self.fd, self.options.timeout_ms);
        while (true) {
            const f = self.readRawFrame(self.hello.?.max_frame_body) catch |err| {
                if (err == error.Timeout) return null;
                self.closed = true;
                return err;
            };
            if (f.typ == .push) {
                self.deliverPush(f);
                if (self.nextPush()) |p| return p;
                // on_push callback consumed it.
                return null;
            }
            // A reply with no waiter: stream desync.
            self.closed = true;
            return error.ProtocolError;
        }
    }

    pub fn channels(self: *Client, pattern: []const u8) Error!Result {
        return self.one(Cmd.channels(pattern));
    }

    pub fn stats(self: *Client) Error!Result {
        return self.one(Cmd.stats());
    }

    pub fn cancel(self: *Client, id: u32) Error!bool {
        var r = try self.one(Cmd.cancel(id));
        defer r.deinit(self.allocator);
        return r.total != 0;
    }

    pub fn hset(self: *Client, key: []const u8, field: []const u8, value: []const u8) Error!void {
        var r = try self.one(Cmd.hset(key, field, value));
        r.deinit(self.allocator);
    }

    pub fn hget(self: *Client, key: []const u8, field: []const u8) Error!?[]u8 {
        var r = try self.one(Cmd.hget(key, field));
        defer r.deinit(self.allocator);
        if (!r.found) return null;
        const v = r.value.?;
        r.value = null;
        return v;
    }

    pub fn hdel(self: *Client, key: []const u8, field: []const u8) Error!bool {
        var r = try self.one(Cmd.hdel(key, field));
        defer r.deinit(self.allocator);
        return r.total != 0;
    }

    pub fn hgetall(self: *Client, key: []const u8) Error!Result {
        return self.one(Cmd.hgetall(key));
    }

    pub fn hlen(self: *Client, key: []const u8) Error!i64 {
        var r = try self.one(Cmd.hlen(key));
        defer r.deinit(self.allocator);
        return r.total;
    }

    pub fn hincrBy(self: *Client, key: []const u8, field: []const u8, delta: i64) Error!i64 {
        var r = try self.one(Cmd.hincrBy(key, field, delta));
        defer r.deinit(self.allocator);
        return r.total;
    }

    pub fn scan(self: *Client, prefix: []const u8, cursor: u64, count: u32) Error!Result {
        return self.one(Cmd.scan(prefix, cursor, count));
    }

    pub fn mget(self: *Client, keys: []const []const u8) Error!Result {
        return self.one(Cmd.mget(keys));
    }

    pub fn mset(self: *Client, pairs: []const Pair) Error!i64 {
        var r = try self.one(Cmd.mset(pairs));
        defer r.deinit(self.allocator);
        return r.total;
    }
};

/// Reusable batch builder (explicit auto-batch unit for Zig: queue
/// same-tick calls, send once via pipeline/envelope).
pub const Batch = struct {
    cmds: std.ArrayList(Cmd) = .empty,

    pub fn deinit(self: *Batch, allocator: std.mem.Allocator) void {
        self.cmds.deinit(allocator);
    }
    pub fn reset(self: *Batch) void {
        self.cmds.clearRetainingCapacity();
    }
    pub fn add(self: *Batch, allocator: std.mem.Allocator, cmd: Cmd) Error!void {
        self.cmds.append(allocator, cmd) catch return error.OutOfMemory;
    }
    pub fn get(self: *Batch, allocator: std.mem.Allocator, key: []const u8) Error!void {
        return self.add(allocator, Cmd.get(key));
    }
    pub fn set(self: *Batch, allocator: std.mem.Allocator, key: []const u8, value: []const u8) Error!void {
        return self.add(allocator, Cmd.set(key, value));
    }
    pub fn incr(self: *Batch, allocator: std.mem.Allocator, key: []const u8) Error!void {
        return self.add(allocator, Cmd.incr(key));
    }
    pub fn pipeline(self: *Batch, client: *Client, results: []Result) Error!usize {
        return client.pipeline(self.cmds.items, results);
    }
    pub fn envelope(self: *Batch, client: *Client, results: []Result) Error!usize {
        return client.batchEnvelope(self.cmds.items, results);
    }
};

/// Bounded thread-safe pool. Broken clients are discarded on release
/// and replaced lazily; operations are never retried.
pub const Pool = struct {
    allocator: std.mem.Allocator,
    host: []u8,
    port: u16,
    options: Options,
    size: usize,
    mutex: Mutex = .{},
    cond: Condition = .{},
    idle: std.ArrayList(*Client) = .empty,
    total: usize = 0,
    is_closed: bool = false,
    ping_on_acquire: bool = false,

    pub fn init(allocator: std.mem.Allocator, host: []const u8, port: u16, size: usize, options: Options) Error!Pool {
        return .{
            .allocator = allocator,
            .host = allocator.dupe(u8, host) catch return error.OutOfMemory,
            .port = port,
            .options = options,
            .size = if (size == 0) 8 else size,
        };
    }

    pub fn deinit(self: *Pool) void {
        self.mutex.lock();
        self.is_closed = true;
        const idle = self.idle;
        self.idle = .empty;
        self.mutex.unlock();
        self.cond.broadcast();
        for (idle.items) |c| {
            c.close();
            c.deinit();
            self.allocator.destroy(c);
        }
        var idle_mut = idle;
        idle_mut.deinit(self.allocator);
        self.allocator.free(self.host);
    }

    /// wait_ms: -1 wait forever, 0 fail fast (error.Timeout).
    pub fn acquire(self: *Pool, wait_ms: i64) Error!*Client {
        const deadline = if (wait_ms > 0) milliNow() + wait_ms else 0;
        while (true) {
            self.mutex.lock();
            if (self.is_closed) {
                self.mutex.unlock();
                return error.Closed;
            }
            if (self.idle.items.len > 0) {
                const c = self.idle.pop().?;
                self.mutex.unlock();
                if (self.ping_on_acquire) {
                    c.ping() catch {
                        self.discard(c);
                        continue;
                    };
                }
                return c;
            }
            if (self.total < self.size) {
                self.total += 1;
                self.mutex.unlock();
                const c = self.allocator.create(Client) catch {
                    self.mutex.lock();
                    self.total -= 1;
                    self.mutex.unlock();
                    return error.OutOfMemory;
                };
                c.* = Client.connect(self.allocator, self.host, self.port, self.options) catch |err| {
                    self.allocator.destroy(c);
                    self.mutex.lock();
                    self.total -= 1;
                    self.cond.signal();
                    self.mutex.unlock();
                    return err;
                };
                return c;
            }
            if (wait_ms == 0) {
                self.mutex.unlock();
                return error.Timeout;
            }
            if (wait_ms > 0) {
                const remain = deadline - milliNow();
                if (remain <= 0) {
                    self.mutex.unlock();
                    return error.Timeout;
                }
                self.cond.timedWait(&self.mutex, @intCast(remain)) catch {
                    self.mutex.unlock();
                    return error.Timeout;
                };
            } else {
                self.cond.wait(&self.mutex);
            }
            self.mutex.unlock();
        }
    }

    fn discard(self: *Pool, c: *Client) void {
        c.close();
        c.deinit();
        self.allocator.destroy(c);
        self.mutex.lock();
        self.total -= 1;
        self.mutex.unlock();
        self.cond.signal();
    }

    pub fn release(self: *Pool, c: *Client) void {
        if (c.isClosed()) {
            self.discard(c);
            return;
        }
        self.mutex.lock();
        if (self.is_closed) {
            self.mutex.unlock();
            self.discard(c);
            return;
        }
        self.idle.append(self.allocator, c) catch {
            self.mutex.unlock();
            self.discard(c);
            return;
        };
        self.mutex.unlock();
        self.cond.signal();
    }
};

fn milliNow() i64 {
    var ts: linux.timespec = undefined;
    _ = linux.clock_gettime(linux.CLOCK.MONOTONIC, &ts);
    return ts.sec * 1000 + @divTrunc(ts.nsec, 1_000_000);
}

/// Concurrent auto-batching client over ONE v2 connection: threads
/// submit, a flusher coalesces queued same-tick requests into one
/// write, correlation ids demux replies. Transport failure fails all
/// in-flight requests with maybe_committed; never auto-retries.
pub const MuxClient = struct {
    allocator: std.mem.Allocator,
    client: Client,
    mutex: Mutex = .{},
    cond: Condition = .{},
    queue: std.ArrayList(*Req) = .empty,
    pending: std.AutoHashMap(u32, *Req),
    next_id: u32 = 0,
    terminal: ?Error = null,
    stopping: bool = false,
    flusher_thread: ?std.Thread = null,
    reader_thread: ?std.Thread = null,
    write_mutex: Mutex = .{},
    max_batch: usize = 1024,

    const Req = struct {
        cmd: Cmd,
        id: u32 = 0,
        result: Result = .{},
        err: ?Error = null,
        done: bool = false,
        cond: Condition = .{},
    };

    pub fn connect(allocator: std.mem.Allocator, host: []const u8, port: u16, options_in: Options) Error!*MuxClient {
        var options = options_in;
        if (options.protocol == .auto) options.protocol = .v2;
        options.features_required |= Feature.has_id;
        const self = allocator.create(MuxClient) catch return error.OutOfMemory;
        errdefer allocator.destroy(self);
        self.* = .{
            .allocator = allocator,
            .client = try Client.connect(allocator, host, port, options),
            .pending = std.AutoHashMap(u32, *Req).init(allocator),
        };
        if (self.client.proto != 2 or !self.client.hello.?.hasFeature(Feature.has_id)) {
            self.client.deinit();
            return error.Unsupported;
        }
        if (self.client.hello.?.max_inflight_frames > 0)
            self.max_batch = @min(self.max_batch, self.client.hello.?.max_inflight_frames);
        self.flusher_thread = std.Thread.spawn(.{}, flusherMain, .{self}) catch return error.IoError;
        self.reader_thread = std.Thread.spawn(.{}, readerMain, .{self}) catch return error.IoError;
        return self;
    }

    pub fn submit(self: *MuxClient, cmd: Cmd) Error!Result {
        var req = Req{ .cmd = cmd };
        self.mutex.lock();
        if (self.terminal) |e| {
            self.mutex.unlock();
            return e;
        }
        self.queue.append(self.allocator, &req) catch {
            self.mutex.unlock();
            return error.OutOfMemory;
        };
        self.cond.signal();
        while (!req.done) req.cond.wait(&self.mutex);
        self.mutex.unlock();
        if (req.err) |e| {
            var r = req.result;
            r.deinit(self.allocator);
            return e;
        }
        if (req.result.err) |e| {
            var r = req.result;
            r.deinit(self.allocator);
            return e;
        }
        return req.result;
    }

    pub fn get(self: *MuxClient, key: []const u8) Error!?[]u8 {
        var r = try self.submit(Cmd.get(key));
        defer r.deinit(self.allocator);
        if (!r.found) return null;
        const v = r.value.?;
        r.value = null;
        return v;
    }

    pub fn set(self: *MuxClient, key: []const u8, value: []const u8) Error!void {
        var r = try self.submit(Cmd.set(key, value));
        r.deinit(self.allocator);
    }

    pub fn incr(self: *MuxClient, key: []const u8) Error!i64 {
        var r = try self.submit(Cmd.incr(key));
        defer r.deinit(self.allocator);
        return r.total;
    }

    fn flusherMain(self: *MuxClient) void {
        var batch: std.ArrayList(*Req) = .empty;
        defer batch.deinit(self.allocator);
        while (true) {
            batch.clearRetainingCapacity();
            self.mutex.lock();
            while (self.queue.items.len == 0 and !self.stopping)
                self.cond.wait(&self.mutex);
            if (self.stopping and self.queue.items.len == 0) {
                self.mutex.unlock();
                return;
            }
            const n = @min(self.queue.items.len, self.max_batch);
            for (self.queue.items[0..n]) |req| {
                self.next_id += 1;
                if (self.next_id == 0) self.next_id += 1;
                req.id = self.next_id;
                if (!req.cmd.opts.quiet) {
                    self.pending.put(req.id, req) catch {};
                }
                batch.append(self.allocator, req) catch {};
            }
            // Remove taken items.
            const rest = self.queue.items.len - n;
            std.mem.copyForwards(*Req, self.queue.items[0..rest], self.queue.items[n..]);
            self.queue.items.len = rest;
            self.mutex.unlock();

            var buf: std.ArrayList(u8) = .empty;
            defer buf.deinit(self.allocator);
            for (batch.items) |req| {
                self.client.encodeCmdV2(&buf, req.cmd, req.id) catch |err| {
                    self.mutex.lock();
                    _ = self.pending.remove(req.id);
                    req.err = err;
                    req.done = true;
                    req.cond.signal();
                    self.mutex.unlock();
                };
            }
            if (buf.items.len > 0) {
                self.write_mutex.lock();
                const werr = sendAll(self.client.fd, buf.items);
                self.write_mutex.unlock();
                if (werr) |_| {} else |err| {
                    self.fail(err);
                    return;
                }
            }
            self.mutex.lock();
            for (batch.items) |req| {
                if (req.cmd.opts.quiet and !req.done) {
                    req.done = true;
                    req.cond.signal();
                }
            }
            self.mutex.unlock();
        }
    }

    fn readerMain(self: *MuxClient) void {
        while (true) {
            const f = self.client.readReply() catch |err| {
                self.mutex.lock();
                const stopping = self.stopping;
                self.mutex.unlock();
                if (!stopping) self.fail(err);
                return;
            };
            const id = f.id orelse continue;
            self.mutex.lock();
            const req = self.pending.fetchRemove(id);
            self.mutex.unlock();
            const r = if (req) |kv| kv.value else continue;
            self.client.resultFromFrame(r.cmd, f, &r.result);
            self.mutex.lock();
            r.done = true;
            r.cond.signal();
            self.mutex.unlock();
        }
    }

    fn fail(self: *MuxClient, err: Error) void {
        self.mutex.lock();
        if (self.terminal == null) self.terminal = err;
        var it = self.pending.valueIterator();
        while (it.next()) |req| {
            req.*.err = err;
            req.*.done = true;
            req.*.cond.signal();
        }
        self.pending.clearRetainingCapacity();
        for (self.queue.items) |req| {
            req.err = err;
            req.done = true;
            req.cond.signal();
        }
        self.queue.clearRetainingCapacity();
        self.mutex.unlock();
        self.client.setError(.none, .maybe_committed, "mux transport failure");
        // Unblock reader.
        if (self.client.fd >= 0) _ = linux.shutdown(self.client.fd, linux.SHUT.RDWR);
    }

    pub fn close(self: *MuxClient) void {
        self.mutex.lock();
        self.stopping = true;
        if (self.terminal == null) self.terminal = error.Closed;
        var it = self.pending.valueIterator();
        while (it.next()) |req| {
            req.*.err = error.Closed;
            req.*.done = true;
            req.*.cond.signal();
        }
        self.pending.clearRetainingCapacity();
        self.mutex.unlock();
        self.cond.broadcast();
        if (self.client.fd >= 0) _ = linux.shutdown(self.client.fd, linux.SHUT.RDWR);
        if (self.flusher_thread) |t| t.join();
        if (self.reader_thread) |t| t.join();
        self.client.close();
        self.client.deinit();
        self.queue.deinit(self.allocator);
        self.pending.deinit();
        self.allocator.destroy(self);
    }
};
