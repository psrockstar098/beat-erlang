//! BEAT protocol bench worker: one process of the v1 vs v2 vs raw
//! load generator (bench/proto_bench.py coordinates workers).
//!
//! Client styles, same server build, same run:
//!   v1   line protocol, request built per op, reply parsed+checked
//!   v2   spec v2.2.1 binary framing (docs/protocol-v2.md):
//!        direct binary HELLO frame, 8-byte opcode/flags/key_len/
//!        body_len header, no HAS_ID, real BATCH envelope for the
//!        batch workload (one BATCH_REPLY, MORE splits counted)
//!   raw1 prebuilt v1 line bytes reused, replies counted by '\n'
//!   raw2 prebuilt v2 frame bytes reused, replies counted by frame
//!        length only (no status/value checks)
//! Raw is the hand-rolled ceiling reference; v1/v2 pay the honest
//! build+parse cost a competent SDK client pays.
//!
//! One worker = one epoll loop holding --conns connections. The
//! coordinator spawns several workers so fd limits and CPU spread
//! across processes; source IPs rotate across 127/8 aliases so the
//! ~28k ephemeral ports per (src,dst) pair never cap the ramp.
//!
//! Output: one JSON object on stdout. Latency is a geometric
//! histogram (1.02x buckets from 1us) so the coordinator can merge
//! workers exactly; a sample is one round (pipeline P requests ->
//! P replies), so pipeline-1 latency is exact per-op latency.

const std = @import("std");
const linux = std.os.linux;
const posix = std.posix;

const Proto = enum { v1, v2, raw1, raw2 };
const Workload = enum { seq, pipeline, batch, mixed, hotkey, value, pubsub, ramp };

const Config = struct {
    proto: Proto = .v1,
    workload: Workload = .pipeline,
    conns: usize = 100,
    pipeline: usize = 1,
    duration_ms: u64 = 3000,
    warmup_ms: u64 = 500,
    idle_ms: u64 = 0,
    value_size: usize = 16,
    keyspace: usize = 10000,
    port: u16 = 5555,
    src_base: u32 = 1, // third octet start for 127.0.<n>.1 sources
    pubs: usize = 4, // pubsub publishers (conns = subscribers)
    connect_timeout_ms: u64 = 60000,
    seed: u64 = 1,
};

fn nowNs() i128 {
    var ts: linux.timespec = undefined;
    _ = linux.clock_gettime(.MONOTONIC, &ts);
    return @as(i128, ts.sec) * 1_000_000_000 + ts.nsec;
}

fn errnoOf(ret: usize) linux.E {
    return linux.errno(ret);
}

const SockaddrIn = extern struct {
    family: u16,
    port: u16,
    addr: u32,
    zero: [8]u8 = .{0} ++ .{0} ++ .{0} ++ .{0} ++ .{0} ++ .{0} ++ .{0} ++ .{0},
};

fn sockaddr(ip: u32, port: u16) SockaddrIn {
    return .{
        .family = posix.AF.INET,
        .port = std.mem.nativeToBig(u16, port),
        .addr = std.mem.nativeToBig(u32, ip),
    };
}

const Hist = struct {
    // bucket i covers [1000*1.02^i, 1000*1.02^(i+1)) ns, i in 0..1023
    counts: [1024]u64 = @splat(0),
    n: u64 = 0,
    max_ns: u64 = 0,

    fn add(self: *Hist, ns: u64) void {
        self.n += 1;
        if (ns > self.max_ns) self.max_ns = ns;
        if (ns <= 1000) {
            self.counts[0] += 1;
            return;
        }
        const f = @log(@as(f64, @floatFromInt(ns)) / 1000.0) / @log(1.02);
        var i: usize = @intFromFloat(f);
        if (i >= 1024) i = 1023;
        self.counts[i] += 1;
    }
};

const ConnState = enum { connecting, hello, subscribing, active, dead };

const Conn = struct {
    fd: i32 = -1,
    state: ConnState = .connecting,
    is_pub: bool = false,
    out: std.ArrayList(u8) = .empty,
    out_sent: usize = 0,
    in: std.ArrayList(u8) = .empty,
    in_pos: usize = 0, // parse offset into in
    awaiting: usize = 0, // replies still owed for current round
    round_ops: usize = 0,
    round_start_ns: i128 = 0,
    op_counter: u64 = 0,
    want_write: bool = false,
};

var cfg: Config = .{};
var alloc: std.mem.Allocator = undefined;
var hist: Hist = .{};
var total_ops: u64 = 0;
var total_errors: u64 = 0;
var push_received: u64 = 0;
var connect_errors: u64 = 0;
var hello_mode: []const u8 = "none";
var hello_failed: bool = false;
var measuring: bool = false;
var deadline_ns: i128 = 0;
var value_buf: []u8 = undefined;
// Prebuilt raw requests (raw1/raw2): one round template per style.
var raw_round: []u8 = undefined;
var raw_round_ops: usize = 0;

fn isV2() bool {
    return cfg.proto == .v2 or cfg.proto == .raw2;
}
fn isRaw() bool {
    return cfg.proto == .raw1 or cfg.proto == .raw2;
}

// ---------- request building ----------

fn appendV1Op(out: *std.ArrayList(u8), op_index: u64, key_id: u64) !void {
    var buf: [256]u8 = undefined;
    switch (cfg.workload) {
        .mixed, .ramp => switch (op_index % 6) {
            0 => try out.appendSlice(alloc, "PING\n"),
            1 => {
                const s = try std.fmt.bufPrint(&buf, "SET bench:{d} {s}\n", .{ key_id, value_buf[0..@min(value_buf.len, 64)] });
                try out.appendSlice(alloc, s);
            },
            2 => {
                const s = try std.fmt.bufPrint(&buf, "GET bench:{d}\n", .{key_id});
                try out.appendSlice(alloc, s);
            },
            3 => {
                const s = try std.fmt.bufPrint(&buf, "INCR benchctr:{d}\n", .{key_id % 1024});
                try out.appendSlice(alloc, s);
            },
            4 => {
                const s = try std.fmt.bufPrint(&buf, "ADDSET benchset:{d} m{d}\n", .{ key_id % 1024, op_index % 4096 });
                try out.appendSlice(alloc, s);
            },
            else => {
                const s = try std.fmt.bufPrint(&buf, "HASSET benchset:{d} m{d}\n", .{ key_id % 1024, op_index % 4096 });
                try out.appendSlice(alloc, s);
            },
        },
        .hotkey => {
            if (op_index % 2 == 0) try out.appendSlice(alloc, "INCR hotkey\n") else try out.appendSlice(alloc, "GET hotkey\n");
        },
        .value => {
            if (op_index % 2 == 0) {
                const s = try std.fmt.bufPrint(&buf, "SET benchval:{d} ", .{key_id});
                try out.appendSlice(alloc, s);
                try out.appendSlice(alloc, value_buf);
                try out.appendSlice(alloc, "\n");
            } else {
                const s = try std.fmt.bufPrint(&buf, "GET benchval:{d}\n", .{key_id});
                try out.appendSlice(alloc, s);
            }
        },
        .pubsub => {
            const s = try std.fmt.bufPrint(&buf, "PUBLISH benchchan {s}\n", .{value_buf[0..@min(value_buf.len, 64)]});
            try out.appendSlice(alloc, s);
        },
        else => switch (op_index % 3) { // seq, pipeline, batch(v1 = pipeline)
            0 => {
                const s = try std.fmt.bufPrint(&buf, "GET bench:{d}\n", .{key_id});
                try out.appendSlice(alloc, s);
            },
            1 => {
                const s = try std.fmt.bufPrint(&buf, "SET bench:{d} {s}\n", .{ key_id, value_buf[0..@min(value_buf.len, 64)] });
                try out.appendSlice(alloc, s);
            },
            else => {
                const s = try std.fmt.bufPrint(&buf, "INCR benchctr:{d}\n", .{key_id % 1024});
                try out.appendSlice(alloc, s);
            },
        },
    }
}

fn fmtKey(buf: []u8, prefix: []const u8, n: u64) []const u8 {
    const id = if (cfg.keyspace == 0) n else n % cfg.keyspace;
    return std.fmt.bufPrint(buf, "{s}{d}", .{ prefix, id }) catch prefix;
}

// Spec v2.2.1 frame: opcode u8, flags u8, key_len u16le,
// body_len u32le, body = key ++ args (no HAS_ID/HAS_EXT here).
fn appendFrame(out: *std.ArrayList(u8), opcode: u8, flags: u8, key: []const u8, args: []const u8) !void {
    var hdr: [8]u8 = undefined;
    hdr[0] = opcode;
    hdr[1] = flags;
    std.mem.writeInt(u16, hdr[2..4], @intCast(key.len), .little);
    std.mem.writeInt(u32, hdr[4..8], @intCast(key.len + args.len), .little);
    try out.appendSlice(alloc, &hdr);
    try out.appendSlice(alloc, key);
    try out.appendSlice(alloc, args);
}

const Op = struct {
    const ping: u8 = 0x01;
    const get: u8 = 0x02;
    const set: u8 = 0x03;
    const incr: u8 = 0x05;
    const addset: u8 = 0x09;
    const hasset: u8 = 0x0b;
    const publish: u8 = 0x12;
    const subscribe: u8 = 0x13;
    const batch: u8 = 0x17;
};

fn memberArgs(buf: []u8, member: []const u8) []const u8 {
    std.mem.writeInt(u16, buf[0..2], @intCast(member.len), .little);
    @memcpy(buf[2..][0..member.len], member);
    return buf[0 .. 2 + member.len];
}

fn appendV2Op(out: *std.ArrayList(u8), op_index: u64) !void {
    var key_buf: [64]u8 = undefined;
    var member_buf: [64]u8 = undefined;
    var args_buf: [80]u8 = undefined;
    const val = value_buf[0..@min(value_buf.len, 64)];
    switch (cfg.workload) {
        .mixed, .ramp => switch (op_index % 6) {
            0 => try appendFrame(out, Op.ping, 0, "", ""),
            1 => try appendFrame(out, Op.set, 0, fmtKey(&key_buf, "bench:", op_index), val),
            2 => try appendFrame(out, Op.get, 0, fmtKey(&key_buf, "bench:", op_index), ""),
            3 => try appendFrame(out, Op.incr, 0, fmtKey(&key_buf, "benchctr:", op_index % 1024), ""),
            4 => try appendFrame(out, Op.addset, 0, fmtKey(&key_buf, "benchset:", op_index % 1024), memberArgs(&args_buf, std.fmt.bufPrint(&member_buf, "m{d}", .{op_index % 4096}) catch "m0")),
            else => try appendFrame(out, Op.hasset, 0, fmtKey(&key_buf, "benchset:", op_index % 1024), memberArgs(&args_buf, std.fmt.bufPrint(&member_buf, "m{d}", .{op_index % 4096}) catch "m0")),
        },
        .hotkey => {
            if (op_index % 2 == 0) try appendFrame(out, Op.incr, 0, "hotkey", "") else try appendFrame(out, Op.get, 0, "hotkey", "");
        },
        .value => {
            if (op_index % 2 == 0) try appendFrame(out, Op.set, 0, fmtKey(&key_buf, "benchval:", op_index), value_buf) else try appendFrame(out, Op.get, 0, fmtKey(&key_buf, "benchval:", op_index), "");
        },
        .pubsub => try appendFrame(out, Op.publish, 0, "benchchan", val),
        else => switch (op_index % 3) {
            0 => try appendFrame(out, Op.get, 0, fmtKey(&key_buf, "bench:", op_index), ""),
            1 => try appendFrame(out, Op.set, 0, fmtKey(&key_buf, "bench:", op_index), val),
            else => try appendFrame(out, Op.incr, 0, fmtKey(&key_buf, "benchctr:", op_index % 1024), ""),
        },
    }
}

// One v2 round: batch workload = one BATCH envelope (flag bit 2)
// tiling p sub-frames, answered by one BATCH_REPLY (MORE splits
// possible); every other workload = p pipelined frames.
fn appendV2Round(out: *std.ArrayList(u8), start_index: u64, p: usize) !void {
    if (cfg.workload != .batch) {
        for (0..p) |i| try appendV2Op(out, start_index + i);
        return;
    }
    var subs: std.ArrayList(u8) = .empty;
    defer subs.deinit(alloc);
    for (0..p) |i| try appendV2Op(&subs, start_index + i);
    try appendFrame(out, Op.batch, 0x04, "", subs.items);
}

fn v2Awaiting(p: usize) usize {
    return if (cfg.workload == .batch) 1 else p;
}

// Direct binary HELLO (spec entry path 1): fixed 40-byte body,
// all features supported, none required, directional limits at
// spec maxima (frame 16 MiB, value 1 MiB, push 256 KiB).
fn appendHello(out: *std.ArrayList(u8)) !void {
    var body: [40]u8 = @splat(0);
    std.mem.writeInt(u16, body[0..2], 2, .little);
    std.mem.writeInt(u16, body[2..4], 2, .little);
    std.mem.writeInt(u32, body[4..8], 0x3ff, .little); // features supported
    std.mem.writeInt(u32, body[12..16], 16 * 1024 * 1024, .little);
    std.mem.writeInt(u32, body[16..20], 1024 * 1024, .little);
    std.mem.writeInt(u32, body[20..24], 256 * 1024, .little);
    try appendFrame(out, 0x00, 0, "", &body);
}

fn buildRound(c: *Conn) !void {
    c.out.clearRetainingCapacity();
    c.out_sent = 0;
    const p = cfg.pipeline;
    if (isRaw()) {
        try c.out.appendSlice(alloc, raw_round);
        c.round_ops = raw_round_ops;
        c.awaiting = if (cfg.proto == .raw2) v2Awaiting(raw_round_ops) else raw_round_ops;
        c.op_counter += raw_round_ops;
        return;
    }
    // batch workload: v2 = one BATCH envelope of p sub-frames;
    // v1 has no batch verb, so v1 batch = p lines in one send.
    if (isV2()) {
        try appendV2Round(&c.out, c.op_counter, p);
    } else {
        for (0..p) |i| {
            const idx = c.op_counter + i;
            const key_id = if (cfg.keyspace == 0) idx else idx % cfg.keyspace;
            try appendV1Op(&c.out, idx, key_id);
        }
    }
    c.round_ops = p;
    c.awaiting = if (isV2()) v2Awaiting(p) else p;
    c.op_counter += p;
}

fn buildRawRound() !void {
    var out: std.ArrayList(u8) = .empty;
    const p = cfg.pipeline;
    if (cfg.proto == .raw1) {
        for (0..p) |i| try appendV1Op(&out, i, i % @max(cfg.keyspace, 1));
    } else {
        try appendV2Round(&out, 0, p);
    }
    raw_round = try out.toOwnedSlice(alloc);
    raw_round_ops = p;
}



// ---------- reply parsing ----------
// Returns replies completed in this buffer pass. Push deliveries are
// counted separately and never satisfy a round.
fn parseReplies(c: *Conn) usize {
    var done: usize = 0;
    if (isV2()) {
        // Spec reply frame: type u8, flags u8, key_len u16le,
        // body_len u32le, optional id u32 (HAS_ID), body.
        // PUSH (0x08) never satisfies a round; BATCH_REPLY (0x09)
        // satisfies it only on the final (non-MORE) frame; ERROR
        // (0x07) counts as an error and completes the round.
        while (true) {
            const avail = c.in.items.len - c.in_pos;
            if (avail < 8) break;
            const typ = c.in.items[c.in_pos];
            const flags = c.in.items[c.in_pos + 1];
            const body_len = std.mem.readInt(u32, c.in.items[c.in_pos + 4 ..][0..4], .little);
            const total = 8 + @as(usize, if (flags & 0x02 != 0) 4 else 0) + @as(usize, body_len);
            if (avail < total) break;
            if (typ == 0x08) {
                push_received += 1;
            } else if (typ == 0x09) {
                if (flags & 0x04 == 0) done += 1; // MORE bit: split continues
            } else {
                if (!isRaw() and (typ == 0x07 or typ > 0x09)) total_errors += 1;
                done += 1;
            }
            c.in_pos += total;
        }
    } else {
        // v1 lines; '!' push lines never satisfy a round.
        var i = c.in_pos;
        while (i < c.in.items.len) {
            if (c.in.items[i] == '\n') {
                const line_start = c.in_pos;
                if (c.in.items[line_start] == '!') {
                    push_received += 1;
                } else {
                    if (!isRaw() and c.in.items[line_start] == '-') total_errors += 1;
                    done += 1;
                }
                c.in_pos = i + 1;
            }
            i += 1;
        }
    }
    if (c.in_pos == c.in.items.len) {
        c.in.clearRetainingCapacity();
        c.in_pos = 0;
    } else if (c.in_pos > 65536) {
        const rest = c.in.items[c.in_pos..];
        std.mem.copyForwards(u8, c.in.items[0..rest.len], rest);
        c.in.shrinkRetainingCapacity(rest.len);
        c.in_pos = 0;
    }
    return done;
}


// ---------- socket helpers ----------

fn makeConn(index: usize, is_pub: bool) Conn {
    var c = Conn{ .is_pub = is_pub };
    const rc = linux.socket(posix.AF.INET, posix.SOCK.STREAM | posix.SOCK.NONBLOCK | posix.SOCK.CLOEXEC, 0);
    if (errnoOf(rc) != .SUCCESS) {
        connect_errors += 1;
        c.state = .dead;
        return c;
    }
    c.fd = @intCast(rc);
    var one: i32 = 1;
    _ = linux.setsockopt(c.fd, posix.IPPROTO.TCP, posix.TCP.NODELAY, std.mem.asBytes(&one), 4);
    // Source alias: 16k conns per source IP, third octet rotates.
    const third: u32 = cfg.src_base + @as(u32, @intCast(index / 16000));
    const src_ip: u32 = 0x7f000001 | (third << 8);
    var sa = sockaddr(src_ip, 0);
    const brc = linux.bind(c.fd, @ptrCast(&sa), @sizeOf(SockaddrIn));
    if (errnoOf(brc) != .SUCCESS) {
        // Alias unavailable: fall back to default source.
    }
    var da = sockaddr(0x7f000001, cfg.port);
    const crc = linux.connect(c.fd, @ptrCast(&da), @sizeOf(SockaddrIn));
    const e = errnoOf(crc);
    if (e != .SUCCESS and e != .INPROGRESS) {
        connect_errors += 1;
        _ = linux.close(c.fd);
        c.fd = -1;
        c.state = .dead;
    }
    return c;
}

fn epollMod(ep: i32, c: *Conn) void {
    var ev: linux.epoll_event = .{
        .events = linux.EPOLL.IN | linux.EPOLL.RDHUP | (if (c.want_write) linux.EPOLL.OUT else @as(u32, 0)),
        .data = .{ .ptr = @intFromPtr(c) },
    };
    _ = linux.epoll_ctl(ep, linux.EPOLL.CTL_MOD, c.fd, &ev);
}

fn trySend(ep: i32, c: *Conn) void {
    while (c.out_sent < c.out.items.len) {
        const rc = linux.sendto(c.fd, c.out.items[c.out_sent..].ptr, c.out.items.len - c.out_sent, linux.MSG.NOSIGNAL, null, 0);
        const e = errnoOf(rc);
        if (e == .AGAIN) break;
        if (e != .SUCCESS) {
            if (measuring) total_errors += 1;
            c.state = .dead;
            return;
        }
        c.out_sent += rc;
    }
    const want = c.out_sent < c.out.items.len;
    if (want != c.want_write) {
        c.want_write = want;
        epollMod(ep, c);
    }
}

fn startRound(ep: i32, c: *Conn) void {
    if (cfg.workload == .pubsub and !c.is_pub) return; // subscribers only receive
    buildRound(c) catch {
        c.state = .dead;
        return;
    };
    c.round_start_ns = nowNs();
    trySend(ep, c);
}

pub fn main(init: std.process.Init) !void {
    alloc = std.heap.smp_allocator;
    var arg_list: std.ArrayList([]const u8) = .empty;
    var args_it = std.process.Args.Iterator.init(init.minimal.args);
    while (args_it.next()) |a| try arg_list.append(alloc, a);
    const args = arg_list.items;
    var i: usize = 1;
    while (i < args.len) : (i += 1) {
        const a = args[i];
        const next = if (i + 1 < args.len) args[i + 1] else "";
        const num = std.fmt.parseInt(u64, next, 10) catch 0;
        if (std.mem.eql(u8, a, "--proto")) {
            cfg.proto = std.meta.stringToEnum(Proto, next) orelse .v1;
            i += 1;
        } else if (std.mem.eql(u8, a, "--workload")) {
            cfg.workload = std.meta.stringToEnum(Workload, next) orelse .pipeline;
            i += 1;
        } else if (std.mem.eql(u8, a, "--conns")) {
            cfg.conns = @intCast(num);
            i += 1;
        } else if (std.mem.eql(u8, a, "--pipeline")) {
            cfg.pipeline = @max(1, @as(usize, @intCast(num)));
            i += 1;
        } else if (std.mem.eql(u8, a, "--duration-ms")) {
            cfg.duration_ms = num;
            i += 1;
        } else if (std.mem.eql(u8, a, "--warmup-ms")) {
            cfg.warmup_ms = num;
            i += 1;
        } else if (std.mem.eql(u8, a, "--idle-ms")) {
            cfg.idle_ms = num;
            i += 1;
        } else if (std.mem.eql(u8, a, "--value-size")) {
            cfg.value_size = @intCast(num);
            i += 1;
        } else if (std.mem.eql(u8, a, "--keyspace")) {
            cfg.keyspace = @intCast(num);
            i += 1;
        } else if (std.mem.eql(u8, a, "--port")) {
            cfg.port = @intCast(num);
            i += 1;
        } else if (std.mem.eql(u8, a, "--src-base")) {
            cfg.src_base = @intCast(num);
            i += 1;
        } else if (std.mem.eql(u8, a, "--pubs")) {
            cfg.pubs = @intCast(num);
            i += 1;
        } else if (std.mem.eql(u8, a, "--connect-timeout-ms")) {
            cfg.connect_timeout_ms = num;
            i += 1;
        } else if (std.mem.eql(u8, a, "--seed")) {
            cfg.seed = num;
            i += 1;
        }
    }
    if (cfg.workload == .seq) {
        cfg.conns = 1;
        cfg.pipeline = 1;
    }
    value_buf = try alloc.alloc(u8, @max(cfg.value_size, 1));
    @memset(value_buf, 'x');
    if (isRaw()) try buildRawRound();

    const total_conns = cfg.conns + (if (cfg.workload == .pubsub) cfg.pubs else 0);
    const conns = try alloc.alloc(Conn, total_conns);
    const ep_rc = linux.epoll_create1(0);
    if (errnoOf(ep_rc) != .SUCCESS) return error.EpollFailed;
    const ep: i32 = @intCast(ep_rc);

    const connect_start = nowNs();
    for (conns, 0..) |*c, idx| {
        c.* = makeConn(idx, cfg.workload == .pubsub and idx >= cfg.conns);
        c.op_counter = cfg.seed * 1000003 + idx * 7919;
        if (c.state != .dead) {
            var ev: linux.epoll_event = .{
                .events = linux.EPOLL.IN | linux.EPOLL.OUT | linux.EPOLL.RDHUP,
                .data = .{ .ptr = @intFromPtr(c) },
            };
            _ = linux.epoll_ctl(ep, linux.EPOLL.CTL_ADD, c.fd, &ev);
            c.want_write = true;
        }
    }

    var events: [1024]linux.epoll_event = undefined;
    var held: usize = 0;
    var ready: usize = 0; // connected + hello/subscribe done
    const connect_deadline = connect_start + @as(i128, @intCast(cfg.connect_timeout_ms)) * 1_000_000;
    var phase: enum { connect, idle, warmup, measure, done } = .connect;
    var phase_end: i128 = connect_deadline;
    var measure_start: i128 = 0;
    var measure_end: i128 = 0;
    var idle_held: usize = 0;

    var recv_buf: [65536]u8 = undefined;
    while (phase != .done) {
        const now = nowNs();
        // Phase transitions
        switch (phase) {
            .connect => {
                if (ready + countDead(conns) >= total_conns or now > connect_deadline) {
                    held = ready;
                    if (isV2() and ready == 0) hello_failed = true;
                    if (cfg.idle_ms > 0) {
                        phase = .idle;
                        phase_end = now + @as(i128, @intCast(cfg.idle_ms)) * 1_000_000;
                        idle_held = held;
                    } else {
                        phase = .warmup;
                        phase_end = now + @as(i128, @intCast(cfg.warmup_ms)) * 1_000_000;
                        for (conns) |*c| if (c.state == .active) startRound(ep, c);
                    }
                }
            },
            .idle => if (now >= phase_end) {
                // Verify still held: dead conns during idle reduce held.
                idle_held = countActive(conns);
                phase = .warmup;
                phase_end = now + @as(i128, @intCast(cfg.warmup_ms)) * 1_000_000;
                for (conns) |*c| if (c.state == .active) startRound(ep, c);
            },
            .warmup => if (now >= phase_end) {
                phase = .measure;
                measuring = true;
                total_ops = 0;
                total_errors = 0;
                push_received = 0;
                hist = .{};
                measure_start = now;
                phase_end = now + @as(i128, @intCast(cfg.duration_ms)) * 1_000_000;
                deadline_ns = phase_end;
                // Restart rounds cleanly so latency/ops are in-window.
                for (conns) |*c| {
                    if (c.state == .active and c.awaiting == 0) startRound(ep, c);
                }
            },
            .measure => if (now >= phase_end) {
                measure_end = now;
                phase = .done;
            },
            .done => {},
        }
        if (phase == .done) break;

        const timeout_ms: i32 = 50;
        const n_rc = linux.epoll_wait(ep, &events, events.len, timeout_ms);
        if (errnoOf(n_rc) != .SUCCESS) continue;
        const n: usize = n_rc;
        for (events[0..n]) |ev| {
            const c: *Conn = @ptrFromInt(ev.data.ptr);
            if (c.state == .dead) continue;
            if (c.state == .connecting) {
                var err: i32 = 0;
                var len: posix.socklen_t = 4;
                _ = linux.getsockopt(c.fd, posix.SOL.SOCKET, posix.SO.ERROR, std.mem.asBytes(&err), &len);
                if (err != 0) {
                    connect_errors += 1;
                    c.state = .dead;
                    _ = linux.close(c.fd);
                    continue;
                }
                c.want_write = false;
                epollMod(ep, c);
                if (isV2()) {
                    c.state = .hello;
                    c.out.clearRetainingCapacity();
                    appendHello(&c.out) catch {};
                    c.out_sent = 0;
                    c.awaiting = 1;
                    hello_mode = "spec binary HELLO";
                    trySend(ep, c);
                } else {
                    // v1: held means accepted, not just handshake in
                    // the listen backlog (backlog conns hold no server
                    // fd and inflated held past the 4096 fd cap).
                    // Require a PONG (or SUBSCRIBE ack) first.
                    c.state = .subscribing;
                    c.out.clearRetainingCapacity();
                    if (cfg.workload == .pubsub and !c.is_pub) {
                        c.out.appendSlice(alloc, "SUBSCRIBE benchchan\n") catch {};
                    } else {
                        c.out.appendSlice(alloc, "PING\n") catch {};
                    }
                    c.out_sent = 0;
                    c.awaiting = 1;
                    trySend(ep, c);
                }
                continue;
            }
            if (ev.events & linux.EPOLL.OUT != 0) trySend(ep, c);
            if (ev.events & (linux.EPOLL.IN | linux.EPOLL.RDHUP | linux.EPOLL.HUP | linux.EPOLL.ERR) != 0) {
                while (true) {
                    const rc = linux.read(c.fd, &recv_buf, recv_buf.len);
                    const e = errnoOf(rc);
                    if (e == .AGAIN) break;
                    if (e != .SUCCESS or rc == 0) {
                        if (c.state == .hello) hello_failed = true;
                        if (measuring and c.state == .active) total_errors += 1;
                        if (c.state == .connecting or c.state == .hello) connect_errors += 1;
                        c.state = .dead;
                        _ = linux.close(c.fd);
                        break;
                    }
                    c.in.appendSlice(alloc, recv_buf[0..rc]) catch break;
                    if (rc < recv_buf.len) break;
                }
                if (c.state == .dead) continue;
                if (c.state == .hello) {
                    // Wait for one complete HELLO reply frame
                    // (type 0x00); anything else = failure.
                    const avail = c.in.items.len - c.in_pos;
                    if (avail >= 8) {
                        const typ = c.in.items[c.in_pos];
                        const flags = c.in.items[c.in_pos + 1];
                        const body_len = std.mem.readInt(u32, c.in.items[c.in_pos + 4 ..][0..4], .little);
                        const total = 8 + @as(usize, if (flags & 0x02 != 0) 4 else 0) + @as(usize, body_len);
                        if (avail >= total) {
                            if (typ != 0x00) {
                                hello_failed = true;
                                c.state = .dead;
                                _ = linux.close(c.fd);
                                continue;
                            }
                            c.in_pos += total;
                            if (c.in_pos == c.in.items.len) {
                                c.in.clearRetainingCapacity();
                                c.in_pos = 0;
                            }
                            if (cfg.workload == .pubsub and !c.is_pub) {
                                c.state = .subscribing;
                                c.out.clearRetainingCapacity();
                                appendFrame(&c.out, Op.subscribe, 0, "benchchan", "") catch {};
                                c.out_sent = 0;
                                c.awaiting = 1;
                                trySend(ep, c);
                            } else {
                                c.state = .active;
                                ready += 1;
                            }
                        }
                    }
                    continue;
                }
                if (c.state == .subscribing) {
                    const done = parseReplies(c);
                    if (done >= 1) {
                        c.state = .active;
                        c.awaiting = 0;
                        ready += 1;
                    }
                    continue;
                }
                if (c.state == .active) {
                    if (cfg.workload == .pubsub and !c.is_pub) {
                        _ = parseReplies(c); // counts pushes
                        continue;
                    }
                    const done = parseReplies(c);
                    if (done > 0) {
                        if (done >= c.awaiting) {
                            if (measuring) {
                                total_ops += c.round_ops;
                                hist.add(@intCast(@max(nowNs() - c.round_start_ns, 0)));
                            }
                            c.awaiting = 0;
                            if (phase == .warmup or (phase == .measure and nowNs() < deadline_ns)) {
                                startRound(ep, c);
                            }
                        } else {
                            c.awaiting -= done;
                        }
                    }
                }
            }
        }
    }

    const held_final = countActive(conns);
    if (held == 0) held = held_final;
    var ru: linux.rusage = undefined;
    _ = linux.getrusage(linux.rusage.SELF, &ru);
    const cpu_ms = @as(f64, @floatFromInt(ru.utime.sec + ru.stime.sec)) * 1000.0 +
        @as(f64, @floatFromInt(ru.utime.usec + ru.stime.usec)) / 1000.0;
    const dur_s = if (measure_end > measure_start)
        @as(f64, @floatFromInt(@as(i64, @intCast(measure_end - measure_start)))) / 1e9
    else
        0;

    var out: std.ArrayList(u8) = .empty;
    var wbuf: [512]u8 = undefined;
    const head = try std.fmt.bufPrint(&wbuf, "{{\"proto\":\"{s}\",\"workload\":\"{s}\",\"conns_target\":{d},\"held\":{d},\"held_final\":{d},\"idle_held\":{d},\"connect_errors\":{d},\"hello_mode\":\"{s}\",\"hello_failed\":{},\"ops\":{d},\"errors\":{d},\"push_received\":{d},\"duration_s\":{d:.3},\"cpu_ms\":{d:.1},\"max_ns\":{d},\"hist\":[", .{
        @tagName(cfg.proto), @tagName(cfg.workload), total_conns, held, held_final, idle_held,
        connect_errors, hello_mode, hello_failed, total_ops, total_errors, push_received,
        dur_s, cpu_ms, hist.max_ns,
    });
    try out.appendSlice(alloc, head);
    var first = true;
    for (hist.counts, 0..) |cnt, idx| {
        if (cnt == 0) continue;
        const s = try std.fmt.bufPrint(&wbuf, "{s}[{d},{d}]", .{ if (first) "" else ",", idx, cnt });
        try out.appendSlice(alloc, s);
        first = false;
    }
    try out.appendSlice(alloc, "]}\n");
    _ = linux.write(1, out.items.ptr, out.items.len);
    if (hello_failed and held == 0) std.process.exit(3);
}

fn countDead(conns: []Conn) usize {
    var n: usize = 0;
    for (conns) |*c| if (c.state == .dead) {
        n += 1;
    };
    return n;
}

fn countActive(conns: []Conn) usize {
    var n: usize = 0;
    for (conns) |*c| if (c.state == .active) {
        n += 1;
    };
    return n;
}
