//! Bench: raw v1 vs raw v2 vs SDK v2 vs SDK v1, same run, one
//! server. Sequential GET/SET/INCR, pipeline 10/100, concurrent,
//! mixed cycle. Reports ops/s, p50/p99, errors, RSS, CPU.
//! Usage: beat-bench [host] [port] [ops] [reps] [conc]

const std = @import("std");
const linux = std.os.linux;
const posix = std.posix;
const beat = @import("beat");

const allocator = std.heap.smp_allocator;
var host: []const u8 = "127.0.0.1";
var port: u16 = 16555;
var ops: usize = 20000;
var reps: usize = 3;
var conc: usize = 50;
const value = "0123456789abcdef";

fn nowNs() i64 {
    var ts: linux.timespec = undefined;
    _ = linux.clock_gettime(linux.CLOCK.MONOTONIC, &ts);
    return ts.sec * 1_000_000_000 + ts.nsec;
}

const Rusage = extern struct {
    utime_sec: i64,
    utime_usec: i64,
    stime_sec: i64,
    stime_usec: i64,
    rest: [14]i64,
};
extern "c" fn getrusage(who: c_int, usage: *Rusage) c_int;

fn cpuNs() i64 {
    var ru: Rusage = undefined;
    _ = getrusage(0, &ru);
    return (ru.utime_sec + ru.stime_sec) * 1_000_000_000 +
        (ru.utime_usec + ru.stime_usec) * 1000;
}

fn rssMB() f64 {
    const fd = posix.openat(posix.AT.FDCWD, "/proc/self/status", .{ .ACCMODE = .RDONLY }, 0) catch return 0;
    defer _ = linux.close(fd);
    var buf: [8192]u8 = undefined;
    const n = posix.read(fd, &buf) catch return 0;
    const data = buf[0..n];
    var it = std.mem.splitScalar(u8, data, '\n');
    while (it.next()) |line| {
        if (std.mem.startsWith(u8, line, "VmRSS:")) {
            var f = std.mem.tokenizeAny(u8, line, " \t");
            _ = f.next();
            const kb = std.fmt.parseFloat(f64, f.next() orelse return 0) catch return 0;
            return kb / 1024;
        }
    }
    return 0;
}

const Result = struct {
    name: []const u8,
    ops_per: f64 = 0,
    p50_us: f64 = 0,
    p99_us: f64 = 0,
    errs: usize = 0,
    rss_mb: f64 = 0,
    cpu_pct: f64 = 0,
};

fn summarize(name: []const u8, total_ops: usize, durs: []i64, wall_ns: i64, errs: usize, cpu0: i64) Result {
    std.mem.sort(i64, durs, {}, std.sort.asc(i64));
    const pick = struct {
        fn f(d: []i64, q: f64) f64 {
            if (d.len == 0) return 0;
            var i: usize = @intFromFloat(q * @as(f64, @floatFromInt(d.len)));
            if (i >= d.len) i = d.len - 1;
            return @as(f64, @floatFromInt(d[i])) / 1000;
        }
    }.f;
    return .{
        .name = name,
        .ops_per = @as(f64, @floatFromInt(total_ops)) / (@as(f64, @floatFromInt(wall_ns)) / 1e9),
        .p50_us = pick(durs, 0.5),
        .p99_us = pick(durs, 0.99),
        .errs = errs,
        .rss_mb = rssMB(),
        .cpu_pct = 100 * @as(f64, @floatFromInt(cpuNs() - cpu0)) / @as(f64, @floatFromInt(wall_ns)),
    };
}

// ---- raw socket client (v1 lines / v2 frames hand-written) ----
const Raw = struct {
    fd: linux.fd_t,
    buf: [65536]u8 = undefined,
    lo: usize = 0,
    hi: usize = 0,

    fn dial() !Raw {
        const fd_ret = linux.socket(posix.AF.INET, posix.SOCK.STREAM, 0);
        if (linux.errno(fd_ret) != .SUCCESS) return error.IoError;
        const fd: linux.fd_t = @intCast(fd_ret);
        const one: c_int = 1;
        _ = linux.setsockopt(fd, posix.IPPROTO.TCP, posix.TCP.NODELAY, @ptrCast(&one), @sizeOf(c_int));
        // host is an IPv4 literal in bench use.
        var addr_bytes: [4]u8 = .{ 127, 0, 0, 1 };
        var parts = std.mem.splitScalar(u8, host, '.');
        var i: usize = 0;
        while (parts.next()) |p| : (i += 1) {
            if (i < 4) addr_bytes[i] = std.fmt.parseInt(u8, p, 10) catch 127;
        }
        const SockaddrIn = extern struct { family: u16, port: u16, addr: u32, zero: [8]u8 };
        const sa = SockaddrIn{
            .family = posix.AF.INET,
            .port = std.mem.nativeToBig(u16, port),
            .addr = @bitCast(addr_bytes),
            .zero = std.mem.zeroes([8]u8),
        };
        const ret = linux.connect(fd, @ptrCast(&sa), @sizeOf(SockaddrIn));
        if (linux.errno(ret) != .SUCCESS) return error.IoError;
        return .{ .fd = fd };
    }

    fn writeAll(self: *Raw, buf: []const u8) !void {
        var off: usize = 0;
        while (off < buf.len) {
            const ret = linux.sendto(self.fd, buf[off..].ptr, buf.len - off, linux.MSG.NOSIGNAL, null, 0);
            if (linux.errno(ret) != .SUCCESS) return error.IoError;
            off += ret;
        }
    }

    fn readMore(self: *Raw) !void {
        if (self.lo > 0) {
            const n = self.hi - self.lo;
            std.mem.copyForwards(u8, self.buf[0..n], self.buf[self.lo..self.hi]);
            self.hi = n;
            self.lo = 0;
        }
        const ret = linux.recvfrom(self.fd, self.buf[self.hi..].ptr, self.buf.len - self.hi, 0, null, null);
        if (linux.errno(ret) != .SUCCESS or ret == 0) return error.IoError;
        self.hi += ret;
    }

    fn readLine(self: *Raw) !void {
        while (true) {
            if (std.mem.indexOfScalar(u8, self.buf[self.lo..self.hi], '\n')) |i| {
                self.lo += i + 1;
                if (self.lo == self.hi) {
                    self.lo = 0;
                    self.hi = 0;
                }
                return;
            }
            try self.readMore();
        }
    }

    fn readFrame(self: *Raw) !void {
        while (true) {
            if (self.hi - self.lo >= 8) {
                const body_len = std.mem.readInt(u32, self.buf[self.lo + 4 ..][0..4], .little);
                var total: usize = 8 + body_len;
                if (self.buf[self.lo + 1] & 0x02 != 0) total += 4;
                if (self.hi - self.lo >= total) {
                    self.lo += total;
                    if (self.lo == self.hi) {
                        self.lo = 0;
                        self.hi = 0;
                    }
                    return;
                }
            }
            try self.readMore();
        }
    }

    fn close(self: *Raw) void {
        _ = linux.close(self.fd);
    }
};

fn v2frame(op: u8, key: []const u8, args: []const u8, out: []u8) []u8 {
    out[0] = op;
    out[1] = 0;
    std.mem.writeInt(u16, out[2..4], @intCast(key.len), .little);
    std.mem.writeInt(u32, out[4..8], @intCast(key.len + args.len), .little);
    @memcpy(out[8..][0..key.len], key);
    @memcpy(out[8 + key.len ..][0..args.len], args);
    return out[0 .. 8 + key.len + args.len];
}

const Kind = enum { raw_v1, raw_v2, sdk_v2, sdk_v1 };

const BenchClient = union(Kind) {
    raw_v1: Raw,
    raw_v2: Raw,
    sdk_v2: beat.Client,
    sdk_v1: beat.Client,

    fn create(kind: Kind) !BenchClient {
        switch (kind) {
            .raw_v1 => return .{ .raw_v1 = try Raw.dial() },
            .raw_v2 => {
                var raw = try Raw.dial();
                // HELLO
                var body: [40]u8 = std.mem.zeroes([40]u8);
                std.mem.writeInt(u16, body[0..2], 2, .little);
                std.mem.writeInt(u16, body[2..4], 2, .little);
                std.mem.writeInt(u32, body[4..8], 0x3FF, .little);
                std.mem.writeInt(u32, body[12..16], 16 << 20, .little);
                std.mem.writeInt(u32, body[16..20], 1 << 20, .little);
                std.mem.writeInt(u32, body[20..24], 256 << 10, .little);
                var hdr: [8]u8 = std.mem.zeroes([8]u8);
                std.mem.writeInt(u32, hdr[4..8], 40, .little);
                try raw.writeAll(&hdr);
                try raw.writeAll(&body);
                try raw.readFrame();
                return .{ .raw_v2 = raw };
            },
            .sdk_v2 => return .{ .sdk_v2 = try beat.Client.connect(allocator, host, port, .{ .protocol = .v2 }) },
            .sdk_v1 => return .{ .sdk_v1 = try beat.Client.connect(allocator, host, port, .{ .protocol = .v1 }) },
        }
    }

    fn destroy(self: *BenchClient) void {
        switch (self.*) {
            .raw_v1, .raw_v2 => |*r| r.close(),
            .sdk_v2, .sdk_v1 => |*c| {
                c.close();
                c.deinit();
            },
        }
    }

    fn get(self: *BenchClient) !void {
        switch (self.*) {
            .raw_v1 => |*r| {
                try r.writeAll("GET benchkey\n");
                try r.readLine();
            },
            .raw_v2 => |*r| {
                var buf: [64]u8 = undefined;
                try r.writeAll(v2frame(0x02, "benchkey", "", &buf));
                try r.readFrame();
            },
            .sdk_v2, .sdk_v1 => |*c| {
                var buf: [256]u8 = undefined;
                _ = try c.getInto("benchkey", &buf);
            },
        }
    }

    fn set(self: *BenchClient) !void {
        switch (self.*) {
            .raw_v1 => |*r| {
                try r.writeAll("SET benchkey " ++ value ++ "\n");
                try r.readLine();
            },
            .raw_v2 => |*r| {
                var buf: [64]u8 = undefined;
                try r.writeAll(v2frame(0x03, "benchkey", value, &buf));
                try r.readFrame();
            },
            .sdk_v2, .sdk_v1 => |*c| try c.set("benchkey", value),
        }
    }

    fn incr(self: *BenchClient) !void {
        switch (self.*) {
            .raw_v1 => |*r| {
                try r.writeAll("INCR benchctr\n");
                try r.readLine();
            },
            .raw_v2 => |*r| {
                var buf: [64]u8 = undefined;
                try r.writeAll(v2frame(0x05, "benchctr", "", &buf));
                try r.readFrame();
            },
            .sdk_v2, .sdk_v1 => |*c| _ = try c.incr("benchctr"),
        }
    }

    fn pipelineGet(self: *BenchClient, n: usize) !void {
        switch (self.*) {
            .raw_v1 => |*r| {
                var buf: [8192]u8 = undefined;
                var len: usize = 0;
                for (0..n) |_| {
                    @memcpy(buf[len..][0..13], "GET benchkey\n");
                    len += 13;
                }
                try r.writeAll(buf[0..len]);
                for (0..n) |_| try r.readLine();
            },
            .raw_v2 => |*r| {
                var buf: [8192]u8 = undefined;
                var len: usize = 0;
                for (0..n) |_| {
                    const f = v2frame(0x02, "benchkey", "", buf[len..]);
                    len += f.len;
                }
                try r.writeAll(buf[0..len]);
                for (0..n) |_| try r.readFrame();
            },
            .sdk_v2, .sdk_v1 => |*c| {
                var cmds: [100]beat.Cmd = undefined;
                var results: [100]beat.Result = undefined;
                for (0..n) |i| {
                    cmds[i] = beat.Cmd.get("benchkey");
                    results[i] = .{};
                }
                _ = try c.pipeline(cmds[0..n], results[0..n]);
                for (results[0..n]) |*res| res.deinit(allocator);
            },
        }
    }

    fn mixed(self: *BenchClient) !void {
        try self.set();
        try self.get();
        try self.incr();
        switch (self.*) {
            .raw_v1 => |*r| {
                try r.writeAll("ADDSET benchset m1\n");
                try r.readLine();
                try r.writeAll("HASSET benchset m1\n");
                try r.readLine();
            },
            .raw_v2 => |*r| {
                var buf: [64]u8 = undefined;
                var member: [4]u8 = undefined;
                std.mem.writeInt(u16, member[0..2], 2, .little);
                @memcpy(member[2..4], "m1");
                try r.writeAll(v2frame(0x09, "benchset", &member, &buf));
                try r.readFrame();
                try r.writeAll(v2frame(0x0B, "benchset", &member, &buf));
                try r.readFrame();
            },
            .sdk_v2, .sdk_v1 => |*c| {
                try c.addSet("benchset", "m1");
                _ = try c.hasSet("benchset", "m1");
            },
        }
    }
};

const OpFn = *const fn (*BenchClient) anyerror!void;

fn benchSeq(name: []const u8, kind: Kind, op: OpFn, total: usize) Result {
    var best: ?Result = null;
    for (0..reps) |_| {
        var cl = BenchClient.create(kind) catch {
            std.debug.print("{s} connect error\n", .{name});
            return .{ .name = name };
        };
        for (0..200) |_| op(&cl) catch {};
        const durs = allocator.alloc(i64, total) catch unreachable;
        defer allocator.free(durs);
        var errs: usize = 0;
        const cpu0 = cpuNs();
        const start = nowNs();
        for (0..total) |i| {
            const t0 = nowNs();
            op(&cl) catch {
                errs += 1;
            };
            durs[i] = nowNs() - t0;
        }
        const wall = nowNs() - start;
        cl.destroy();
        const r = summarize(name, total, durs, wall, errs, cpu0);
        if (best == null or r.ops_per > best.?.ops_per) best = r;
    }
    return best.?;
}

fn benchConcurrent(name: []const u8, kind: Kind) Result {
    const per = ops / conc;
    var best: ?Result = null;
    for (0..reps) |_| {
        const clients = allocator.alloc(BenchClient, conc) catch unreachable;
        defer allocator.free(clients);
        for (clients) |*cl| {
            cl.* = BenchClient.create(kind) catch {
                std.debug.print("{s} connect error\n", .{name});
                return .{ .name = name };
            };
        }
        const all_durs = allocator.alloc(i64, per * conc) catch unreachable;
        defer allocator.free(all_durs);
        var errs = std.atomic.Value(usize).init(0);
        const Worker = struct {
            fn run(cl: *BenchClient, durs: []i64, errs_ptr: *std.atomic.Value(usize)) void {
                for (durs) |*d| {
                    const t0 = nowNs();
                    cl.get() catch {
                        _ = errs_ptr.fetchAdd(1, .seq_cst);
                    };
                    d.* = nowNs() - t0;
                }
            }
        };
        const threads = allocator.alloc(std.Thread, conc) catch unreachable;
        defer allocator.free(threads);
        const cpu0 = cpuNs();
        const start = nowNs();
        for (0..conc) |g| {
            threads[g] = std.Thread.spawn(.{}, Worker.run, .{
                &clients[g], all_durs[g * per .. (g + 1) * per], &errs,
            }) catch unreachable;
        }
        for (threads) |t| t.join();
        const wall = nowNs() - start;
        for (clients) |*cl| cl.destroy();
        const r = summarize(name, per * conc, all_durs, wall, errs.load(.seq_cst), cpu0);
        if (best == null or r.ops_per > best.?.ops_per) best = r;
    }
    return best.?;
}

fn printResults(title: []const u8, rs: []const Result) void {
    std.debug.print("{s}\n", .{title});
    for (rs) |r| {
        std.debug.print("  {s:<10} {d:>10.0} ops/s  p50 {d:>7.0}us  p99 {d:>7.0}us  errs {d}  rss {d:.0}MB  cpu {d:.0}%\n", .{
            r.name, r.ops_per, r.p50_us, r.p99_us, r.errs, r.rss_mb, r.cpu_pct,
        });
    }
}

pub fn main(init: std.process.Init) !void {
    var args = std.process.Args.Iterator.init(init.minimal.args);
    _ = args.next();
    if (args.next()) |h| host = h;
    if (args.next()) |p| port = try std.fmt.parseInt(u16, p, 10);
    if (args.next()) |o| ops = try std.fmt.parseInt(usize, o, 10);
    if (args.next()) |r| reps = try std.fmt.parseInt(usize, r, 10);
    if (args.next()) |c| conc = try std.fmt.parseInt(usize, c, 10);

    const makers = [_]struct { name: []const u8, kind: Kind }{
        .{ .name = "raw-v1", .kind = .raw_v1 },
        .{ .name = "raw-v2", .kind = .raw_v2 },
        .{ .name = "sdk-v2", .kind = .sdk_v2 },
        .{ .name = "sdk-v1", .kind = .sdk_v1 },
    };
    var seed = try BenchClient.create(.sdk_v2);
    try seed.set();
    seed.destroy();

    std.debug.print("bench {s}:{d} ops={d} reps={d} conc={d} (best of reps, same run)\n", .{ host, port, ops, reps, conc });

    const workloads = [_]struct { title: []const u8, op: OpFn, total: usize }{
        .{ .title = "sequential GET", .op = struct {
            fn f(c: *BenchClient) anyerror!void {
                return c.get();
            }
        }.f, .total = ops },
        .{ .title = "sequential SET", .op = struct {
            fn f(c: *BenchClient) anyerror!void {
                return c.set();
            }
        }.f, .total = ops },
        .{ .title = "sequential INCR", .op = struct {
            fn f(c: *BenchClient) anyerror!void {
                return c.incr();
            }
        }.f, .total = ops },
        .{ .title = "mixed cycle x5 (ops = cycles)", .op = struct {
            fn f(c: *BenchClient) anyerror!void {
                return c.mixed();
            }
        }.f, .total = ops / 5 },
    };
    for (workloads) |w| {
        var rs: [4]Result = undefined;
        for (makers, 0..) |m, i| rs[i] = benchSeq(m.name, m.kind, w.op, w.total);
        printResults(w.title, &rs);
    }
    for ([_]usize{ 10, 100 }) |n| {
        var rs: [4]Result = undefined;
        for (makers, 0..) |m, i| {
            const Op = struct {
                var nn: usize = 0;
                fn f(c: *BenchClient) anyerror!void {
                    return c.pipelineGet(nn);
                }
            };
            Op.nn = n;
            rs[i] = benchSeq(m.name, m.kind, Op.f, ops / n);
            rs[i].ops_per *= @floatFromInt(n);
        }
        var title_buf: [64]u8 = undefined;
        const title = std.fmt.bufPrint(&title_buf, "pipeline {d} GET (p50/p99 per batch)", .{n}) catch unreachable;
        printResults(title, &rs);
    }
    var rs: [4]Result = undefined;
    for (makers, 0..) |m, i| rs[i] = benchConcurrent(m.name, m.kind);
    var title_buf: [64]u8 = undefined;
    const title = std.fmt.bufPrint(&title_buf, "concurrent {d} GET", .{conc}) catch unreachable;
    printResults(title, &rs);
}
