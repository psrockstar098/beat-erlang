//! In-process deep-pipeline/batch frame bench: isolates server
//! per-op CPU from network/client/scheduling. Same workload shape
//! as bench/proto_worker.zig pipeline/batch cells (GET/SET/INCR
//! cycle, keyspace 10000, 16-byte value), executed through the real
//! Conn.feed (v2 pipeline + BATCH envelope) and Store.executeParsed
//! (v1 lines), with WAL on (flush barrier per round, as the event
//! loop does) and WAL off. A counting allocator wrapper proves
//! allocations per op on the fast path.
//!
//! Run: zig build frame-bench -- [rounds] [wal_dir]
//!   or build-exe -O ReleaseFast src/frame_bench.zig
//! Output: one line per cell, ns/op median of reps + allocs/op.

const std = @import("std");
const protocol_v2 = @import("protocol_v2.zig");
const kv_mod = @import("kv.zig");
const wal_mod = @import("wal.zig");
const sys = @import("sys.zig");

const Allocator = std.mem.Allocator;

/// Counting wrapper: alloc/resize/remap calls + bytes. Free is not
/// counted (allocs/op is the fast-path claim).
const Counting = struct {
    child: Allocator,
    allocs: u64 = 0,
    bytes: u64 = 0,

    fn allocator(self: *Counting) Allocator {
        return .{ .ptr = self, .vtable = &.{
            .alloc = alloc,
            .resize = resize,
            .remap = remap,
            .free = free,
        } };
    }
    fn alloc(ctx: *anyopaque, len: usize, alignment: std.mem.Alignment, ret_addr: usize) ?[*]u8 {
        const self: *Counting = @ptrCast(@alignCast(ctx));
        self.allocs += 1;
        self.bytes += len;
        return self.child.vtable.alloc(self.child.ptr, len, alignment, ret_addr);
    }
    fn resize(ctx: *anyopaque, memory: []u8, alignment: std.mem.Alignment, new_len: usize, ret_addr: usize) bool {
        const self: *Counting = @ptrCast(@alignCast(ctx));
        self.allocs += 1;
        return self.child.vtable.resize(self.child.ptr, memory, alignment, new_len, ret_addr);
    }
    fn remap(ctx: *anyopaque, memory: []u8, alignment: std.mem.Alignment, new_len: usize, ret_addr: usize) ?[*]u8 {
        const self: *Counting = @ptrCast(@alignCast(ctx));
        self.allocs += 1;
        return self.child.vtable.remap(self.child.ptr, memory, alignment, new_len, ret_addr);
    }
    fn free(ctx: *anyopaque, memory: []u8, alignment: std.mem.Alignment, ret_addr: usize) void {
        const self: *Counting = @ptrCast(@alignCast(ctx));
        self.child.vtable.free(self.child.ptr, memory, alignment, ret_addr);
    }
};

fn nowNs() i128 {
    var ts: std.os.linux.timespec = undefined;
    _ = std.os.linux.clock_gettime(.MONOTONIC, &ts);
    return @as(i128, ts.sec) * 1_000_000_000 + ts.nsec;
}

const keyspace = 10000;
const value16 = "xxxxxxxxxxxxxxxx";

fn appendFrame(out: *std.ArrayList(u8), alloc: Allocator, opcode: u8, flags: u8, key: []const u8, args: []const u8) !void {
    var hdr: [8]u8 = undefined;
    hdr[0] = opcode;
    hdr[1] = flags;
    std.mem.writeInt(u16, hdr[2..4], @intCast(key.len), .little);
    std.mem.writeInt(u32, hdr[4..8], @intCast(key.len + args.len), .little);
    try out.appendSlice(alloc, &hdr);
    try out.appendSlice(alloc, key);
    try out.appendSlice(alloc, args);
}

/// One round of `p` ops in proto_worker pipeline shape.
const Workload = enum { cycle, ping, get, set, incr };

fn buildV2Round(alloc: Allocator, p: usize, batch: bool, workload: Workload) ![]u8 {
    var subs: std.ArrayList(u8) = .empty;
    defer subs.deinit(alloc);
    var key_buf: [64]u8 = undefined;
    for (0..p) |i| {
        const op: usize = switch (workload) {
            .cycle => i % 3,
            .ping => 3,
            .get => 0,
            .set => 1,
            .incr => 2,
        };
        switch (op) {
            0 => try appendFrame(&subs, alloc, 0x02, 0, try std.fmt.bufPrint(&key_buf, "bench:{d}", .{i % keyspace}), ""),
            1 => try appendFrame(&subs, alloc, 0x03, 0, try std.fmt.bufPrint(&key_buf, "bench:{d}", .{i % keyspace}), value16),
            2 => try appendFrame(&subs, alloc, 0x05, 0, try std.fmt.bufPrint(&key_buf, "benchctr:{d}", .{(i % keyspace) % 1024}), ""),
            else => try appendFrame(&subs, alloc, 0x01, 0, "", ""),
        }
    }
    if (!batch) return subs.toOwnedSlice(alloc);
    var out: std.ArrayList(u8) = .empty;
    try appendFrame(&out, alloc, 0x17, 0x04, "", subs.items);
    return out.toOwnedSlice(alloc);
}

fn buildV1Round(alloc: Allocator, p: usize, workload: Workload) ![][]u8 {
    const lines = try alloc.alloc([]u8, p);
    for (0..p) |i| {
        const op: usize = switch (workload) {
            .cycle => i % 3,
            .ping => 3,
            .get => 0,
            .set => 1,
            .incr => 2,
        };
        lines[i] = switch (op) {
            0 => try std.fmt.allocPrint(alloc, "GET bench:{d}", .{i % keyspace}),
            1 => try std.fmt.allocPrint(alloc, "SET bench:{d} {s}", .{ i % keyspace, value16 }),
            2 => try std.fmt.allocPrint(alloc, "INCR benchctr:{d}", .{(i % keyspace) % 1024}),
            else => try alloc.dupe(u8, "PING"),
        };
    }
    return lines;
}

const Rig = struct {
    counting: Counting,
    alloc: Allocator,
    wal: ?wal_mod.Wal = null,
    store: kv_mod.Store,
    server: *protocol_v2.Server,
    conn: *protocol_v2.Conn,
    out: std.ArrayList(u8) = .empty,

    fn init(self: *Rig, wal_path: ?[]const u8) !void {
        self.counting = .{ .child = std.heap.smp_allocator };
        self.alloc = self.counting.allocator();
        self.wal = if (wal_path) |path| try wal_mod.Wal.open(self.alloc, path) else null;
        self.store = kv_mod.Store.init(self.alloc, "frame-bench", if (self.wal) |*w| w else null, null);
        self.server = try protocol_v2.Server.init(self.alloc, &self.store, .{});
        self.conn = try protocol_v2.Conn.init(self.alloc, self.server, false, null);
        self.out = .empty;
        // HELLO negotiate all features.
        const hello = try protocol_v2.encodeHello(self.alloc, null, protocol_v2.server_features, 0, protocol_v2.max_frame_body, protocol_v2.max_value, protocol_v2.max_push_payload, @splat(0));
        defer self.alloc.free(hello);
        _ = try self.conn.feed(hello, &self.out, sys.milliNow());
        self.out.clearRetainingCapacity();
        try self.out.ensureTotalCapacity(self.alloc, 1 << 20);
    }
    fn deinit(self: *Rig) void {
        self.out.deinit(self.alloc);
        self.conn.deinit();
        self.server.deinit();
        self.store.deinit();
        if (self.wal) |*w| w.close();
    }
};

fn benchV2(rig: *Rig, round_bytes: []const u8, p: usize, rounds: usize) !struct { ns_per_op: f64, allocs_per_op: f64, reply_bytes: usize } {
    // Warmup: populate keyspace + grow buffers to steady state.
    for (0..20) |_| {
        rig.out.clearRetainingCapacity();
        _ = try rig.conn.feed(round_bytes, &rig.out, sys.milliNow());
        try rig.store.flushWalForReplies();
    }
    rig.counting.allocs = 0;
    rig.counting.bytes = 0;
    const t0 = nowNs();
    var reply_bytes: usize = 0;
    for (0..rounds) |_| {
        rig.out.clearRetainingCapacity();
        const result = try rig.conn.feed(round_bytes, &rig.out, sys.milliNow());
        std.debug.assert(result.consumed == round_bytes.len);
        reply_bytes = rig.out.items.len;
        try rig.store.flushWalForReplies();
    }
    const elapsed: f64 = @floatFromInt(@as(i64, @intCast(nowNs() - t0)));
    const ops: f64 = @floatFromInt(rounds * p);
    return .{
        .ns_per_op = elapsed / ops,
        .allocs_per_op = @as(f64, @floatFromInt(rig.counting.allocs)) / ops,
        .reply_bytes = reply_bytes,
    };
}

fn benchV1(rig: *Rig, lines: []const []u8, rounds: usize) !struct { ns_per_op: f64, allocs_per_op: f64, reply_bytes: usize } {
    for (0..20) |_| {
        rig.out.clearRetainingCapacity();
        for (lines) |line| _ = try rig.store.executeInto(line, &rig.out);
        try rig.store.flushWalForReplies();
    }
    rig.counting.allocs = 0;
    rig.counting.bytes = 0;
    const t0 = nowNs();
    var reply_bytes: usize = 0;
    for (0..rounds) |_| {
        rig.out.clearRetainingCapacity();
        for (lines) |line| _ = try rig.store.executeInto(line, &rig.out);
        reply_bytes = rig.out.items.len;
        try rig.store.flushWalForReplies();
    }
    const elapsed: f64 = @floatFromInt(@as(i64, @intCast(nowNs() - t0)));
    const ops: f64 = @floatFromInt(rounds * lines.len);
    return .{
        .ns_per_op = elapsed / ops,
        .allocs_per_op = @as(f64, @floatFromInt(rig.counting.allocs)) / ops,
        .reply_bytes = reply_bytes,
    };
}

fn median(values: []f64) f64 {
    std.mem.sort(f64, values, {}, std.sort.asc(f64));
    return values[values.len / 2];
}

pub fn main(init: std.process.Init) !void {
    const alloc = std.heap.smp_allocator;
    var args_it = std.process.Args.Iterator.init(init.minimal.args);
    _ = args_it.next();
    const rounds_arg = args_it.next();
    const total_ops_target: usize = if (rounds_arg) |a| std.fmt.parseInt(usize, a, 10) catch 300_000 else 300_000;
    const wal_dir = args_it.next() orelse "../bench/results/frame-bench-wal";
    const reps = 5;

    std.debug.print("frame_bench: GET/SET/INCR cycle keyspace={d} value=16B, median of {d} reps, ~{d} ops/rep, WAL flush per round\n", .{ keyspace, reps, total_ops_target });
    for ([_]bool{ true, false }) |wal_on| {
        for ([_]usize{ 10, 100, 1000 }) |p| {
            const rounds = @max(10, total_ops_target / p);
            // v1
            {
                var samples: [reps]f64 = undefined;
                var allocs: f64 = 0;
                var reply: usize = 0;
                for (0..reps) |rep| {
                    var rig: Rig = undefined;
                    const path = if (wal_on) try std.fmt.allocPrint(alloc, "{s}/v1-{d}-{d}/wal.log", .{ wal_dir, p, rep }) else null;
                    if (path) |path_| {
                        const dir = std.fs.path.dirname(path_).?;
                        sys.makePath(alloc, dir) catch {};
                    }
                    try rig.init(path);
                    const lines = try buildV1Round(alloc, p, .cycle);
                    const r = try benchV1(&rig, lines, rounds);
                    samples[rep] = r.ns_per_op;
                    allocs = r.allocs_per_op;
                    reply = r.reply_bytes;
                    rig.deinit();
                }
                std.debug.print("wal={s} pipeline{d} v1: {d:.1} ns/op ({d:.0} ops/s) allocs/op {d:.3} reply {d}B/round\n", .{ if (wal_on) "on" else "off", p, median(&samples), 1e9 / median(&samples), allocs, reply });
            }
            // v2 pipeline + batch
            for ([_]bool{ false, true }) |batch| {
                var samples: [reps]f64 = undefined;
                var allocs: f64 = 0;
                var reply: usize = 0;
                for (0..reps) |rep| {
                    var rig: Rig = undefined;
                    const path = if (wal_on) try std.fmt.allocPrint(alloc, "{s}/{s}-{d}-{d}/wal.log", .{ wal_dir, if (batch) "batch" else "v2", p, rep }) else null;
                    if (path) |path_| {
                        const dir = std.fs.path.dirname(path_).?;
                        sys.makePath(alloc, dir) catch {};
                    }
                    try rig.init(path);
                    const round_bytes = try buildV2Round(alloc, p, batch, .cycle);
                    const r = try benchV2(&rig, round_bytes, p, rounds);
                    samples[rep] = r.ns_per_op;
                    allocs = r.allocs_per_op;
                    reply = r.reply_bytes;
                    rig.deinit();
                }
                std.debug.print("wal={s} {s}{d} v2: {d:.1} ns/op ({d:.0} ops/s) allocs/op {d:.3} reply {d}B/round\n", .{ if (wal_on) "on" else "off", if (batch) "batch" else "pipeline", p, median(&samples), 1e9 / median(&samples), allocs, reply });
            }
        }
    }

    // Op isolation at pipeline1000: which op carries the v2 gap?
    for ([_]bool{ false, true }) |wal_on| {
        for ([_]Workload{ .ping, .get, .set, .incr }) |workload| {
            const p = 1000;
            const rounds = @max(10, total_ops_target / p);
            {
                var samples: [reps]f64 = undefined;
                var allocs: f64 = 0;
                for (0..reps) |rep| {
                    var rig: Rig = undefined;
                    const path = if (wal_on) try std.fmt.allocPrint(alloc, "{s}/iso-v1-{s}-{d}/wal.log", .{ wal_dir, @tagName(workload), rep }) else null;
                    if (path) |path_| sys.makePath(alloc, std.fs.path.dirname(path_).?) catch {};
                    try rig.init(path);
                    // Pre-populate so GET hits and SET overwrites.
                    const seed_lines = try buildV1Round(alloc, p, .set);
                    rig.out.clearRetainingCapacity();
                    for (seed_lines) |line| _ = try rig.store.executeInto(line, &rig.out);
                    const lines = try buildV1Round(alloc, p, workload);
                    const r = try benchV1(&rig, lines, rounds);
                    samples[rep] = r.ns_per_op;
                    allocs = r.allocs_per_op;
                    rig.deinit();
                }
                std.debug.print("wal={s} iso1000 {s} v1: {d:.1} ns/op allocs/op {d:.3}\n", .{ if (wal_on) "on" else "off", @tagName(workload), median(&samples), allocs });
            }
            {
                var samples: [reps]f64 = undefined;
                var allocs: f64 = 0;
                for (0..reps) |rep| {
                    var rig: Rig = undefined;
                    const path = if (wal_on) try std.fmt.allocPrint(alloc, "{s}/iso-v2-{s}-{d}/wal.log", .{ wal_dir, @tagName(workload), rep }) else null;
                    if (path) |path_| sys.makePath(alloc, std.fs.path.dirname(path_).?) catch {};
                    try rig.init(path);
                    const seed = try buildV2Round(alloc, p, false, .set);
                    rig.out.clearRetainingCapacity();
                    _ = try rig.conn.feed(seed, &rig.out, sys.milliNow());
                    const round_bytes = try buildV2Round(alloc, p, false, workload);
                    const r = try benchV2(&rig, round_bytes, p, rounds);
                    samples[rep] = r.ns_per_op;
                    allocs = r.allocs_per_op;
                    rig.deinit();
                }
                std.debug.print("wal={s} iso1000 {s} v2: {d:.1} ns/op allocs/op {d:.3}\n", .{ if (wal_on) "on" else "off", @tagName(workload), median(&samples), allocs });
            }
        }
    }
}
