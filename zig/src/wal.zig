//! Append-only write-ahead log (hand-built).
//!
//! Format: one record per line, fields separated by single spaces.
//! Every record carries a checksum (see simd.hashBytes) so a torn tail
//! write after a crash is detected and ignored instead of replayed.
//!   SET <key> <value> <checksum>
//!   DEL <key> <checksum>
//!   INCR <key> <node> <absolute-value> <checksum>   (absolute per-node
//!     value: replay/duplicate delivery merges by max, never double-counts)
//!   ADDSET <key> <member> <tag> <checksum>
//!   REMSET <key> <member> <tag...> <checksum>   (tags comma-joined)
//!   CLEARSET <key> <checksum>                    (whole set deleted by DEL)
//!
//! Each append is followed by an fsync, so a record that returns from
//! `append` is durable across a SIGKILL. Replay stops at the first
//! corrupt / truncated line.

const std = @import("std");
const simd = @import("simd.zig");
const sys = @import("sys.zig");

pub const Wal = struct {
    file: sys.File,
    path: []const u8,
    allocator: std.mem.Allocator,

    pub fn open(allocator: std.mem.Allocator, path: []const u8) !Wal {
        const file = try sys.File.openAppend(path);
        try file.seekEnd();
        return .{ .file = file, .path = try allocator.dupe(u8, path), .allocator = allocator };
    }

    pub fn close(self: *Wal) void {
        self.file.close();
        self.allocator.free(self.path);
    }

    fn checksumHex(payload: []const u8) [16]u8 {
        const h = simd.hashBytes(payload);
        var out: [16]u8 = undefined;
        _ = std.fmt.bufPrint(&out, "{x:0>16}", .{h}) catch unreachable;
        return out;
    }

    /// Append one already-formatted record payload (without checksum).
    /// The checksum covers the payload.
    pub fn append(self: *Wal, payload: []const u8) !void {
        const sum = checksumHex(payload);
        var buf: std.ArrayList(u8) = .empty;
        defer buf.deinit(self.allocator);
        try buf.appendSlice(self.allocator, payload);
        try buf.append(self.allocator, ' ');
        try buf.appendSlice(self.allocator, &sum);
        try buf.append(self.allocator, '\n');
        try self.file.writeAll(buf.items);
        try self.file.sync();
    }

    pub fn appendSet(self: *Wal, key: []const u8, value: []const u8) !void {
        const text = try std.fmt.allocPrint(self.allocator, "SET {s} {s}", .{ key, value });
        defer self.allocator.free(text);
        try self.append(text);
    }

    pub fn appendDel(self: *Wal, key: []const u8) !void {
        const text = try std.fmt.allocPrint(self.allocator, "DEL {s}", .{key});
        defer self.allocator.free(text);
        try self.append(text);
    }

    pub fn appendIncr(self: *Wal, key: []const u8, node: []const u8, absolute: i64) !void {
        const text = try std.fmt.allocPrint(self.allocator, "INCR {s} {s} {d}", .{ key, node, absolute });
        defer self.allocator.free(text);
        try self.append(text);
    }

    pub fn appendAddSet(self: *Wal, key: []const u8, member: []const u8, tag: []const u8) !void {
        const text = try std.fmt.allocPrint(self.allocator, "ADDSET {s} {s} {s}", .{ key, member, tag });
        defer self.allocator.free(text);
        try self.append(text);
    }

    /// Replay the whole file. `apply` is called for every valid record
    /// (payload without checksum). Stops at the first corrupt line and
    /// reports how many records were applied and whether the tail was cut.
    pub fn replay(
        allocator: std.mem.Allocator,
        path: []const u8,
        apply: *const fn (ctx: *anyopaque, payload: []const u8) anyerror!void,
        ctx: *anyopaque,
    ) !struct { applied: usize, truncated_tail: bool } {
        const file = sys.File.openRead(path) catch |err| switch (err) {
            error.FileNotFound => return .{ .applied = 0, .truncated_tail = false },
            else => return err,
        };
        defer file.close();
        const data = try file.readAll(allocator, 64 * 1024 * 1024);
        defer allocator.free(data);

        var applied: usize = 0;
        var truncated_tail = false;
        var it = std.mem.splitScalar(u8, data, '\n');
        while (it.next()) |line| {
            if (line.len == 0) continue;
            const last_space = std.mem.lastIndexOfScalar(u8, line, ' ') orelse {
                truncated_tail = true;
                break;
            };
            const payload = line[0..last_space];
            const sum_text = line[last_space + 1 ..];
            const expected = checksumHex(payload);
            if (!std.mem.eql(u8, &expected, sum_text)) {
                truncated_tail = true;
                break;
            }
            try apply(ctx, payload);
            applied += 1;
        }
        return .{ .applied = applied, .truncated_tail = truncated_tail };
    }
};

test "wal: append, kill-simulated reopen, replay" {
    const alloc = testing.allocator;
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/wal.log", .{tmp.sub_path});
    defer alloc.free(path);

    {
        var wal = try Wal.open(alloc, path);
        defer wal.close();
        try wal.appendSet("k1", "v1");
        try wal.appendSet("k2", "v2");
        try wal.appendDel("k1");
        try wal.appendIncr("ctr", "node-a", 5);
        try wal.appendAddSet("s", "m1", "node-a:1");
    }
    // Simulate a crash: no close() flush ceremony beyond fsync-per-record
    // (already done). Reopen and replay.
    const Ctx = struct {
        seen: std.ArrayList([]u8),
        fn apply(ctx: *anyopaque, payload: []const u8) !void {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            try self.seen.append(testing.allocator, try testing.allocator.dupe(u8, payload));
        }
    };
    var ctx = Ctx{ .seen = .empty };
    defer {
        for (ctx.seen.items) |s| alloc.free(s);
        ctx.seen.deinit(alloc);
    }
    const res = try Wal.replay(alloc, path, Ctx.apply, &ctx);
    try testing.expectEqual(@as(usize, 5), res.applied);
    try testing.expect(!res.truncated_tail);
    try testing.expectEqualStrings("SET k1 v1", ctx.seen.items[0]);
    try testing.expectEqualStrings("SET k2 v2", ctx.seen.items[1]);
    try testing.expectEqualStrings("DEL k1", ctx.seen.items[2]);
    try testing.expectEqualStrings("INCR ctr node-a 5", ctx.seen.items[3]);
    try testing.expectEqualStrings("ADDSET s m1 node-a:1", ctx.seen.items[4]);
}

test "wal: torn tail is ignored, not replayed" {
    const alloc = testing.allocator;
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/wal.log", .{tmp.sub_path});
    defer alloc.free(path);

    {
        var wal = try Wal.open(alloc, path);
        defer wal.close();
        try wal.appendSet("good", "yes");
    }
    // Append a torn/corrupt tail by hand (as a crash mid-write would).
    {
        const f = try sys.File.openAppend(path);
        defer f.close();
        try f.writeAll("SET torn half-a-checksu\nSET alsobad\n");
    }
    const Ctx = struct {
        count: usize = 0,
        fn apply(ctx: *anyopaque, payload: []const u8) !void {
            _ = payload;
            const self: *@This() = @ptrCast(@alignCast(ctx));
            self.count += 1;
        }
    };
    var ctx = Ctx{};
    const res = try Wal.replay(alloc, path, Ctx.apply, &ctx);
    try testing.expectEqual(@as(usize, 1), res.applied);
    try testing.expect(res.truncated_tail);
    try testing.expectEqual(@as(usize, 1), ctx.count);
}

const testing = std.testing;
