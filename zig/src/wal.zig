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
//! Group commit: appends are formatted into one reusable pending
//! buffer. The event loop writes that buffer to the kernel before it
//! releases the corresponding replies, so an acknowledged mutation
//! survives SIGKILL of this process. `fdatasync` is group-committed
//! in `flushForReplies`/`syncIfDue` only — never inside `append`,
//! where a mid-batch sync stalls the whole event loop (the old
//! 128-record trigger capped throughput at ~128 records per
//! fdatasync). It runs at most every 2 ms, or at 8192 unsynced
//! records; `append` flushes to the kernel (no sync) at 256 KiB so
//! the pending buffer stays bounded. Therefore the power-loss
//! window for acknowledged writes is at most about 2 ms (plus one
//! fdatasync duration), while process-kill durability has no such
//! window. Replay stops at the first corrupt / truncated line.

const std = @import("std");
const simd = @import("simd.zig");
const sys = @import("sys.zig");

pub const group_commit_interval_ms: i64 = 2;
/// fdatasync trigger (in syncIfDueLocked only, never in append).
pub const group_commit_max_records: usize = 8192;
/// Flush-to-kernel trigger in append (write only, no fdatasync).
pub const group_commit_max_bytes: usize = 256 * 1024;

pub const Wal = struct {
    file: sys.File,
    path: []const u8,
    allocator: std.mem.Allocator,
    mutex: sys.Mutex = .{},
    pending: std.ArrayList(u8) = .empty,
    // Atomic: the gossip thread appends under `mutex` while the
    // event loop reads these unlocked in flushForReplies/hasUnsynced
    // (fast path). Plain fields there were a data race.
    pending_records: std.atomic.Value(usize) = .init(0),
    unsynced_records: std.atomic.Value(usize) = .init(0),
    last_sync_ms: i64 = 0,

    pub fn open(allocator: std.mem.Allocator, path: []const u8) !Wal {
        const file = try sys.File.openAppend(path);
        try file.seekEnd();
        return .{
            .file = file,
            .path = try allocator.dupe(u8, path),
            .allocator = allocator,
            .last_sync_ms = sys.milliNow(),
        };
    }

    pub fn close(self: *Wal) void {
        self.flushAndSync() catch {};
        self.pending.deinit(self.allocator);
        self.file.close();
        self.allocator.free(self.path);
    }

    fn checksumHex(payload: []const u8) [16]u8 {
        const h = simd.hashBytes(payload);
        const hex = "0123456789abcdef";
        var out: [16]u8 = undefined;
        for (0..8) |i| {
            const byte: u8 = @truncate(h >> @intCast(56 - 8 * i));
            out[i * 2] = hex[byte >> 4];
            out[i * 2 + 1] = hex[byte & 0x0f];
        }
        return out;
    }

    /// Format a signed decimal into `buf`, returning the slice used.
    /// Manual formatting keeps std.fmt off the mutation hot path.
    pub fn formatI64(buf: []u8, value: i64) []u8 {
        var tmp: [20]u8 = undefined;
        var n: u64 = if (value < 0) @as(u64, @intCast(-(value + 1))) + 1 else @intCast(value);
        var i: usize = tmp.len;
        while (true) {
            i -= 1;
            tmp[i] = @intCast('0' + n % 10);
            n /= 10;
            if (n == 0) break;
        }
        var len: usize = 0;
        if (value < 0) {
            buf[0] = '-';
            len = 1;
        }
        const digits = tmp[i..];
        @memcpy(buf[len..][0..digits.len], digits);
        return buf[0 .. len + digits.len];
    }

    fn joinParts(buf: []u8, parts: []const []const u8) []u8 {
        var len: usize = 0;
        for (parts) |part| {
            @memcpy(buf[len..][0..part.len], part);
            len += part.len;
        }
        return buf[0..len];
    }

    /// Buffer one already-formatted record payload (without checksum).
    /// This does not by itself make the record visible to a restarted
    /// process: callers must `flushForReplies` before acknowledging it.
    /// Never fdatasyncs: at the byte cap it only writes to the kernel,
    /// so a large batch cannot stall on repeated mid-batch syncs.
    pub fn append(self: *Wal, payload: []const u8) !void {
        self.mutex.lock();
        defer self.mutex.unlock();
        const sum = checksumHex(payload);
        try self.pending.ensureUnusedCapacity(
            self.allocator,
            payload.len + sum.len + 2,
        );
        self.pending.appendSliceAssumeCapacity(payload);
        self.pending.appendAssumeCapacity(' ');
        self.pending.appendSliceAssumeCapacity(&sum);
        self.pending.appendAssumeCapacity('\n');
        _ = self.pending_records.fetchAdd(1, .monotonic);
        if (self.pending.items.len >= group_commit_max_bytes) {
            try self.flushToKernelLocked();
        }
    }

    /// Write buffered records to the kernel without fdatasync.
    /// Caller must hold `mutex`. After this returns, a SIGKILL of
    /// this process cannot lose the records.
    fn flushToKernelLocked(self: *Wal) !void {
        if (self.pending.items.len == 0) return;
        try self.file.writeAll(self.pending.items);
        _ = self.unsynced_records.fetchAdd(
            self.pending_records.load(.monotonic),
            .monotonic,
        );
        self.pending.clearRetainingCapacity();
        self.pending_records.store(0, .monotonic);
    }

    /// Write all buffered records to the kernel. After this returns, a
    /// SIGKILL of this process cannot lose them. fdatasync is performed
    /// only when the group-commit interval has elapsed (or the record
    /// cap was reached), bounding power-loss exposure to the
    /// documented interval rather than paying a sync per mutation.
    pub fn flushForReplies(self: *Wal) !void {
        // Fast path: nothing buffered and nothing awaiting fdatasync.
        // The serving loop calls this after every batch, including
        // read-only batches. The atomic loads are race-free against a
        // concurrent gossip-thread append, which flushes its own
        // record before acknowledging it, so no reply depends on
        // this check.
        if (self.pending_records.load(.acquire) == 0 and
            self.unsynced_records.load(.acquire) == 0) return;
        self.mutex.lock();
        defer self.mutex.unlock();
        try self.flushToKernelLocked();
        try self.syncIfDueLocked();
    }

    pub fn syncIfDue(self: *Wal) !void {
        if (!self.hasUnsynced()) return;
        self.mutex.lock();
        defer self.mutex.unlock();
        try self.syncIfDueLocked();
    }

    fn syncIfDueLocked(self: *Wal) !void {
        const pending = self.pending_records.load(.monotonic);
        const unsynced = self.unsynced_records.load(.monotonic);
        if (pending == 0 and unsynced == 0) return;
        const now = sys.milliNow();
        if (now - self.last_sync_ms < group_commit_interval_ms and
            pending + unsynced < group_commit_max_records)
        {
            return;
        }
        try self.flushToKernelLocked();
        try self.file.dataSync();
        self.unsynced_records.store(0, .monotonic);
        self.last_sync_ms = now;
    }

    pub fn flushAndSync(self: *Wal) !void {
        self.mutex.lock();
        defer self.mutex.unlock();
        try self.flushAndSyncLocked();
    }

    fn flushAndSyncLocked(self: *Wal) !void {
        try self.flushToKernelLocked();
        if (self.unsynced_records.load(.monotonic) > 0) {
            try self.file.dataSync();
            self.unsynced_records.store(0, .monotonic);
            self.last_sync_ms = sys.milliNow();
        }
    }

    pub fn hasUnsynced(self: *const Wal) bool {
        return self.pending_records.load(.acquire) > 0 or
            self.unsynced_records.load(.acquire) > 0;
    }

    pub fn appendSet(self: *Wal, key: []const u8, value: []const u8) !void {
        var buf: [600]u8 = undefined;
        try self.append(joinParts(&buf, &.{ "SET ", key, " ", value }));
    }

    pub fn appendDel(self: *Wal, key: []const u8) !void {
        var buf: [320]u8 = undefined;
        try self.append(joinParts(&buf, &.{ "DEL ", key }));
    }

    pub fn appendIncr(self: *Wal, key: []const u8, node: []const u8, absolute: i64) !void {
        var buf: [640]u8 = undefined;
        var num_buf: [24]u8 = undefined;
        const num = formatI64(&num_buf, absolute);
        try self.append(joinParts(&buf, &.{ "INCR ", key, " ", node, " ", num }));
    }

    pub fn appendAddSet(self: *Wal, key: []const u8, member: []const u8, tag: []const u8) !void {
        var buf: [960]u8 = undefined;
        try self.append(joinParts(&buf, &.{ "ADDSET ", key, " ", member, " ", tag }));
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
    // Simulate a crash after the group-commit flush that precedes replies.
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
