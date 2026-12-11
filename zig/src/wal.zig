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
//! Group commit: appends are formatted directly into one reusable
//! pending buffer (appendParts, no stack join buffer, no double
//! copy). The event loop writes that buffer to the kernel before it
//! releases the corresponding replies, so an acknowledged mutation
//! survives SIGKILL of this process. `fdatasync` never runs on the
//! serving thread: a background sync thread fdatasyncs every 2 ms
//! whenever the written sequence has advanced past the synced
//! sequence, without holding the WAL mutex (safe against O_APPEND
//! writes on POSIX). Therefore the power-loss window for
//! acknowledged writes is at most about 2 ms plus one fdatasync
//! duration, while process-kill durability has no such window. If
//! the sync thread cannot be spawned, flushForReplies falls back to
//! the old inline group-commit fdatasync on the same 2 ms window.
//! Replay streams the file in 1 MiB chunks (no whole-file size cap)
//! and stops at the first corrupt / truncated line.

const std = @import("std");
const simd = @import("simd.zig");
const sys = @import("sys.zig");

pub const group_commit_interval_ms: i64 = 2;
/// Inline-fallback fdatasync trigger (only when no sync thread).
pub const group_commit_max_records: usize = 8192;
/// Flush-to-kernel trigger in append (write only, no fdatasync).
pub const group_commit_max_bytes: usize = 256 * 1024;

/// Heap-allocated so the sync thread's pointer stays valid wherever
/// the Wal struct itself lives (stack in main, tests, ...).
const SyncState = struct {
    file: sys.File,
    /// Records written to the kernel (flushToKernelLocked).
    written_seq: std.atomic.Value(u64) = .init(0),
    /// Records covered by a completed fdatasync.
    synced_seq: std.atomic.Value(u64) = .init(0),
    closing: std.atomic.Value(bool) = .init(false),
};

pub const Wal = struct {
    file: sys.File,
    path: []const u8,
    allocator: std.mem.Allocator,
    mutex: sys.Mutex = .{},
    pending: std.ArrayList(u8) = .empty,
    // Atomic: the gossip thread appends under `mutex` while the
    // event loop reads this unlocked in flushForReplies/hasUnsynced
    // (fast path). A plain field there was a data race.
    pending_records: std.atomic.Value(usize) = .init(0),
    sync_state: *SyncState,
    sync_thread: ?std.Thread = null,
    // Inline-fallback bookkeeping (no sync thread only).
    last_sync_ms: i64 = 0,

    pub fn open(allocator: std.mem.Allocator, path: []const u8) !Wal {
        const file = try sys.File.openAppend(path);
        errdefer file.close();
        try file.seekEnd();
        const state = try allocator.create(SyncState);
        errdefer allocator.destroy(state);
        state.* = .{ .file = file };
        var wal = Wal{
            .file = file,
            .path = try allocator.dupe(u8, path),
            .allocator = allocator,
            .sync_state = state,
            .last_sync_ms = sys.milliNow(),
        };
        // Background fdatasync thread. Spawn failure is not fatal:
        // flushForReplies then group-commits inline, as before.
        wal.sync_thread = std.Thread.spawn(.{}, syncWorker, .{state}) catch null;
        return wal;
    }

    pub fn close(self: *Wal) void {
        if (self.sync_thread) |thread| {
            self.sync_state.closing.store(true, .release);
            thread.join();
            self.sync_thread = null;
        }
        self.flushAndSync() catch {};
        self.pending.deinit(self.allocator);
        self.file.close();
        self.allocator.destroy(self.sync_state);
        self.allocator.free(self.path);
    }

    /// fdatasync every group-commit interval while written records
    /// are ahead of synced records. Runs without the WAL mutex:
    /// fdatasync concurrent with O_APPEND writes is safe on POSIX,
    /// and the sequence snapshot taken before the sync is the
    /// conservative bound of what that sync is credited with.
    fn syncWorker(state: *SyncState) void {
        while (!state.closing.load(.acquire)) {
            sys.sleepNs(@intCast(group_commit_interval_ms * std.time.ns_per_ms));
            const written = state.written_seq.load(.acquire);
            if (written == state.synced_seq.load(.monotonic)) continue;
            state.file.dataSync() catch continue;
            state.synced_seq.store(written, .release);
        }
    }

    /// Comptime hex-pair table: checksumHex is on every mutation.
    const hex_pairs: [256][2]u8 = blk: {
        const hex = "0123456789abcdef";
        var table: [256][2]u8 = undefined;
        for (0..256) |i| {
            table[i] = .{ hex[i >> 4], hex[i & 0x0f] };
        }
        break :blk table;
    };

    fn checksumHex(payload: []const u8) [16]u8 {
        const h = simd.hashBytes(payload);
        var out: [16]u8 = undefined;
        inline for (0..8) |i| {
            const byte: u8 = @truncate(h >> (56 - 8 * i));
            out[i * 2] = hex_pairs[byte][0];
            out[i * 2 + 1] = hex_pairs[byte][1];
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

    /// Buffer one record payload given as parts, writing the parts
    /// directly into the pending buffer after a single capacity
    /// reservation (no stack join buffer, no double copy). The
    /// checksum is computed over the contiguous region just written,
    /// so the on-disk bytes are identical to the joined-payload form.
    /// This does not by itself make the record visible to a restarted
    /// process: callers must `flushForReplies` before acknowledging
    /// it. Never fdatasyncs: at the byte cap it only writes to the
    /// kernel, so a large batch cannot stall on mid-batch syncs.
    pub fn appendParts(self: *Wal, parts: []const []const u8) !void {
        var payload_len: usize = 0;
        for (parts) |part| payload_len += part.len;
        self.mutex.lock();
        defer self.mutex.unlock();
        try self.pending.ensureUnusedCapacity(
            self.allocator,
            payload_len + 18, // ' ' + 16 hex + '\n'
        );
        const start = self.pending.items.len;
        for (parts) |part| self.pending.appendSliceAssumeCapacity(part);
        const sum = checksumHex(self.pending.items[start..]);
        self.pending.appendAssumeCapacity(' ');
        self.pending.appendSliceAssumeCapacity(&sum);
        self.pending.appendAssumeCapacity('\n');
        _ = self.pending_records.fetchAdd(1, .monotonic);
        if (self.pending.items.len >= group_commit_max_bytes) {
            try self.flushToKernelLocked();
        }
    }

    /// Buffer one already-formatted record payload (without checksum).
    pub fn append(self: *Wal, payload: []const u8) !void {
        return self.appendParts(&.{payload});
    }

    /// Write buffered records to the kernel without fdatasync.
    /// Caller must hold `mutex`. After this returns, a SIGKILL of
    /// this process cannot lose the records.
    fn flushToKernelLocked(self: *Wal) !void {
        if (self.pending.items.len == 0) return;
        try self.file.writeAll(self.pending.items);
        _ = self.sync_state.written_seq.fetchAdd(
            self.pending_records.load(.monotonic),
            .release,
        );
        self.pending.clearRetainingCapacity();
        self.pending_records.store(0, .monotonic);
    }

    /// Write all buffered records to the kernel. After this returns,
    /// a SIGKILL of this process cannot lose them. fdatasync is the
    /// background thread's job (2 ms window); only when that thread
    /// could not be spawned does this fdatasync inline, on the same
    /// window as before.
    pub fn flushForReplies(self: *Wal) !void {
        // Fast path: nothing buffered. The serving loop calls this
        // after every batch, including read-only batches. The atomic
        // load is race-free against a concurrent gossip-thread
        // append, which flushes its own record before acknowledging
        // it, so no reply depends on this check.
        if (self.pending_records.load(.acquire) == 0) return;
        self.mutex.lock();
        defer self.mutex.unlock();
        try self.flushToKernelLocked();
        if (self.sync_thread == null) try self.syncIfDueLocked();
    }

    /// Kept for callers that used to drive the group-commit clock
    /// (event loop, io_uring). With the sync thread running this is
    /// a no-op; without it, it fdatasyncs when due.
    pub fn syncIfDue(self: *Wal) !void {
        if (self.sync_thread != null) return;
        if (!self.hasUnsynced()) return;
        self.mutex.lock();
        defer self.mutex.unlock();
        try self.syncIfDueLocked();
    }

    fn syncIfDueLocked(self: *Wal) !void {
        const pending = self.pending_records.load(.monotonic);
        const unsynced = self.unsyncedCount();
        if (pending == 0 and unsynced == 0) return;
        const now = sys.milliNow();
        if (now - self.last_sync_ms < group_commit_interval_ms and
            pending + unsynced < group_commit_max_records)
        {
            return;
        }
        try self.flushToKernelLocked();
        try self.file.dataSync();
        self.sync_state.synced_seq.store(
            self.sync_state.written_seq.load(.monotonic),
            .release,
        );
        self.last_sync_ms = now;
    }

    fn unsyncedCount(self: *const Wal) u64 {
        return self.sync_state.written_seq.load(.acquire) -
            self.sync_state.synced_seq.load(.acquire);
    }

    pub fn flushAndSync(self: *Wal) !void {
        self.mutex.lock();
        defer self.mutex.unlock();
        try self.flushToKernelLocked();
        if (self.unsyncedCount() > 0) {
            try self.file.dataSync();
            self.sync_state.synced_seq.store(
                self.sync_state.written_seq.load(.monotonic),
                .release,
            );
            self.last_sync_ms = sys.milliNow();
        }
    }

    pub fn hasUnsynced(self: *const Wal) bool {
        return self.pending_records.load(.acquire) > 0 or
            self.unsyncedCount() > 0;
    }

    pub fn appendSet(self: *Wal, key: []const u8, value: []const u8) !void {
        try self.appendParts(&.{ "SET ", key, " ", value });
    }

    pub fn appendDel(self: *Wal, key: []const u8) !void {
        try self.appendParts(&.{ "DEL ", key });
    }

    pub fn appendIncr(self: *Wal, key: []const u8, node: []const u8, absolute: i64) !void {
        var num_buf: [24]u8 = undefined;
        const num = formatI64(&num_buf, absolute);
        try self.appendParts(&.{ "INCR ", key, " ", node, " ", num });
    }

    pub fn appendAddSet(self: *Wal, key: []const u8, member: []const u8, tag: []const u8) !void {
        try self.appendParts(&.{ "ADDSET ", key, " ", member, " ", tag });
    }

    /// Replay the whole file, streaming it in 1 MiB chunks so WAL
    /// size is not capped by a whole-file read. `apply` is called
    /// for every valid record (payload without checksum). Stops at
    /// the first corrupt line and reports how many records were
    /// applied and whether the tail was cut. A full chunk with no
    /// newline in it is a corrupt tail, not a reason to loop.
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

        const chunk_len = 1024 * 1024;
        const buf = try allocator.alloc(u8, chunk_len);
        defer allocator.free(buf);
        var filled: usize = 0; // valid bytes in buf (partial tail at front)
        var applied: usize = 0;
        var truncated_tail = false;
        var eof = false;

        while (!truncated_tail) {
            // Process every complete line currently buffered.
            var start: usize = 0;
            while (std.mem.indexOfScalarPos(u8, buf[0..filled], start, '\n')) |nl| {
                const line = buf[start..nl];
                start = nl + 1;
                if (line.len == 0) continue;
                if (!try applyLine(line, apply, ctx)) {
                    truncated_tail = true;
                    break;
                }
                applied += 1;
            }
            if (truncated_tail) break;
            // Shift the partial tail to the front.
            const tail = buf[start..filled];
            std.mem.copyForwards(u8, buf[0..tail.len], tail);
            filled = tail.len;
            if (eof) {
                // Final line without a trailing newline: same
                // treatment as the old whole-file split.
                if (filled > 0) {
                    if (try applyLine(buf[0..filled], apply, ctx)) {
                        applied += 1;
                    } else {
                        truncated_tail = true;
                    }
                }
                break;
            }
            if (filled == buf.len) {
                // 1 MiB with no newline: corrupt tail, do not loop.
                truncated_tail = true;
                break;
            }
            const n = try std.posix.read(file.fd, buf[filled..]);
            if (n == 0) {
                eof = true;
            } else {
                filled += n;
            }
        }
        return .{ .applied = applied, .truncated_tail = truncated_tail };
    }

    /// Verify and apply one line. Returns false on a corrupt line.
    fn applyLine(
        line: []const u8,
        apply: *const fn (ctx: *anyopaque, payload: []const u8) anyerror!void,
        ctx: *anyopaque,
    ) !bool {
        const last_space = std.mem.lastIndexOfScalar(u8, line, ' ') orelse
            return false;
        const payload = line[0..last_space];
        const sum_text = line[last_space + 1 ..];
        const expected = checksumHex(payload);
        if (!std.mem.eql(u8, &expected, sum_text)) return false;
        try apply(ctx, payload);
        return true;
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

test "wal: streaming replay crosses chunk boundary, no size cap" {
    const alloc = testing.allocator;
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/wal.log", .{tmp.sub_path});
    defer alloc.free(path);

    // >1 MiB of records so replay must stream multiple chunks and
    // carry a partial line across the boundary.
    const records = 40_000;
    {
        var wal = try Wal.open(alloc, path);
        defer wal.close();
        var val_buf: [64]u8 = undefined;
        for (0..records) |i| {
            const val = try std.fmt.bufPrint(&val_buf, "value-{d}-padding-padding", .{i});
            try wal.appendSet("key", val);
        }
        try wal.flushForReplies();
    }
    const Ctx = struct {
        count: usize = 0,
        last: [64]u8 = undefined,
        last_len: usize = 0,
        fn apply(ctx: *anyopaque, payload: []const u8) !void {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            self.count += 1;
            @memcpy(self.last[0..payload.len], payload);
            self.last_len = payload.len;
        }
    };
    var ctx = Ctx{};
    const res = try Wal.replay(alloc, path, Ctx.apply, &ctx);
    try testing.expectEqual(@as(usize, records), res.applied);
    try testing.expect(!res.truncated_tail);
    try testing.expectEqualStrings(
        "SET key value-39999-padding-padding",
        ctx.last[0..ctx.last_len],
    );
}

const testing = std.testing;
