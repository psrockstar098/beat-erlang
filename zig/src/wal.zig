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
//! copy) under the WAL mutex, and append NEVER writes to the file:
//! it cannot block on write(), only on the brief mutex. Flushing
//! is double-buffered — flushForReplies swaps pending with a spare
//! buffer under the mutex (O(1)), then writes the swapped-out
//! batch WITHOUT the mutex, so appends proceed during the write.
//! Concurrent flushers help: one writes, the others futex-wait
//! until the written sequence covers their records. Flush happens
//! only when replies are pending (flushForReplies/flushAndSync);
//! there is no size-triggered write in append, so pending growth
//! is bounded by callers' flush discipline — every mutation path
//! flushes before acknowledging, gossip flushes per applied op.
//!
//! Ordering (the pass-3 objection to per-reactor staging): there
//! is deliberately NO per-reactor staging buffer. One pending
//! buffer, appended under one mutex, swapped in order and written
//! by one flusher at a time, so file order is exactly append
//! order. And append order equals apply order per key, because
//! every mutation path — local set/del/incr/addset and gossip
//! applyReplicated — holds the key's shard mutex across both the
//! WAL append and the in-memory commit. A gossip append therefore
//! cannot overtake a staged same-key local mutation in WAL order
//! while applying after it in memory; crash replay in file order
//! reproduces live state. flushForReplies writes to the kernel
//! before the caller releases the corresponding replies, so an
//! acknowledged mutation survives SIGKILL of this process.
//! `fdatasync` never runs on the serving thread: a background sync
//! thread fdatasyncs every 2 ms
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
/// Former append-time flush trigger. Append no longer writes at
/// any size (see module doc); kept as a named bound for callers
/// that batch appends between flushes.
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
    /// Append target. Only touched under `mutex`.
    pending: std.ArrayList(u8) = .empty,
    /// Swap partner for double-buffered flush. Holds the batch
    /// being written (outside the mutex), or a failed batch
    /// retained for retry ahead of newer pending records.
    spare: std.ArrayList(u8) = .empty,
    /// Records currently in `pending` / in `spare`. Under `mutex`.
    pending_buf_records: usize = 0,
    spare_records: usize = 0,
    /// True while a flusher is writing `spare` outside the mutex.
    flushing: bool = false,
    /// Last write error and the sequence it failed to cover, so
    /// flushers waiting on that batch report it instead of
    /// spinning; the next flush call retries the retained batch.
    flush_err: ?anyerror = null,
    flush_err_seq: u64 = 0,
    flush_err_gen: u64 = 0,
    /// Total records ever appended. Atomic: flushForReplies reads
    /// it unlocked to snapshot its durability target.
    appended_seq: std.atomic.Value(u64) = .init(0),
    // Atomic: the gossip thread appends under `mutex` while the
    // event loop reads this unlocked in flushForReplies/hasUnsynced
    // (fast path). A plain field there was a data race. Counts
    // records appended but not yet written to the kernel.
    pending_records: std.atomic.Value(usize) = .init(0),
    /// Bumped (with a futex wake) whenever a batch write finishes
    /// or fails, so waiting flushers re-check the written seq.
    /// The wake syscall is skipped when no flusher is waiting
    /// (the common single-reactor case): `flush_waiters` is only
    /// touched under `mutex`, and a waiter registers there before
    /// sleeping, so a flusher that checks it under the mutex after
    /// updating written_seq can never miss a sleeper — a flusher
    /// arriving later re-checks written_seq under the mutex first.
    flush_gen: std.atomic.Value(u32) = .init(0),
    flush_waiters: usize = 0,
    /// Plain mirrors of appended_seq / pending_records /
    /// written_seq, only touched under `mutex`. Appends and flush
    /// completions already hold the mutex, so publishing the new
    /// value is a plain atomic store; the old fetchAdd RMWs were
    /// pure contention on a cacheline every reactor touches.
    appended_count: u64 = 0,
    pending_count: usize = 0,
    written_count: u64 = 0,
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
        self.spare.deinit(self.allocator);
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

    /// Checksum over a record payload. This is simd.hashBytes'
    /// 4-lane FNV-1a computed with scalar lanes: byte-identical
    /// output (on-disk format unchanged, proven by the test below
    /// against simd.hashBytes), but for record-sized payloads
    /// (~15-40 B) the vector version's lane setup + tail-mask
    /// construction cost several times the arithmetic itself
    /// (microbench pass 6: ~30-47 ns vector vs ~6-7 ns scalar).
    fn checksum(payload: []const u8) u64 {
        var s0: u64 = 0xcbf29ce484222325;
        var s1: u64 = 0xcbf29ce484222325;
        var s2: u64 = 0xcbf29ce484222325;
        var s3: u64 = 0xcbf29ce484222325;
        var i: usize = 0;
        while (i + 4 <= payload.len) : (i += 4) {
            s0 = (s0 ^ payload[i]) *% 0x100000001b3;
            s1 = (s1 ^ payload[i + 1]) *% 0x100000001b3;
            s2 = (s2 ^ payload[i + 2]) *% 0x100000001b3;
            s3 = (s3 ^ payload[i + 3]) *% 0x100000001b3;
        }
        switch (payload.len - i) {
            3 => {
                s0 = (s0 ^ payload[i]) *% 0x100000001b3;
                s1 = (s1 ^ payload[i + 1]) *% 0x100000001b3;
                s2 = (s2 ^ payload[i + 2]) *% 0x100000001b3;
            },
            2 => {
                s0 = (s0 ^ payload[i]) *% 0x100000001b3;
                s1 = (s1 ^ payload[i + 1]) *% 0x100000001b3;
            },
            1 => s0 = (s0 ^ payload[i]) *% 0x100000001b3,
            else => {},
        }
        return s0 ^ s1 ^ s2 ^ s3;
    }

    fn checksumHex(payload: []const u8) [16]u8 {
        const h = checksum(payload);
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
    /// Two-digit table for formatI64: one division per digit pair
    /// instead of per digit (INCR formats three numbers per op:
    /// mirror value, WAL absolute value, reply).
    const digit_pairs: [100][2]u8 = blk: {
        var table: [100][2]u8 = undefined;
        for (0..100) |i| {
            table[i] = .{ '0' + @as(u8, @intCast(i / 10)), '0' + @as(u8, @intCast(i % 10)) };
        }
        break :blk table;
    };

    pub fn formatI64(buf: []u8, value: i64) []u8 {
        var tmp: [20]u8 = undefined;
        var n: u64 = if (value < 0) @as(u64, @intCast(-(value + 1))) + 1 else @intCast(value);
        var i: usize = tmp.len;
        while (n >= 100) {
            const pair = digit_pairs[@intCast(n % 100)];
            n /= 100;
            i -= 2;
            tmp[i] = pair[0];
            tmp[i + 1] = pair[1];
        }
        if (n >= 10) {
            const pair = digit_pairs[@intCast(n)];
            i -= 2;
            tmp[i] = pair[0];
            tmp[i + 1] = pair[1];
        } else {
            i -= 1;
            tmp[i] = @intCast('0' + n);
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
    /// it. Append never writes to the file and never fdatasyncs, at
    /// any buffer size; the only blocking is the brief WAL mutex
    /// (a concurrent flush writes its swapped-out batch without
    /// holding it).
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
        // Write straight into the reserved capacity and publish
        // the new length once, instead of an appendSlice (length
        // load/store + bounds slice) per part.
        var dest = self.pending.items.ptr + start;
        for (parts) |part| {
            @memcpy(dest[0..part.len], part);
            dest += part.len;
        }
        const sum = checksumHex(self.pending.items.ptr[start..][0..payload_len]);
        dest[0] = ' ';
        @memcpy(dest[1..17], &sum);
        dest[17] = '\n';
        self.pending.items.len = start + payload_len + 18;
        self.pending_buf_records += 1;
        self.appended_count += 1;
        self.appended_seq.store(self.appended_count, .release);
        self.pending_count += 1;
        self.pending_records.store(self.pending_count, .release);
    }

    /// Buffer one already-formatted record payload (without checksum).
    pub fn append(self: *Wal, payload: []const u8) !void {
        return self.appendParts(&.{payload});
    }

    fn wakeFlushWaiters(self: *Wal) void {
        _ = self.flush_gen.fetchAdd(1, .release);
        _ = std.os.linux.futex_3arg(
            @ptrCast(&self.flush_gen),
            .{ .cmd = .WAKE, .private = true },
            std.math.maxInt(i32),
        );
    }

    /// Write buffered records to the kernel, up to the sequence
    /// snapshot taken at entry (records appended after it are the
    /// appending caller's own flush responsibility). Double-buffer
    /// swap: the batch is swapped out under the mutex and written
    /// without it, so appends never block on write(). If another
    /// flusher is already writing, wait on a futex until the
    /// written sequence covers the target — helping semantics:
    /// whichever flusher finds pending records and no active
    /// writer becomes the writer. Batches are written strictly in
    /// swap order by one writer at a time, so file order equals
    /// append order. On write error the batch is retained in
    /// `spare` ahead of newer records and every flusher waiting on
    /// it gets the error; the next flush call retries it. (A
    /// partial write before the error can therefore duplicate
    /// records on retry; replay forms are idempotent, and a torn
    /// partial line stops replay at that point — the same failure
    /// shape as the old write-under-mutex code.)
    fn flushToKernel(self: *Wal) !void {
        const target = self.appended_seq.load(.acquire);
        if (self.sync_state.written_seq.load(.acquire) >= target) return;
        var seen_err_gen: ?u64 = null;
        var registered_waiter = false;
        while (true) {
            self.mutex.lock();
            if (registered_waiter) {
                self.flush_waiters -= 1;
                registered_waiter = false;
            }
            if (seen_err_gen == null) seen_err_gen = self.flush_err_gen;
            if (self.sync_state.written_seq.load(.monotonic) >= target) {
                self.mutex.unlock();
                return;
            }
            if (self.flush_err) |err| {
                if (self.flush_err_gen != seen_err_gen.? and
                    target <= self.flush_err_seq)
                {
                    self.mutex.unlock();
                    return err;
                }
            }
            if (self.flushing) {
                // Another flusher owns the write; sleep until it
                // bumps flush_gen. Snapshot before unlocking so a
                // wake in between is not lost (futex WAIT on a
                // changed value returns immediately).
                const gen = self.flush_gen.load(.acquire);
                self.flush_waiters += 1;
                registered_waiter = true;
                self.mutex.unlock();
                _ = std.os.linux.futex_4arg(
                    @ptrCast(&self.flush_gen),
                    .{ .cmd = .WAIT, .private = true },
                    gen,
                    null,
                );
                continue;
            }
            if (self.spare_records == 0) {
                if (self.pending_buf_records == 0) {
                    // Target records are in a batch another flusher
                    // already swapped out but has not finished;
                    // `flushing` above covers that, so this is
                    // unreachable unless written_seq raced ahead.
                    self.mutex.unlock();
                    continue;
                }
                std.mem.swap(std.ArrayList(u8), &self.pending, &self.spare);
                self.spare_records = self.pending_buf_records;
                self.pending_buf_records = 0;
            }
            // Become the writer for the spare batch (which may be
            // a retained failed batch, ahead of pending in order).
            self.flushing = true;
            const batch = self.spare.items;
            const batch_records = self.spare_records;
            self.mutex.unlock();

            const write_result = self.file.writeAll(batch);

            self.mutex.lock();
            self.flushing = false;
            if (write_result) |_| {
                self.written_count += batch_records;
                self.sync_state.written_seq.store(self.written_count, .release);
                self.pending_count -= batch_records;
                self.pending_records.store(self.pending_count, .release);
                self.spare.clearRetainingCapacity();
                self.spare_records = 0;
                self.flush_err = null;
            } else |err| {
                self.flush_err = err;
                self.flush_err_seq = self.written_count + batch_records;
                self.flush_err_gen += 1;
            }
            const need_wake = self.flush_waiters > 0;
            self.mutex.unlock();
            if (need_wake) self.wakeFlushWaiters();
            if (write_result) |_| {} else |err| return err;
            // Loop: our target may need a further batch (records
            // appended while we wrote, if they were in target).
        }
    }

    /// Write all buffered records to the kernel. After this returns,
    /// a SIGKILL of this process cannot lose them. fdatasync is the
    /// background thread's job (2 ms window); only when that thread
    /// could not be spawned does this fdatasync inline, on the same
    /// window as before.
    pub fn flushForReplies(self: *Wal) !void {
        // Fast path: everything appended is already written. The
        // serving loop calls this after every batch, including
        // read-only batches. The atomic loads are race-free
        // against a concurrent gossip-thread append, which flushes
        // its own record before acknowledging it, so no reply
        // depends on this check.
        if (self.pending_records.load(.acquire) == 0) return;
        try self.flushToKernel();
        if (self.sync_thread == null) try self.syncIfDue();
    }

    /// Kept for callers that used to drive the group-commit clock
    /// (event loop, io_uring). With the sync thread running this is
    /// a no-op; without it, it fdatasyncs when due.
    pub fn syncIfDue(self: *Wal) !void {
        if (self.sync_thread != null) return;
        if (!self.hasUnsynced()) return;
        const pending = self.pending_records.load(.monotonic);
        const unsynced = self.unsyncedCount();
        if (pending == 0 and unsynced == 0) return;
        const now = sys.milliNow();
        if (now - self.last_sync_ms < group_commit_interval_ms and
            pending + unsynced < group_commit_max_records)
        {
            return;
        }
        try self.flushToKernel();
        // Serialize the fdatasync + bookkeeping; concurrent
        // inline-fallback syncs are harmless but racy on
        // last_sync_ms without this.
        self.mutex.lock();
        defer self.mutex.unlock();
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
        try self.flushToKernel();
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

    /// Truncate the WAL to `len` bytes (the valid prefix reported
    /// by replay). Must run after a torn-tail replay and before
    /// any new append is accepted: appending after the corrupt
    /// tail would strand every later record behind it, because
    /// the next replay stops at the same corrupt line and those
    /// acknowledged writes would silently vanish. Callers treat
    /// failure as fatal (fail closed) rather than serve on a WAL
    /// whose future appends cannot be replayed.
    pub fn truncate(self: *Wal, len: u64) !void {
        self.mutex.lock();
        defer self.mutex.unlock();
        try self.file.truncate(len);
    }

    /// Terminate a final record that replay applied but that has
    /// no trailing newline (torn exactly at the newline byte):
    /// without this, the next append would concatenate onto that
    /// line and corrupt both records for the following replay.
    pub fn terminateLastLine(self: *Wal) !void {
        self.mutex.lock();
        defer self.mutex.unlock();
        try self.file.writeAll("\n");
        try self.file.dataSync();
    }

    /// Replay the whole file, streaming it in 1 MiB chunks so WAL
    /// size is not capped by a whole-file read. `apply` is called
    /// for every valid record (payload without checksum). Stops at
    /// the first corrupt line and reports how many records were
    /// applied, whether the tail was cut, and `valid_len`: the
    /// file offset of the first corrupt byte (end of the valid
    /// prefix), for truncate() above. A full chunk with no
    /// newline in it is a corrupt tail, not a reason to loop.
    pub fn replay(
        allocator: std.mem.Allocator,
        path: []const u8,
        apply: *const fn (ctx: *anyopaque, payload: []const u8) anyerror!void,
        ctx: *anyopaque,
    ) !struct { applied: usize, truncated_tail: bool, valid_len: u64, ends_with_newline: bool } {
        const file = sys.File.openRead(path) catch |err| switch (err) {
            error.FileNotFound => return .{ .applied = 0, .truncated_tail = false, .valid_len = 0, .ends_with_newline = true },
            else => return err,
        };
        defer file.close();

        const chunk_len = 1024 * 1024;
        const buf = try allocator.alloc(u8, chunk_len);
        defer allocator.free(buf);
        var filled: usize = 0; // valid bytes in buf (partial tail at front)
        var base_offset: u64 = 0; // file offset of buf[0]
        var valid_len: u64 = 0; // offset just past the last valid record
        var applied: usize = 0;
        var truncated_tail = false;
        var eof = false;
        var ends_with_newline = true; // empty file needs no repair

        while (!truncated_tail) {
            // Process every complete line currently buffered.
            var start: usize = 0;
            while (std.mem.indexOfScalarPos(u8, buf[0..filled], start, '\n')) |nl| {
                const line = buf[start..nl];
                const line_start = start;
                start = nl + 1;
                if (line.len == 0) {
                    valid_len = base_offset + start;
                    continue;
                }
                if (!try applyLine(line, apply, ctx)) {
                    truncated_tail = true;
                    valid_len = base_offset + line_start;
                    break;
                }
                applied += 1;
                valid_len = base_offset + start;
            }
            if (truncated_tail) break;
            // Shift the partial tail to the front.
            const tail = buf[start..filled];
            std.mem.copyForwards(u8, buf[0..tail.len], tail);
            filled = tail.len;
            base_offset += start;
            if (eof) {
                // Final line without a trailing newline: same
                // treatment as the old whole-file split.
                if (filled > 0) {
                    if (try applyLine(buf[0..filled], apply, ctx)) {
                        applied += 1;
                        valid_len = base_offset + filled;
                    } else {
                        truncated_tail = true;
                        valid_len = base_offset;
                    }
                }
                break;
            }
            if (filled == buf.len) {
                // 1 MiB with no newline: corrupt tail, do not loop.
                // The corrupt line starts at the buffer front.
                truncated_tail = true;
                valid_len = base_offset;
                break;
            }
            const n = try std.posix.read(file.fd, buf[filled..]);
            if (n == 0) {
                eof = true;
            } else {
                ends_with_newline = buf[filled + n - 1] == '\n';
                filled += n;
            }
        }
        return .{ .applied = applied, .truncated_tail = truncated_tail, .valid_len = valid_len, .ends_with_newline = ends_with_newline };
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

test "wal: write after torn-tail recovery survives second restart" {
    const alloc = testing.allocator;
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/wal.log", .{tmp.sub_path});
    defer alloc.free(path);

    {
        var wal = try Wal.open(alloc, path);
        defer wal.close();
        try wal.appendSet("good", "yes");
        try wal.flushForReplies();
    }
    // Torn tail, plus a valid-looking record stranded behind it.
    {
        const f = try sys.File.openAppend(path);
        defer f.close();
        try f.writeAll("SET torn half-a-checksu\nSET stranded nope\n");
    }
    const Ctx = struct {
        seen: std.ArrayList([]u8) = .empty,
        fn apply(ctx: *anyopaque, payload: []const u8) !void {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            try self.seen.append(testing.allocator, try testing.allocator.dupe(u8, payload));
        }
        fn deinit(self: *@This()) void {
            for (self.seen.items) |x| testing.allocator.free(x);
            self.seen.deinit(testing.allocator);
        }
    };
    var ctx = Ctx{};
    defer ctx.deinit();
    const res = try Wal.replay(alloc, path, Ctx.apply, &ctx);
    try testing.expectEqual(@as(usize, 1), res.applied);
    try testing.expect(res.truncated_tail);
    // "SET good yes" + ' ' + 16 hex + '\n' = 30 bytes of valid prefix.
    try testing.expectEqual(@as(u64, 30), res.valid_len);

    // Recovery exactly as main does it: truncate to the valid
    // prefix before accepting writes, then append a new record.
    {
        var wal = try Wal.open(alloc, path);
        defer wal.close();
        try wal.truncate(res.valid_len);
        try wal.appendSet("after", "recovery");
        try wal.flushForReplies();
    }
    // Second restart: both the pre-crash and post-recovery
    // records replay; the stranded record is gone for good.
    var ctx2 = Ctx{};
    defer ctx2.deinit();
    const res2 = try Wal.replay(alloc, path, Ctx.apply, &ctx2);
    try testing.expectEqual(@as(usize, 2), res2.applied);
    try testing.expect(!res2.truncated_tail);
    try testing.expectEqualStrings("SET good yes", ctx2.seen.items[0]);
    try testing.expectEqualStrings("SET after recovery", ctx2.seen.items[1]);

    // Final record torn exactly at its newline: replay applies
    // it, terminateLastLine separates it from the next append.
    {
        const f = try sys.File.openAppend(path);
        defer f.close();
        // Remove the trailing newline of the last record: file is
        // 30 + ("SET after recovery" + 18) = 66 bytes.
        try f.truncate(65);
    }
    var ctx3 = Ctx{};
    defer ctx3.deinit();
    const res3 = try Wal.replay(alloc, path, Ctx.apply, &ctx3);
    try testing.expectEqual(@as(usize, 2), res3.applied);
    try testing.expect(!res3.truncated_tail);
    try testing.expect(!res3.ends_with_newline);
    {
        var wal = try Wal.open(alloc, path);
        defer wal.close();
        try wal.terminateLastLine();
        try wal.appendSet("third", "record");
        try wal.flushForReplies();
    }
    var ctx4 = Ctx{};
    defer ctx4.deinit();
    const res4 = try Wal.replay(alloc, path, Ctx.apply, &ctx4);
    try testing.expectEqual(@as(usize, 3), res4.applied);
    try testing.expect(!res4.truncated_tail);
    try testing.expectEqualStrings("SET third record", ctx4.seen.items[2]);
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

test "wal: append does not write until flush" {
    const alloc = testing.allocator;
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/wal.log", .{tmp.sub_path});
    defer alloc.free(path);

    var wal = try Wal.open(alloc, path);
    defer wal.close();
    try wal.appendSet("k", "v");
    const Ctx = struct {
        count: usize = 0,
        fn apply(ctx: *anyopaque, payload: []const u8) !void {
            _ = payload;
            const self: *@This() = @ptrCast(@alignCast(ctx));
            self.count += 1;
        }
    };
    var ctx = Ctx{};
    // Buffered only: nothing in the file yet.
    var res = try Wal.replay(alloc, path, Ctx.apply, &ctx);
    try testing.expectEqual(@as(usize, 0), res.applied);
    try wal.flushForReplies();
    res = try Wal.replay(alloc, path, Ctx.apply, &ctx);
    try testing.expectEqual(@as(usize, 1), res.applied);
}

test "wal: concurrent appenders and flushers keep every record" {
    const alloc = testing.allocator;
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/wal.log", .{tmp.sub_path});
    defer alloc.free(path);

    var wal = try Wal.open(alloc, path);
    const workers = 4;
    const per_worker = 500;
    const Worker = struct {
        fn run(w: *Wal, id: usize) void {
            var key_buf: [32]u8 = undefined;
            for (0..per_worker) |i| {
                const key = std.fmt.bufPrint(&key_buf, "k{d}:{d}", .{ id, i }) catch unreachable;
                w.appendSet(key, "v") catch unreachable;
                // Flush like a reactor releasing replies; helpers
                // and waiters interleave here.
                if (i % 16 == 0) w.flushForReplies() catch unreachable;
            }
        }
    };
    var threads: [workers]std.Thread = undefined;
    for (0..workers) |id| {
        threads[id] = try std.Thread.spawn(.{}, Worker.run, .{ &wal, id });
    }
    for (threads) |t| t.join();
    try wal.flushForReplies();
    wal.close();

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
    try testing.expectEqual(@as(usize, workers * per_worker), res.applied);
    try testing.expect(!res.truncated_tail);
}

test "wal: scalar checksum matches simd.hashBytes, formatI64 round-trips" {
    var buf: [128]u8 = undefined;
    for (0..buf.len) |i| buf[i] = @truncate(i * 37 + 11);
    for (0..buf.len + 1) |len| {
        try testing.expectEqual(simd.hashBytes(buf[0..len]), Wal.checksum(buf[0..len]));
    }
    var num_buf: [32]u8 = undefined;
    for ([_]i64{ 0, 1, 9, 10, 99, 100, 101, 12345, -1, -99, -100, -123456789, std.math.maxInt(i64), std.math.minInt(i64) }) |v| {
        const text = Wal.formatI64(&num_buf, v);
        try testing.expectEqual(v, try std.fmt.parseInt(i64, text, 10));
    }
}
