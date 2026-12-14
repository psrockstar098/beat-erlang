//! Append-only write-ahead log (hand-built), striped.
//!
//! Format: one record per line, fields separated by single spaces.
//! Every record carries a checksum (see simd.hashBytes) so a torn tail
//! write after a crash is detected and ignored instead of replayed.
//!   SET <key> <value> <checksum>   (value <=4096 bytes)
//!   DEL <key> <checksum>
//!   INCR <key> <node> <absolute> <checksum>    (PN-Counter pos half:
//!   NEGCR <key> <node> <absolute> <checksum>    neg half; absolute
//!     per-node values merge by max, never double-count)
//!   ADDSET <key> <member> <tag> <checksum>
//!   REMSET <key> <member> <tag,...> <checksum> (DELSET tombstones,
//!     comma-joined, chunked by the producer to <=900 bytes)
//!   EXPIREAT <key> <deadline_ms> <checksum>    (wall-clock deadline)
//!   PERSIST <key> <checksum>                   (expiry cleared;
//!     accepted on replay, current producers clear via SET/DEL)
//!   B2 <payload_len> <binary payload> <checksum>   (protocol v2
//!     OPB payload, kv.zig: length-prefixed so keys/values/members
//!     may contain any bytes incl. spaces and newlines; SETB and
//!     friends live inside the payload. Checksum covers
//!     "B2 <payload_len> <binary payload>".)
//! The record format is unchanged from the single-file WAL; only
//! the file layout changed (below), so old and new records are
//! byte-identical and interchangeable.
//!
//! Stripes: the log is partitioned into `stripe_count` (4) files,
//! `<base>.0` .. `<base>.7` next to the legacy single file
//! `<base>` (e.g. wal.log.0 .. wal.log.3 beside wal.log). A key's
//! stripe is the TOP 2 bits of its key hash (stripeForHash) — the
//! same top bits the store shards on (256 top-bit shards), so a
//! shard group (64 shards) maps to exactly one stripe and every
//! record for one key lands in one stripe, in order. This exists
//! because the single global append mutex (with the checksum
//! computed under it) was the multi-core serializer: at 200k
//! connections CI measured multi 134k ops/s vs single 95k, and
//! locally multi-worker writes ran SLOWER than single-worker.
//! Each stripe has its own mutex, pending/spare double buffer,
//! flush helping state and sequence counters, so appends to
//! different stripes never contend; records are also formatted
//! and checksummed into stack storage BEFORE the stripe mutex is
//! taken, leaving only one contiguous memcpy + bookkeeping in
//! the critical section.
//!
//! Ordering: per-key order is the only order recovery needs, and
//! it is preserved exactly. Every mutation path holds the key's
//! shard mutex across both the WAL append and the in-memory
//! commit, so append order equals apply order per key, and all
//! of a key's records sit in one stripe in that order. Cross-key
//! order is deliberately not preserved (stripes replay one after
//! another): no record form spans two keys, INCR carries an
//! absolute max-merged value, and snapshot+WAL recovery already
//! relies on per-key order only (the snapshot itself is taken
//! shard by shard, not atomically). Replay order is: legacy
//! single file first (it is strictly older — see compat), then
//! stripes 0..3.
//!
//! Backward compat: `open` takes the legacy path (wal.log) as
//! the base. A data dir written by the old single-file build
//! replays its wal.log first, then the (initially absent)
//! stripes; new appends go only to stripes, never to wal.log,
//! so the legacy file is frozen history and replay order stays
//! correct forever. The reverse is NOT supported: an old binary
//! reads only wal.log and would miss stripe records — downgrade
//! after striping loses post-upgrade writes. Torn-tail repair is
//! per file: each file's corrupt tail is truncated (or its final
//! newline restored) independently, so corruption in one stripe
//! never strands valid records in another.
//!
//! Group commit: appends are formatted into the stripe's
//! reusable pending buffer and append NEVER writes to the file:
//! it cannot block on write(), only on the brief stripe mutex.
//! Flushing is double-buffered per stripe — flush swaps pending
//! with a spare buffer under the mutex (O(1)), then writes the
//! swapped-out batch WITHOUT the mutex, so appends proceed
//! during the write. Concurrent flushers of one stripe help: one
//! writes, the others futex-wait until the written sequence
//! covers their records. `flushForReplies` is the durability
//! barrier: it flushes every stripe with pending records (clean
//! stripes are one atomic load each) and returns only when all
//! of them are written to the kernel, so an acknowledged
//! mutation survives SIGKILL of this process. It attempts every
//! stripe even if one fails, then returns the first error —
//! callers must not release replies on error (event_loop logs
//! `wal: flush failed: ...; exiting` and exits; no false acks).
//! `fdatasync` never runs on the serving thread: one background
//! sync thread fdatasyncs every dirty stripe every 2 ms,
//! without holding any stripe mutex (safe against O_APPEND
//! writes on POSIX). One thread, deliberately: total sync
//! concurrency stays at the single-file level (one fdatasync
//! in flight). Per-stripe sync threads were measured and
//! rejected — on the dev VM's disk one fdatasync costs
//! ~17 ms, so parallel sync threads sync continuously and
//! that sync load, not the striped appends, collapsed write
//! throughput 15-40% at small round sizes (an experiment build
//! with sync disabled restored parity-or-better everywhere;
//! pacing each thread to 50% duty recovered only half the
//! loss). On a fast disk the serial sweep of 4 stripes fits
//! inside the 2 ms tick; on a slow disk the power-loss window
//! grows to about one sweep (4 fdatasyncs) under flood, which
//! that disk's own latency makes unavoidable — process-kill
//! durability has no such window either way. If the sync
//! thread cannot be spawned, flushForReplies falls back to
//! inline group-commit fdatasync on the same 2 ms window. Replay streams each file in 1 MiB
//! chunks (no whole-file size cap) and stops that file at its
//! first corrupt / truncated line.
//!
//! Durability levels (protocol v2 L0-L3) map onto this file
//! exactly: L0 APPLIED_MEMORY = in-memory commit only, L1
//! WAL_BUFFERED = append() returned (record in a stripe's
//! pending buffer), L2 WAL_WRITTEN = flushForReplies()
//! returned (record written to the kernel; survives SIGKILL),
//! L3 WAL_FSYNCED = flushAndSync() returned (fdatasync done;
//! survives power loss). Transports barrier a reply batch only
//! to the highest level it contains (v1 mutations and the v2
//! default are L2): an L0/L1-only batch acks without waiting
//! for the kernel write, and the background sync thread writes
//! buffered records to the kernel on its 2 ms tick (then
//! fdatasyncs), so L0/L1 records still become durable within
//! ~one tick -- they may be lost only if the process dies
//! inside that window, which is exactly what L0/L1 promise.
//! The achieved-level TLV reports the requested level, never
//! above the barrier that ran for that batch. A batch mixing
//! L0/L1 with L2/L3 barriers to the highest level present.
//!
//! Snapshots never truncate the WAL (snapshot.zig), striped or
//! not: recovery is snapshot, then full WAL replay in per-key
//! order over it. There is no WAL reset path to keep in sync
//! across stripes; if one is ever added it must truncate the
//! legacy file and all stripes under the same quiesce barrier.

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

/// Number of WAL stripe files. 4, measured, not 8: the flush
/// barrier writes one batch per dirty stripe per reactor
/// round, and on a real disk those extra small write()s cost
/// more than the append-mutex contention they remove at small
/// round sizes (local A/B, 4 workers, disk data dir: 8 stripes
/// ran ~15-35% SLOWER than the single file at pipeline
/// 10-100, parity at pipeline 1000 where batches are large;
/// tmpfs was parity throughout). 4 stripes still give every
/// reactor its own append mutex at the common 4-worker shape
/// and halve the barrier writes and fdatasyncs vs 8. Fixed,
/// not configurable: the stripe of a key is derived from its
/// hash, so changing the count on an existing data dir would
/// split one key's records across files whose replay order no
/// longer matches append order.
pub const stripe_count: usize = 4;

/// Stripe for a key hash: the top 2 bits. The store shards on
/// the top bits of the same hash (256 shards = top 8 bits), so
/// this is exactly "shard index >> 6" — one shard group per
/// stripe, per-key order inside one stripe — while staying
/// correct for any shard count >= stripe_count.
pub fn stripeForHash(hash: u64) usize {
    comptime std.debug.assert(stripe_count == 4);
    return @intCast(hash >> 62);
}

/// Heap-allocated so the sync thread's pointer stays valid
/// wherever the Wal struct itself lives (stack in main, tests).
const StripeSync = struct {
    file: sys.File,
    /// Records written to the kernel (flushToKernel).
    written_seq: std.atomic.Value(u64) = .init(0),
    /// Records covered by a completed fdatasync.
    synced_seq: std.atomic.Value(u64) = .init(0),
};

const SyncState = struct {
    stripes: [stripe_count]StripeSync,
    /// Heap stripe array (stable across Wal moves) so the sync
    /// thread can write buffered L0/L1 records to the kernel on
    /// its tick; set in Wal.open before the thread spawns.
    wal_stripes: *[stripe_count]Stripe = undefined,
    /// Serializes flush barriers (see Wal.flushForReplies).
    /// Lives here, heap-allocated, so the sync thread and every
    /// barrier share one mutex wherever the Wal struct sits.
    flush_mutex: sys.Mutex = .{},
    closing: std.atomic.Value(bool) = .init(false),
    /// fdatasync failures in the background sync thread. A
    /// failed sync is never credited (synced_seq does not
    /// advance) and is retried next tick; this counter makes
    /// the failure visible instead of silent. L3 callers get
    /// the error directly from flushAndSync either way.
    sync_errors: std.atomic.Value(u64) = .init(0),
};

/// One stripe: an independent append buffer + flush machine
/// over one file. All fields are stripe-local; nothing here is
/// shared across stripes, which is the point.
const Stripe = struct {
    file: sys.File,
    sync: *StripeSync,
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
    /// Total records ever appended. Atomic: flushToKernel reads
    /// it unlocked to snapshot its durability target.
    appended_seq: std.atomic.Value(u64) = .init(0),
    // Atomic: the gossip thread appends under `mutex` while the
    // event loop reads this unlocked in flushForReplies (fast
    // path). Counts records appended but not yet written.
    pending_records: std.atomic.Value(usize) = .init(0),
    /// Bytes appended but not yet written, mirror of
    /// pending_bytes_count. Record-count admission alone
    /// (protocol_v2 wal_pending_cap) does not bound memory: one
    /// B2 record can carry 32 MiB. pendingBytes() exposes the
    /// byte bound for admission/stats.
    pending_bytes: std.atomic.Value(usize) = .init(0),
    /// Bumped (with a futex wake) whenever a batch write finishes
    /// or fails, so waiting flushers re-check the written seq.
    /// The wake syscall is skipped when no flusher is waiting:
    /// `flush_waiters` is only touched under `mutex`, and a
    /// waiter registers there before sleeping, so a flusher that
    /// checks it under the mutex after updating written_seq can
    /// never miss a sleeper.
    flush_gen: std.atomic.Value(u32) = .init(0),
    flush_waiters: usize = 0,
    /// Plain mirrors of appended_seq / pending_records /
    /// written_seq, only touched under `mutex`. Appends and
    /// flush completions already hold the mutex, so publishing
    /// is a plain atomic store, not a contended fetchAdd RMW.
    appended_count: u64 = 0,
    pending_count: usize = 0,
    pending_bytes_count: usize = 0,
    written_count: u64 = 0,

    fn noteAppendedLocked(self: *Stripe, record_len: usize) void {
        self.pending_buf_records += 1;
        self.appended_count += 1;
        self.appended_seq.store(self.appended_count, .release);
        self.pending_count += 1;
        self.pending_records.store(self.pending_count, .release);
        self.pending_bytes_count += record_len;
        self.pending_bytes.store(self.pending_bytes_count, .release);
    }

    /// Buffer one record payload given as parts. The checksum
    /// is computed over the parts in place (position-aware FNV
    /// lanes, byte-identical to checksumming the concatenation)
    /// BEFORE the stripe mutex is taken; the critical section
    /// is one capacity check, one memcpy per part directly into
    /// the pending buffer, and bookkeeping. The old path first
    /// copied every part into a stack staging buffer, checksummed
    /// that, then copied it again into pending — two copies of
    /// every record on the mutation path. Parts must not alias
    /// this stripe's pending buffer (no caller does: records
    /// come from recv buffers, stack, or owned payloads).
    /// Append never writes to the file and never fdatasyncs, at
    /// any buffer size. Callers acking at L2/L3 must barrier
    /// (flushForReplies/flushAndSync) before the ack; L0/L1 acks
    /// rely on the sync thread's tick flush (module doc).
    fn appendParts(self: *Stripe, allocator: std.mem.Allocator, parts: []const []const u8) !void {
        var payload_len: usize = 0;
        for (parts) |part| payload_len += part.len;
        const record_len = payload_len + 18; // ' ' + 16 hex + '\n'
        const sum = Wal.checksumHexParts(parts);

        self.mutex.lock();
        defer self.mutex.unlock();
        try self.pending.ensureUnusedCapacity(allocator, record_len);
        const start = self.pending.items.len;
        var dest = self.pending.items.ptr + start;
        for (parts) |part| {
            @memcpy(dest[0..part.len], part);
            dest += part.len;
        }
        dest[0] = ' ';
        @memcpy(dest[1..17], &sum);
        dest[17] = '\n';
        self.pending.items.len = start + record_len;
        self.noteAppendedLocked(record_len);
    }

    fn wakeFlushWaiters(self: *Stripe) void {
        _ = self.flush_gen.fetchAdd(1, .release);
        _ = std.os.linux.futex_3arg(
            @ptrCast(&self.flush_gen),
            .{ .cmd = .WAKE, .private = true },
            std.math.maxInt(i32),
        );
    }

    /// Write this stripe's buffered records to the kernel, up to
    /// the sequence snapshot taken at entry (records appended
    /// after it are the appending caller's own flush
    /// responsibility). Double-buffer swap: the batch is swapped
    /// out under the mutex and written without it, so appends
    /// never block on write(). If another flusher is already
    /// writing this stripe, wait on a futex until the written
    /// sequence covers the target — helping semantics: whichever
    /// flusher finds pending records and no active writer
    /// becomes the writer. Batches are written strictly in swap
    /// order by one writer at a time, so stripe file order
    /// equals append order. On write error the batch is retained
    /// in `spare` ahead of newer records and every flusher
    /// waiting on it gets the error; the next flush call retries
    /// it. (A partial write before the error can therefore
    /// duplicate records on retry; replay forms are idempotent,
    /// and a torn partial line stops that stripe's replay at
    /// that point — the same failure shape as the single-file
    /// code. In practice a flush error is fatal: the event loop
    /// exits before acking rather than retrying on a full disk.)
    fn flushToKernel(self: *Stripe) !void {
        const target = self.appended_seq.load(.acquire);
        if (self.sync.written_seq.load(.acquire) >= target) return;
        var seen_err_gen: ?u64 = null;
        var registered_waiter = false;
        while (true) {
            self.mutex.lock();
            if (registered_waiter) {
                self.flush_waiters -= 1;
                registered_waiter = false;
            }
            if (seen_err_gen == null) seen_err_gen = self.flush_err_gen;
            if (self.sync.written_seq.load(.monotonic) >= target) {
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
                    // Target records are in a batch another
                    // flusher already swapped out but has not
                    // finished; `flushing` above covers that, so
                    // this is unreachable unless written_seq
                    // raced ahead.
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
                self.sync.written_seq.store(self.written_count, .release);
                self.pending_count -= batch_records;
                self.pending_records.store(self.pending_count, .release);
                self.pending_bytes_count -= batch.len;
                self.pending_bytes.store(self.pending_bytes_count, .release);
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

    fn flushForReplies(self: *Stripe) !void {
        // Fast path: everything appended is already written.
        // The barrier calls this for every stripe after every
        // batch, including read-only batches; a clean stripe is
        // one atomic load. Race-free against a concurrent
        // gossip-thread append, which flushes its own record
        // before acknowledging it.
        if (self.pending_records.load(.acquire) == 0) return;
        try self.flushToKernel();
    }

    fn unsyncedCount(self: *const Stripe) u64 {
        return self.sync.written_seq.load(.acquire) -
            self.sync.synced_seq.load(.acquire);
    }

    fn hasUnsynced(self: *const Stripe) bool {
        return self.pending_records.load(.acquire) > 0 or
            self.unsyncedCount() > 0;
    }

    /// Truncate this stripe's file to `len` (torn-tail repair).
    /// Startup-only, before serving; the mutex is taken anyway
    /// so the invariant "file mutation under stripe mutex" holds
    /// unconditionally.
    fn truncate(self: *Stripe, len: u64) !void {
        self.mutex.lock();
        defer self.mutex.unlock();
        try self.file.truncate(len);
    }

    fn terminateLastLine(self: *Stripe) !void {
        self.mutex.lock();
        defer self.mutex.unlock();
        try self.file.writeAll("\n");
        try self.file.dataSync();
    }
};

/// Per-file replay outcome. `files[0]` in ReplayResult is the
/// legacy single file; `files[1 + i]` is stripe i.
pub const FileResult = struct {
    applied: usize = 0,
    truncated_tail: bool = false,
    /// File offset of the first corrupt byte (end of the valid
    /// prefix), for truncate repair.
    valid_len: u64 = 0,
    ends_with_newline: bool = true,
    exists: bool = false,
};

/// Replay outcome per stripe; a torn tail is reported, not replayed.
pub const ReplayResult = struct {
    applied: usize = 0,
    /// Any file had a torn/corrupt tail.
    truncated_tail: bool = false,
    /// Every existing file ends with a newline (or is empty).
    ends_with_newline: bool = true,
    files: [stripe_count + 1]FileResult = @splat(.{}),
};

/// Striped WAL. Replies release only after the batch reaches the
/// kernel; fdatasync lags on a background thread (see module doc).
pub const Wal = struct {
    allocator: std.mem.Allocator,
    /// Legacy single-file path (wal.log); stripes are
    /// `<base_path>.0` .. `<base_path>.7`. Owned.
    base_path: []const u8,
    /// Legacy file handle, kept for torn-tail repair only. New
    /// appends never go here (see module doc, compat).
    legacy_file: sys.File,
    /// Heap-allocated: the sync thread holds this pointer, and
    /// the Wal struct itself is returned/moved by value.
    stripes: *[stripe_count]Stripe,
    sync_state: *SyncState,
    /// Background flush+fdatasync thread (one for all stripes;
    /// see module doc). Null = spawn failed, sync inline instead.
    sync_thread: ?std.Thread = null,
    // Inline-fallback bookkeeping (no sync thread only).
    inline_sync_mutex: sys.Mutex = .{},
    last_sync_ms: i64 = 0,

    /// Path of stripe `i` for a base path. Caller frees.
    pub fn stripePath(allocator: std.mem.Allocator, base_path: []const u8, i: usize) ![]u8 {
        return std.fmt.allocPrint(allocator, "{s}.{d}", .{ base_path, i });
    }

    pub fn open(allocator: std.mem.Allocator, base_path: []const u8) !Wal {
        const legacy_file = try sys.File.openAppend(base_path);
        errdefer legacy_file.close();
        try legacy_file.seekEnd();

        const state = try allocator.create(SyncState);
        errdefer allocator.destroy(state);
        state.* = .{ .stripes = undefined, .closing = .init(false) };

        const stripes = try allocator.create([stripe_count]Stripe);
        errdefer allocator.destroy(stripes);
        var opened: usize = 0;
        errdefer for (stripes[0..opened]) |*stripe| stripe.file.close();
        for (0..stripe_count) |i| {
            const path = try stripePath(allocator, base_path, i);
            defer allocator.free(path);
            const file = try sys.File.openAppend(path);
            errdefer file.close();
            try file.seekEnd();
            state.stripes[i] = .{ .file = file };
            stripes[i] = .{ .file = file, .sync = &state.stripes[i] };
            opened += 1;
        }

        state.wal_stripes = stripes;
        var wal = Wal{
            .allocator = allocator,
            .base_path = try allocator.dupe(u8, base_path),
            .legacy_file = legacy_file,
            .stripes = stripes,
            .sync_state = state,
            .last_sync_ms = sys.milliNow(),
        };
        // Background fdatasync thread. Spawn failure is not
        // fatal: flushForReplies then group-commits inline.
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
        for (self.stripes) |*stripe| {
            stripe.pending.deinit(self.allocator);
            stripe.spare.deinit(self.allocator);
            stripe.file.close();
        }
        self.allocator.destroy(self.stripes);
        self.legacy_file.close();
        self.allocator.destroy(self.sync_state);
        self.allocator.free(self.base_path);
    }

    /// fdatasync every group-commit interval, per stripe, while
    /// that stripe's written records are ahead of its synced
    /// records. Runs without any stripe mutex: fdatasync
    /// concurrent with O_APPEND writes is safe on POSIX, and the
    /// sequence snapshot taken before the sync is the
    /// conservative bound of what that sync is credited with. A
    /// failed sync (full disk) is retried next tick and never
    /// credited; the write path surfaces the same failure by
    /// name at the flush barrier.
    fn syncWorker(state: *SyncState) void {
        while (!state.closing.load(.acquire)) {
            sys.sleepNs(@intCast(group_commit_interval_ms * std.time.ns_per_ms));
            // Write buffered records (L0/L1 acks that did not
            // barrier) to the kernel before fdatasync, so they
            // become SIGKILL-durable within one tick instead of
            // waiting for the next L2/L3 batch. Serialized with
            // barriers on flush_mutex: an L2 barrier that loses
            // the race waits for this write, which covers its
            // records too (flushToKernel helping semantics).
            // Failure is counted and retried next tick; the next
            // L2/L3 barrier surfaces it by name before acking.
            var any_pending = false;
            for (state.wal_stripes) |*stripe| {
                if (stripe.pending_records.load(.acquire) > 0) any_pending = true;
            }
            if (any_pending) {
                state.flush_mutex.lock();
                for (state.wal_stripes) |*stripe| {
                    stripe.flushToKernel() catch {
                        _ = state.sync_errors.fetchAdd(1, .monotonic);
                    };
                }
                state.flush_mutex.unlock();
            }
            for (&state.stripes) |*stripe| {
                const written = stripe.written_seq.load(.acquire);
                if (written == stripe.synced_seq.load(.monotonic)) continue;
                stripe.file.dataSync() catch {
                    _ = state.sync_errors.fetchAdd(1, .monotonic);
                    continue;
                };
                // fetchMax, never store: a concurrent L3
                // flushAndSync may already have credited a
                // newer sequence; regressing synced_seq would
                // only cause a spurious re-sync, but the
                // monotonic invariant is free to keep exact.
                _ = stripe.synced_seq.fetchMax(written, .release);
            }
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
    /// output (on-disk format unchanged, proven by the test
    /// below against simd.hashBytes), but for record-sized
    /// payloads (~15-40 B) the vector version's lane setup +
    /// tail-mask construction cost several times the arithmetic
    /// itself (microbench pass 6: ~30-47 ns vector vs ~6-7 ns
    /// scalar).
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

    /// checksumHex over parts without concatenating them: the
    /// 4 FNV lanes are selected by global byte position, so a
    /// part boundary mid-lane-group carries over exactly.
    /// Byte-identical to checksumHex(concat(parts)) — proven by
    /// the test at the bottom of this file.
    fn checksumHexParts(parts: []const []const u8) [16]u8 {
        var lanes: [4]u64 = @splat(0xcbf29ce484222325);
        // Lane of the next byte, carried across parts. The old
        // form recomputed (pos + i) % 4 per tail byte — a
        // division on every record's alignment/tail bytes.
        var lane: usize = 0;
        for (parts) |part| {
            var i: usize = 0;
            // Align to a lane-group boundary first.
            while (i < part.len and lane != 0) : (i += 1) {
                lanes[lane] = (lanes[lane] ^ part[i]) *% 0x100000001b3;
                lane = (lane + 1) & 3;
            }
            while (i + 4 <= part.len) : (i += 4) {
                lanes[0] = (lanes[0] ^ part[i]) *% 0x100000001b3;
                lanes[1] = (lanes[1] ^ part[i + 1]) *% 0x100000001b3;
                lanes[2] = (lanes[2] ^ part[i + 2]) *% 0x100000001b3;
                lanes[3] = (lanes[3] ^ part[i + 3]) *% 0x100000001b3;
            }
            while (i < part.len) : (i += 1) {
                lanes[lane] = (lanes[lane] ^ part[i]) *% 0x100000001b3;
                lane = (lane + 1) & 3;
            }
        }
        const h = lanes[0] ^ lanes[1] ^ lanes[2] ^ lanes[3];
        var out: [16]u8 = undefined;
        inline for (0..8) |i| {
            const byte: u8 = @truncate(h >> (56 - 8 * i));
            out[i * 2] = hex_pairs[byte][0];
            out[i * 2 + 1] = hex_pairs[byte][1];
        }
        return out;
    }

    /// Format a signed decimal into `buf`, returning the slice
    /// used. Manual formatting keeps std.fmt off the mutation
    /// hot path. Two-digit table: one division per digit pair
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

    /// Buffer one record payload given as parts on `stripe`.
    /// This does not by itself make the record visible to a
    /// restarted process: callers must `flushForReplies` before
    /// acknowledging it.
    pub fn appendPartsStripe(self: *Wal, stripe: usize, parts: []const []const u8) !void {
        std.debug.assert(stripe < stripe_count);
        try self.stripes[stripe].appendParts(self.allocator, parts);
    }

    /// Buffer one already-formatted record payload (without
    /// checksum) on `stripe`.
    pub fn appendStripe(self: *Wal, stripe: usize, payload: []const u8) !void {
        return self.appendPartsStripe(stripe, &.{payload});
    }

    /// Stripe-0 appends, kept for callers without a key hash
    /// (tests, one-off records). The kv mutation paths always
    /// route by stripeForHash; routing a key's records through
    /// here AND through its stripe would break per-key order.
    pub fn appendParts(self: *Wal, parts: []const []const u8) !void {
        return self.appendPartsStripe(0, parts);
    }

    pub fn append(self: *Wal, payload: []const u8) !void {
        return self.appendStripe(0, payload);
    }

    pub fn appendSetStripe(self: *Wal, stripe: usize, key: []const u8, value: []const u8) !void {
        try self.appendPartsStripe(stripe, &.{ "SET ", key, " ", value });
    }

    pub fn appendDelStripe(self: *Wal, stripe: usize, key: []const u8) !void {
        try self.appendPartsStripe(stripe, &.{ "DEL ", key });
    }

    pub fn appendIncrStripe(self: *Wal, stripe: usize, key: []const u8, node: []const u8, absolute: i64) !void {
        var num_buf: [24]u8 = undefined;
        const num = formatI64(&num_buf, absolute);
        try self.appendPartsStripe(stripe, &.{ "INCR ", key, " ", node, " ", num });
    }

    pub fn appendAddSetStripe(self: *Wal, stripe: usize, key: []const u8, member: []const u8, tag: []const u8) !void {
        try self.appendPartsStripe(stripe, &.{ "ADDSET ", key, " ", member, " ", tag });
    }

    pub fn appendSet(self: *Wal, key: []const u8, value: []const u8) !void {
        try self.appendSetStripe(0, key, value);
    }

    pub fn appendDel(self: *Wal, key: []const u8) !void {
        try self.appendDelStripe(0, key);
    }

    pub fn appendIncr(self: *Wal, key: []const u8, node: []const u8, absolute: i64) !void {
        try self.appendIncrStripe(0, key, node, absolute);
    }

    pub fn appendAddSet(self: *Wal, key: []const u8, member: []const u8, tag: []const u8) !void {
        try self.appendAddSetStripe(0, key, member, tag);
    }

    /// Largest binary (OPB) payload a B2 record may carry: a 1 MiB
    /// value plus key/member/idempotency overhead, with headroom
    /// for a DELSET tombstone list. Replay rejects larger lengths
    /// as a corrupt tail instead of allocating for them.
    pub const max_binary_payload: usize = 32 * 1024 * 1024;

    /// Buffer one binary OPB payload as a length-prefixed B2
    /// record on `stripe`: `B2 <len> <payload> <checksum>\n`.
    /// The payload may contain any bytes; replay frames it by
    /// length, never by scanning for a newline inside it.
    pub fn appendBinaryStripe(self: *Wal, stripe: usize, payload: []const u8) !void {
        return self.appendBinaryPartsStripe(stripe, &.{payload});
    }

    /// appendBinaryStripe from parts: the record is checksummed
    /// and copied once into the stripe buffer (appendParts) —
    /// no intermediate contiguous record allocation/copy.
    pub fn appendBinaryPartsStripe(self: *Wal, stripe: usize, parts: []const []const u8) !void {
        std.debug.assert(stripe < stripe_count);
        std.debug.assert(parts.len <= 16);
        var payload_len: usize = 0;
        for (parts) |part| payload_len += part.len;
        std.debug.assert(payload_len <= max_binary_payload);
        // Manual header: std.fmt.bufPrint per binary record was
        // measurable formatting overhead on every v2 write.
        var header_buf: [24]u8 = undefined;
        header_buf[0] = 'B';
        header_buf[1] = '2';
        header_buf[2] = ' ';
        const digits = formatI64(header_buf[3..], @intCast(payload_len));
        header_buf[3 + digits.len] = ' ';
        const header = header_buf[0 .. 4 + digits.len];
        var combined: [17][]const u8 = undefined;
        combined[0] = header;
        for (parts, 0..) |part, i| combined[i + 1] = part;
        try self.appendPartsStripe(stripe, combined[0 .. parts.len + 1]);
    }

    /// Records appended but not yet written to the kernel, all
    /// stripes. Protocol v2 admission control reads this to shed
    /// writes (OVERLOADED) instead of queueing without bound.
    pub fn pendingRecords(self: *const Wal) usize {
        var total: usize = 0;
        for (self.stripes) |*stripe| {
            total += stripe.pending_records.load(.monotonic);
        }
        return total;
    }

    /// Bytes appended but not yet written to the kernel, all
    /// stripes. The byte companion to pendingRecords: a single
    /// binary record can be 32 MiB, so record count alone does
    /// not bound WAL buffer memory under a stalled disk.
    pub fn pendingBytes(self: *const Wal) usize {
        var total: usize = 0;
        for (self.stripes) |*stripe| {
            total += stripe.pending_bytes.load(.monotonic);
        }
        return total;
    }

    /// Background fdatasync failures so far (never credited;
    /// retried every tick). Zero on a healthy disk.
    pub fn syncErrors(self: *const Wal) u64 {
        return self.sync_state.sync_errors.load(.monotonic);
    }

    /// Durability barrier: write every stripe's buffered
    /// records to the kernel. After this returns, a SIGKILL of
    /// this process cannot lose any record appended before the
    /// call (each stripe's target is its appended sequence at
    /// entry; a record appended concurrently by another thread
    /// is that thread's flush responsibility, and per-key it
    /// cannot be visible to this caller's replies before its
    /// own barrier — see event_loop). Every stripe is attempted
    /// even if one fails; the first error is returned and the
    /// caller must not release replies. fdatasync is the
    /// background thread's job (2 ms window); only when that
    /// thread could not be spawned does this fdatasync inline,
    /// on the same window as before.
    pub fn flushForReplies(self: *Wal) !void {
        // Fast path without the barrier mutex: nothing pending
        // on any stripe (read-only rounds, and barriers that
        // arrive after another reactor already drained).
        if (!self.hasPending()) {
            try self.syncIfDue();
            return;
        }
        var first_err: ?anyerror = null;
        self.sync_state.flush_mutex.lock();
        for (self.stripes) |*stripe| {
            stripe.flushForReplies() catch |err| {
                if (first_err == null) first_err = err;
            };
        }
        self.sync_state.flush_mutex.unlock();
        if (first_err) |err| return err;
        try self.syncIfDue();
    }

    fn hasPending(self: *const Wal) bool {
        for (self.stripes) |*stripe| {
            if (stripe.pending_records.load(.acquire) > 0) return true;
        }
        return false;
    }

    /// Kept for callers that used to drive the group-commit
    /// clock (event loop, io_uring). With the sync thread
    /// running this is a no-op; without it, it fdatasyncs all
    /// dirty stripes inline when due.
    pub fn syncIfDue(self: *Wal) !void {
        if (self.sync_thread != null) return;
        if (!self.hasUnsynced()) return;
        // Serialize the inline fdatasync + bookkeeping;
        // concurrent inline-fallback syncs are harmless but racy
        // on last_sync_ms without this.
        self.inline_sync_mutex.lock();
        defer self.inline_sync_mutex.unlock();
        var pending: usize = 0;
        var unsynced: u64 = 0;
        for (self.stripes) |*stripe| {
            pending += stripe.pending_records.load(.monotonic);
            unsynced += stripe.unsyncedCount();
        }
        if (pending == 0 and unsynced == 0) return;
        const now = sys.milliNow();
        if (now - self.last_sync_ms < group_commit_interval_ms and
            pending + unsynced < group_commit_max_records)
        {
            return;
        }
        var first_err: ?anyerror = null;
        for (self.stripes) |*stripe| {
            stripe.flushToKernel() catch |err| {
                if (first_err == null) first_err = err;
            };
            if (stripe.unsyncedCount() == 0) continue;
            stripe.file.dataSync() catch |err| {
                if (first_err == null) first_err = err;
                continue;
            };
            _ = stripe.sync.synced_seq.fetchMax(
                stripe.sync.written_seq.load(.monotonic),
                .release,
            );
        }
        self.last_sync_ms = now;
        if (first_err) |err| return err;
    }

    /// Flush all stripes to the kernel and fdatasync every
    /// stripe with unsynced records. Every stripe is attempted;
    /// first error returned. Caller holds inline_sync_mutex or
    /// is the only flusher (close).
    fn flushAndSyncLocked(self: *Wal) !void {
        var first_err: ?anyerror = null;
        for (self.stripes) |*stripe| {
            stripe.flushToKernel() catch |err| {
                if (first_err == null) first_err = err;
            };
        }
        for (self.stripes) |*stripe| {
            if (stripe.unsyncedCount() == 0) continue;
            stripe.file.dataSync() catch |err| {
                if (first_err == null) first_err = err;
                continue;
            };
            _ = stripe.sync.synced_seq.fetchMax(
                stripe.sync.written_seq.load(.monotonic),
                .release,
            );
        }
        if (first_err) |err| return err;
    }

    /// L3 barrier. Serialized with flushForReplies on
    /// sync_state.flush_mutex: without it, concurrent L3 barriers (one
    /// per reactor) each fdatasync every stripe and race the
    /// synced_seq credit. Appends never take this mutex, and
    /// flushToKernel's helping semantics stay underneath.
    pub fn flushAndSync(self: *Wal) !void {
        self.sync_state.flush_mutex.lock();
        defer self.sync_state.flush_mutex.unlock();
        try self.flushAndSyncLocked();
        self.last_sync_ms = sys.milliNow();
    }

    pub fn hasUnsynced(self: *const Wal) bool {
        for (self.stripes) |*stripe| {
            if (stripe.hasUnsynced()) return true;
        }
        return false;
    }

    /// Truncate the LEGACY file to `len` bytes (the valid
    /// prefix reported by replay). Kept for the legacy repair
    /// path; `repair` below is what startup should call.
    pub fn truncate(self: *Wal, len: u64) !void {
        try self.legacy_file.truncate(len);
    }

    /// Terminate a final legacy record that replay applied but
    /// that has no trailing newline. See `repair`.
    pub fn terminateLastLine(self: *Wal) !void {
        try self.legacy_file.writeAll("\n");
        try self.legacy_file.dataSync();
    }

    /// Repair every file replay found torn: truncate each
    /// corrupt tail to its valid prefix, or restore the final
    /// newline of a record torn exactly at its newline byte.
    /// Must run after replay and before any new append is
    /// accepted: appending after a corrupt tail would strand
    /// every later record in that file behind it, because the
    /// next replay stops at the same corrupt line and those
    /// acknowledged writes would silently vanish. Every file is
    /// attempted; the first error is returned and callers treat
    /// it as fatal (fail closed) rather than serve on a WAL
    /// whose future appends cannot be replayed.
    pub fn repair(self: *Wal, result: *const ReplayResult) !void {
        var first_err: ?anyerror = null;
        const legacy = result.files[0];
        if (legacy.truncated_tail) {
            self.legacy_file.truncate(legacy.valid_len) catch |err| {
                if (first_err == null) first_err = err;
            };
        } else if (legacy.exists and !legacy.ends_with_newline) {
            self.terminateLastLine() catch |err| {
                if (first_err == null) first_err = err;
            };
        }
        for (self.stripes, 0..) |*stripe, i| {
            const file_result = result.files[1 + i];
            if (file_result.truncated_tail) {
                stripe.truncate(file_result.valid_len) catch |err| {
                    if (first_err == null) first_err = err;
                };
            } else if (file_result.exists and !file_result.ends_with_newline) {
                stripe.terminateLastLine() catch |err| {
                    if (first_err == null) first_err = err;
                };
            }
        }
        if (first_err) |err| return err;
    }

    /// Replay the whole log: legacy single file first (strictly
    /// older — new appends never touch it), then stripes 0..3.
    /// `apply` is called for every valid record (payload without
    /// checksum). Each file streams in 1 MiB chunks so WAL size
    /// is not capped by a whole-file read, and stops at its own
    /// first corrupt line without affecting the other files.
    /// Missing files are empty, not an error (fresh data dir,
    /// or a pre-striping dir with only the legacy file).
    pub fn replay(
        allocator: std.mem.Allocator,
        base_path: []const u8,
        apply: *const fn (ctx: *anyopaque, payload: []const u8) anyerror!void,
        ctx: *anyopaque,
    ) !ReplayResult {
        var result = ReplayResult{};
        result.files[0] = try replayFile(allocator, base_path, apply, ctx);
        for (0..stripe_count) |i| {
            const path = try stripePath(allocator, base_path, i);
            defer allocator.free(path);
            result.files[1 + i] = try replayFile(allocator, path, apply, ctx);
        }
        for (result.files) |file_result| {
            result.applied += file_result.applied;
            if (file_result.truncated_tail) result.truncated_tail = true;
            if (file_result.exists and !file_result.ends_with_newline)
                result.ends_with_newline = false;
        }
        return result;
    }

    fn replayFile(
        allocator: std.mem.Allocator,
        path: []const u8,
        apply: *const fn (ctx: *anyopaque, payload: []const u8) anyerror!void,
        ctx: *anyopaque,
    ) !FileResult {
        const file = sys.File.openRead(path) catch |err| switch (err) {
            error.FileNotFound => return .{},
            else => return err,
        };
        defer file.close();

        // Streaming buffer: text records frame by newline, B2
        // binary records frame by their length prefix (payload
        // may contain newlines), so the buffer grows to the
        // largest single record (capped) and compacts as records
        // are consumed. Whole-file size is never capped.
        var buf: std.ArrayList(u8) = .empty;
        defer buf.deinit(allocator);
        var base_offset: u64 = 0; // file offset of buf.items[0]
        var valid_len: u64 = 0; // offset just past the last valid record
        var applied: usize = 0;
        var truncated_tail = false;
        var eof = false;
        var ends_with_newline = true; // empty file needs no repair
        var chunk: [256 * 1024]u8 = undefined;

        while (!truncated_tail) {
            // Consume every complete record currently buffered.
            var start: usize = 0;
            while (start < buf.items.len) {
                const rest = buf.items[start..];
                if (rest.len == 1 and rest[0] == '\n') {
                    start += 1;
                    valid_len = base_offset + start;
                    continue;
                }
                if (isBinaryPrefix(rest)) {
                    // B2 <len> <payload> <checksum16>\n
                    if (rest.len < 4) {
                        if (eof) {
                            truncated_tail = true;
                            valid_len = base_offset + start;
                        }
                        break;
                    }
                    const header_end = std.mem.indexOfScalarPos(u8, rest, 3, ' ') orelse {
                        if (rest.len > 24) {
                            truncated_tail = true;
                            valid_len = base_offset + start;
                        }
                        break; // need more bytes (or corrupt, above)
                    };
                    const payload_len = std.fmt.parseInt(usize, rest[3..header_end], 10) catch {
                        truncated_tail = true;
                        valid_len = base_offset + start;
                        break;
                    };
                    if (payload_len > max_binary_payload) {
                        truncated_tail = true;
                        valid_len = base_offset + start;
                        break;
                    }
                    const body_end = header_end + 1 + payload_len; // payload end
                    const record_len = body_end + 18; // ' ' + 16 hex + '\n'
                    if (rest.len < record_len) {
                        // Torn exactly at the final newline: the
                        // record is whole, repair restores '\n'.
                        if (eof and rest.len == record_len - 1 and
                            rest[body_end] == ' ' and
                            std.mem.eql(u8, &checksumHex(rest[0..body_end]), rest[body_end + 1 ..]))
                        {
                            try apply(ctx, rest[header_end + 1 .. body_end]);
                            applied += 1;
                            start += rest.len;
                            valid_len = base_offset + start;
                        } else if (eof) {
                            truncated_tail = true;
                            valid_len = base_offset + start;
                        }
                        break; // need more bytes
                    }
                    if (rest[body_end] != ' ' or rest[record_len - 1] != '\n' or
                        !std.mem.eql(u8, &checksumHex(rest[0..body_end]), rest[body_end + 1 .. record_len - 1]))
                    {
                        truncated_tail = true;
                        valid_len = base_offset + start;
                        break;
                    }
                    try apply(ctx, rest[header_end + 1 .. body_end]);
                    applied += 1;
                    start += record_len;
                    valid_len = base_offset + start;
                    continue;
                }
                // Text record: one line.
                const nl = std.mem.indexOfScalar(u8, rest, '\n') orelse {
                    if (eof) {
                        // Final line without a trailing newline.
                        if (rest.len > 0) {
                            if (try applyLine(rest, apply, ctx)) {
                                applied += 1;
                                start += rest.len;
                                valid_len = base_offset + start;
                            } else {
                                truncated_tail = true;
                                valid_len = base_offset + start;
                            }
                        }
                    } else if (rest.len > 1024 * 1024) {
                        // 1 MiB with no newline and no B2 header:
                        // corrupt tail, do not loop or grow.
                        truncated_tail = true;
                        valid_len = base_offset + start;
                    }
                    break;
                };
                if (nl == 0) {
                    start += 1;
                    valid_len = base_offset + start;
                    continue;
                }
                if (!try applyLine(rest[0..nl], apply, ctx)) {
                    truncated_tail = true;
                    valid_len = base_offset + start;
                    break;
                }
                applied += 1;
                start += nl + 1;
                valid_len = base_offset + start;
            }
            if (truncated_tail) break;
            // Compact the unconsumed tail to the front.
            if (start > 0) {
                const tail = buf.items[start..];
                std.mem.copyForwards(u8, buf.items[0..tail.len], tail);
                buf.shrinkRetainingCapacity(tail.len);
                base_offset += start;
            }
            if (eof) break;
            const n = try std.posix.read(file.fd, &chunk);
            if (n == 0) {
                eof = true;
            } else {
                ends_with_newline = chunk[n - 1] == '\n';
                try buf.appendSlice(allocator, chunk[0..n]);
            }
        }
        return .{
            .applied = applied,
            .truncated_tail = truncated_tail,
            .valid_len = valid_len,
            .ends_with_newline = ends_with_newline,
            .exists = true,
        };
    }

    /// True when `rest` begins a B2 binary record. A short tail
    /// that is still a prefix of "B2 " counts, so a record split
    /// across reads is never misread as a text line; the caller
    /// waits for more bytes. (A text payload cannot start with
    /// "B2 " — no text verb matches — so this is unambiguous.)
    fn isBinaryPrefix(rest: []const u8) bool {
        const magic = "B2 ";
        const n = @min(rest.len, magic.len);
        return std.mem.eql(u8, rest[0..n], magic[0..n]);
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

const testing = std.testing;

const SeenCtx = struct {
    seen: std.ArrayList([]u8) = .empty,
    fn apply(ctx: *anyopaque, payload: []const u8) !void {
        const self: *SeenCtx = @ptrCast(@alignCast(ctx));
        try self.seen.append(testing.allocator, try testing.allocator.dupe(u8, payload));
    }
    fn deinit(self: *SeenCtx) void {
        for (self.seen.items) |x| testing.allocator.free(x);
        self.seen.deinit(testing.allocator);
    }
};

const CountCtx = struct {
    count: usize = 0,
    fn apply(ctx: *anyopaque, payload: []const u8) !void {
        _ = payload;
        const self: *CountCtx = @ptrCast(@alignCast(ctx));
        self.count += 1;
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
    var ctx = SeenCtx{};
    defer ctx.deinit();
    const res = try Wal.replay(alloc, path, SeenCtx.apply, &ctx);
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
    // Append a torn/corrupt tail to stripe 0 by hand (as a crash
    // mid-write would).
    {
        const stripe_path = try Wal.stripePath(alloc, path, 0);
        defer alloc.free(stripe_path);
        const f = try sys.File.openAppend(stripe_path);
        defer f.close();
        try f.writeAll("SET torn half-a-checksu\nSET alsobad\n");
    }
    var ctx = CountCtx{};
    const res = try Wal.replay(alloc, path, CountCtx.apply, &ctx);
    try testing.expectEqual(@as(usize, 1), res.applied);
    try testing.expect(res.truncated_tail);
    try testing.expect(res.files[1].truncated_tail);
    try testing.expectEqual(@as(usize, 1), ctx.count);
}

test "wal: write after torn-tail recovery survives second restart" {
    const alloc = testing.allocator;
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/wal.log", .{tmp.sub_path});
    defer alloc.free(path);
    const stripe_path = try Wal.stripePath(alloc, path, 0);
    defer alloc.free(stripe_path);

    {
        var wal = try Wal.open(alloc, path);
        defer wal.close();
        try wal.appendSet("good", "yes");
        try wal.flushForReplies();
    }
    // Torn tail, plus a valid-looking record stranded behind it.
    {
        const f = try sys.File.openAppend(stripe_path);
        defer f.close();
        try f.writeAll("SET torn half-a-checksu\nSET stranded nope\n");
    }
    var ctx = SeenCtx{};
    defer ctx.deinit();
    const res = try Wal.replay(alloc, path, SeenCtx.apply, &ctx);
    try testing.expectEqual(@as(usize, 1), res.applied);
    try testing.expect(res.truncated_tail);
    // "SET good yes" + ' ' + 16 hex + '\n' = 30 bytes of valid
    // prefix in stripe 0; the legacy file is empty and clean.
    try testing.expectEqual(@as(u64, 30), res.files[1].valid_len);
    try testing.expect(!res.files[0].truncated_tail);

    // Recovery exactly as main does it: repair every torn file
    // before accepting writes, then append a new record.
    {
        var wal = try Wal.open(alloc, path);
        defer wal.close();
        try wal.repair(&res);
        try wal.appendSet("after", "recovery");
        try wal.flushForReplies();
    }
    // Second restart: both the pre-crash and post-recovery
    // records replay; the stranded record is gone for good.
    var ctx2 = SeenCtx{};
    defer ctx2.deinit();
    const res2 = try Wal.replay(alloc, path, SeenCtx.apply, &ctx2);
    try testing.expectEqual(@as(usize, 2), res2.applied);
    try testing.expect(!res2.truncated_tail);
    try testing.expectEqualStrings("SET good yes", ctx2.seen.items[0]);
    try testing.expectEqualStrings("SET after recovery", ctx2.seen.items[1]);

    // Final record torn exactly at its newline: replay applies
    // it, repair restores the newline so the next append does
    // not concatenate onto that line.
    {
        const f = try sys.File.openAppend(stripe_path);
        defer f.close();
        // Remove the trailing newline of the last record: stripe
        // 0 is 30 + ("SET after recovery" + 18) = 66 bytes.
        try f.truncate(65);
    }
    var ctx3 = SeenCtx{};
    defer ctx3.deinit();
    const res3 = try Wal.replay(alloc, path, SeenCtx.apply, &ctx3);
    try testing.expectEqual(@as(usize, 2), res3.applied);
    try testing.expect(!res3.truncated_tail);
    try testing.expect(!res3.ends_with_newline);
    try testing.expect(!res3.files[1].ends_with_newline);
    {
        var wal = try Wal.open(alloc, path);
        defer wal.close();
        try wal.repair(&res3);
        try wal.appendSet("third", "record");
        try wal.flushForReplies();
    }
    var ctx4 = SeenCtx{};
    defer ctx4.deinit();
    const res4 = try Wal.replay(alloc, path, SeenCtx.apply, &ctx4);
    try testing.expectEqual(@as(usize, 3), res4.applied);
    try testing.expect(!res4.truncated_tail);
    try testing.expectEqualStrings("SET third record", ctx4.seen.items[2]);
}

test "wal: legacy single-file log replays first, stripes after" {
    const alloc = testing.allocator;
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/wal.log", .{tmp.sub_path});
    defer alloc.free(path);

    // A data dir as the old single-file build left it: records
    // in wal.log only, byte-identical format, plus a torn tail.
    {
        const f = try sys.File.openAppend(path);
        defer f.close();
        for ([_][]const u8{ "SET keep legacy", "SET old gone", "DEL old" }) |payload| {
            const sum = Wal.checksumHex(payload);
            try f.writeAll(payload);
            try f.writeAll(" ");
            try f.writeAll(&sum);
            try f.writeAll("\n");
        }
        try f.writeAll("SET torn half-a-checksu\n");
    }
    // New build opens the same dir: legacy tail is repaired,
    // new writes go to stripes and win over legacy state.
    {
        var ctx = SeenCtx{};
        defer ctx.deinit();
        const res = try Wal.replay(alloc, path, SeenCtx.apply, &ctx);
        try testing.expectEqual(@as(usize, 3), res.applied);
        try testing.expect(res.files[0].truncated_tail);
        try testing.expectEqual(@as(usize, 3), res.files[0].applied);

        var wal = try Wal.open(alloc, path);
        defer wal.close();
        try wal.repair(&res);
        try wal.appendSetStripe(stripeForHash(0xE000_0000_0000_0000), "keep", "striped");
        try wal.flushForReplies();
    }
    // Restart: legacy replays first, stripe record after it, so
    // the newer value is the last word on the key; the torn
    // legacy tail was truncated and strands nothing.
    var ctx = SeenCtx{};
    defer ctx.deinit();
    const res = try Wal.replay(alloc, path, SeenCtx.apply, &ctx);
    try testing.expectEqual(@as(usize, 4), res.applied);
    try testing.expect(!res.truncated_tail);
    try testing.expectEqualStrings("SET keep legacy", ctx.seen.items[0]);
    try testing.expectEqualStrings("SET keep striped", ctx.seen.items[3]);
}

test "wal: torn stripe does not strand other stripes" {
    const alloc = testing.allocator;
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/wal.log", .{tmp.sub_path});
    defer alloc.free(path);

    {
        var wal = try Wal.open(alloc, path);
        defer wal.close();
        for (0..stripe_count) |i| {
            var key_buf: [16]u8 = undefined;
            const key = try std.fmt.bufPrint(&key_buf, "k{d}", .{i});
            try wal.appendSetStripe(i, key, "v");
        }
        try wal.flushForReplies();
    }
    // Corrupt stripe 3's tail only.
    {
        const stripe_path = try Wal.stripePath(alloc, path, 3);
        defer alloc.free(stripe_path);
        const f = try sys.File.openAppend(stripe_path);
        defer f.close();
        try f.writeAll("SET torn half-a-checksu\n");
    }
    var ctx = CountCtx{};
    const res = try Wal.replay(alloc, path, CountCtx.apply, &ctx);
    try testing.expectEqual(@as(usize, stripe_count), res.applied);
    try testing.expect(res.truncated_tail);
    try testing.expect(res.files[1 + 3].truncated_tail);
    for (0..stripe_count) |i| {
        if (i != 3) try testing.expect(!res.files[1 + i].truncated_tail);
    }
    // Repair + append to the torn stripe; everything replays.
    {
        var wal = try Wal.open(alloc, path);
        defer wal.close();
        try wal.repair(&res);
        try wal.appendSetStripe(3, "k3", "v2");
        try wal.flushForReplies();
    }
    var ctx2 = CountCtx{};
    const res2 = try Wal.replay(alloc, path, CountCtx.apply, &ctx2);
    try testing.expectEqual(@as(usize, stripe_count + 1), res2.applied);
    try testing.expect(!res2.truncated_tail);
}

test "wal: streaming replay crosses chunk boundary, no size cap" {
    const alloc = testing.allocator;
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/wal.log", .{tmp.sub_path});
    defer alloc.free(path);

    // >1 MiB of records in one stripe so replay must stream
    // multiple chunks and carry a partial line across the
    // boundary.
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

test "wal: buffered append reaches kernel on sync tick, no barrier" {
    // L0/L1 contract: append acks from the pending buffer, the
    // background sync thread writes it to the kernel within one
    // group-commit tick. No flushForReplies call here.
    const alloc = testing.allocator;
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/wal.log", .{tmp.sub_path});
    defer alloc.free(path);

    var wal = try Wal.open(alloc, path);
    defer wal.close();
    try wal.appendSetStripe(2, "k", "v");
    var waited_ms: usize = 0;
    while (wal.pendingRecords() > 0 and waited_ms < 2000) : (waited_ms += 5) {
        sys.sleepNs(5 * std.time.ns_per_ms);
    }
    try testing.expectEqual(@as(usize, 0), wal.pendingRecords());
    var ctx = CountCtx{};
    const res = try Wal.replay(alloc, path, CountCtx.apply, &ctx);
    try testing.expectEqual(@as(usize, 1), res.applied);
}

test "wal: concurrent appenders and flushers keep every record, per-key order" {
    const alloc = testing.allocator;
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/wal.log", .{tmp.sub_path});
    defer alloc.free(path);

    var wal = try Wal.open(alloc, path);
    const workers = 8;
    const per_worker = 500;
    const Worker = struct {
        fn run(w: *Wal, id: usize) void {
            // One key per worker, routed to its stripe the way
            // kv routes by key hash (id in the top bits). Values
            // are the sequence number, so replay must observe
            // them strictly increasing per key.
            const stripe = stripeForHash(@as(u64, id) << 61);
            var key_buf: [32]u8 = undefined;
            const key = std.fmt.bufPrint(&key_buf, "k{d}", .{id}) catch unreachable;
            var val_buf: [32]u8 = undefined;
            for (0..per_worker) |i| {
                const val = std.fmt.bufPrint(&val_buf, "{d}", .{i}) catch unreachable;
                w.appendSetStripe(stripe, key, val) catch unreachable;
                // Flush like a reactor releasing replies; helpers
                // and waiters interleave here, across stripes.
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
        last: [workers]i64 = @splat(-1),
        fn apply(ctx: *anyopaque, payload: []const u8) !void {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            self.count += 1;
            var it = std.mem.splitScalar(u8, payload, ' ');
            _ = it.next(); // SET
            const key = it.next().?;
            const id = try std.fmt.parseInt(usize, key[1..], 10);
            const val = try std.fmt.parseInt(i64, it.next().?, 10);
            // Per-key order: strictly the next sequence number.
            try testing.expectEqual(self.last[id] + 1, val);
            self.last[id] = val;
        }
    };
    var ctx = Ctx{};
    const res = try Wal.replay(alloc, path, Ctx.apply, &ctx);
    try testing.expectEqual(@as(usize, workers * per_worker), res.applied);
    try testing.expect(!res.truncated_tail);
    for (ctx.last) |last| try testing.expectEqual(@as(i64, per_worker - 1), last);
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
    // Stripe derivation: top 2 bits, shard group (top 8 bits
    // >> 6) agrees for every shard index.
    for (0..256) |shard| {
        const hash = @as(u64, shard) << 56;
        try testing.expectEqual(shard >> 6, stripeForHash(hash));
    }
}

test "wal: binary B2 records replay byte-exact beside text records" {
    const alloc = testing.allocator;
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/wal.log", .{tmp.sub_path});
    defer alloc.free(path);

    const bin1 = "\x01\x00\xff key with spaces\nand\nnewlines\x00\xfe";
    const big = try alloc.alloc(u8, 300_000);
    defer alloc.free(big);
    for (big, 0..) |*b, i| b.* = @truncate(i * 31 + 7);
    {
        var wal = try Wal.open(alloc, path);
        defer wal.close();
        try wal.appendSetStripe(1, "tk", "tv");
        try wal.appendBinaryStripe(1, bin1);
        try wal.appendBinaryStripe(1, big);
        try wal.appendDelStripe(1, "tk");
        try wal.flushForReplies();
        try testing.expectEqual(@as(usize, 0), wal.pendingRecords());
    }
    var ctx = SeenCtx{};
    defer ctx.deinit();
    const res = try Wal.replay(alloc, path, SeenCtx.apply, &ctx);
    try testing.expectEqual(@as(usize, 4), res.applied);
    try testing.expect(!res.truncated_tail);
    try testing.expectEqualStrings("SET tk tv", ctx.seen.items[0]);
    try testing.expectEqualSlices(u8, bin1, ctx.seen.items[1]);
    try testing.expectEqualSlices(u8, big, ctx.seen.items[2]);
    try testing.expectEqualStrings("DEL tk", ctx.seen.items[3]);
}

test "wal: pendingBytes tracks append/flush; flushAndSync is the L3 barrier" {
    const alloc = testing.allocator;
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/wal.log", .{tmp.sub_path});
    defer alloc.free(path);

    var wal = try Wal.open(alloc, path);
    defer wal.close();
    try testing.expectEqual(@as(usize, 0), wal.pendingBytes());
    try testing.expectEqual(@as(u64, 0), wal.syncErrors());

    // L1: appended = buffered only, bytes accounted, unsynced.
    try wal.appendSetStripe(2, "k1", "v1");
    try wal.appendBinaryStripe(2, &@as([1000]u8, @splat(0x78)));
    const buffered = wal.pendingBytes();
    try testing.expect(buffered > 1000);
    try testing.expectEqual(@as(usize, 2), wal.pendingRecords());
    try testing.expect(wal.hasUnsynced());

    // L2: written to kernel, byte/record queues drained. The
    // background sync thread may or may not have fdatasynced
    // yet, so hasUnsynced is not asserted here.
    try wal.flushForReplies();
    try testing.expectEqual(@as(usize, 0), wal.pendingBytes());
    try testing.expectEqual(@as(usize, 0), wal.pendingRecords());

    // L3: fdatasync credited before return — nothing unsynced,
    // and a second L3 with no new appends is a clean no-op.
    try wal.appendSetStripe(2, "k2", "v2");
    try wal.flushAndSync();
    try testing.expect(!wal.hasUnsynced());
    try wal.flushAndSync();
    try testing.expect(!wal.hasUnsynced());
    try testing.expectEqual(@as(u64, 0), wal.syncErrors());
}

test "wal: checksumHexParts equals checksumHex of concatenation at every split" {
    var buf: [257]u8 = undefined;
    for (&buf, 0..) |*b, i| b.* = @truncate(i * 37 + 11);
    for (0..buf.len) |len| {
        const whole = Wal.checksumHex(buf[0..len]);
        // Every two-part split, plus empty parts at both ends.
        for (0..len + 1) |split| {
            const parts = [_][]const u8{ "", buf[0..split], buf[split..len], "" };
            try testing.expectEqualSlices(u8, &whole, &Wal.checksumHexParts(&parts));
        }
        // Three-part splits at lane-misaligning offsets.
        if (len >= 3) {
            const parts = [_][]const u8{ buf[0..1], buf[1..2], buf[2..len] };
            try testing.expectEqualSlices(u8, &whole, &Wal.checksumHexParts(&parts));
        }
    }
}
