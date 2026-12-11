//! In-memory key/value store on top of WAL + snapshots (+ optional LSM).
//!
//! State:
//! * `values` — plain string keys/values (SET/GET/DEL), stored as
//!   SmallValue: values up to 15 bytes live inline in the map entry
//!   (no allocation, no extra cache miss on GET/SET), longer values
//!   heap-allocate exactly once.
//! * `counters` — G-Counter CRDTs (INCR). Mirrored into `values` as a
//!   decimal string so GET sees the current total.
//! * `sets` — OR-Set CRDTs (ADDSET/HASSET).
//!
//! Mutations are WAL-logged before they are visible, replicated to
//! peers through the `replicate` callback, and written through to the
//! LSM backend when configured. WAL durability is group-committed
//! (see wal.zig): the serving loop writes the WAL batch to the
//! kernel before releasing replies and a background thread
//! fdatasyncs at most every 2 ms.
//!
//! Sharding: the store holds `shards.len` independent shards, each
//! with its own mutex and maps. A key's owner shard is
//! `simd.hashBytes(key) % shards.len`, so every operation on one key
//! serializes on exactly one shard (per-key order is preserved) while
//! different keys proceed in parallel. One shard is the original
//! single-core store, byte for byte in behavior; N shards back the
//! multi-core reactor mode, where each reactor owns one shard and
//! cross-core operations are routed to the owner over SPSC rings
//! (see event_loop.zig). WAL, LSM, and the replication callback are
//! shared by all shards (WAL appends are mutex-batched inside
//! wal.zig; RocksDB's C API is thread-safe for put/delete).
//! Batch-locking a shard once per event-loop round was considered
//! and rejected: the uncontended futex mutex is already syscall-free,
//! and snapshot save holds a shard lock for its scan, so longer
//! batch holds would only stall snapshot/gossip for no gain.
//!
//! Map inserts are OOM-safe: capacity is reserved and the key is
//! duplicated before insertion, so a failed allocation can never
//! leave an uninitialized key/value slot inside a map (the old
//! getOrPut-then-dupe order could).

const std = @import("std");
const sys = @import("sys.zig");
const crdt = @import("crdt.zig");
const simd = @import("simd.zig");
const wal_mod = @import("wal.zig");
const lsm_mod = @import("lsm.zig");

pub const max_token_len = 256;

pub const ReplicateFn = *const fn (ctx: *anyopaque, op_payload: []const u8) void;

/// Small-string-optimized value: exactly 16 bytes. Values of up to
/// 15 bytes are stored inline; longer values own a heap slice whose
/// pointer+length live in the same 16 bytes (manual tag byte:
/// len <= 15 means inline, 0xFF means heap). 16 bytes keeps the
/// values-map entry at 32 bytes (key slice + value), so a pow2
/// table of 32k entries is 1 MiB, not 1.3 MiB. Use `.slice()` to
/// read. `set` must not be passed a slice that aliases this
/// value's own storage; it defends against that anyway by copying
/// first when the source overlaps the current contents.
pub const SmallValue = extern struct {
    buf: [15]u8 = undefined,
    len_or_tag: u8 = 0,

    pub const inline_capacity = 15;
    const heap_tag: u8 = 0xff;

    fn heapSlice(self: *const SmallValue) []u8 {
        var ptr: [*]u8 = undefined;
        var len: u32 = undefined;
        @memcpy(std.mem.asBytes(&ptr), self.buf[0..8]);
        @memcpy(std.mem.asBytes(&len), self.buf[8..12]);
        return ptr[0..len];
    }

    fn setHeap(self: *SmallValue, owned: []u8) void {
        const ptr = owned.ptr;
        const len: u32 = @intCast(owned.len);
        @memcpy(self.buf[0..8], std.mem.asBytes(&ptr));
        @memcpy(self.buf[8..12], std.mem.asBytes(&len));
        self.len_or_tag = heap_tag;
    }

    fn isHeap(self: *const SmallValue) bool {
        return self.len_or_tag == heap_tag;
    }

    pub fn init(allocator: std.mem.Allocator, value: []const u8) !SmallValue {
        var result = SmallValue{};
        if (value.len <= inline_capacity) {
            @memcpy(result.buf[0..value.len], value);
            result.len_or_tag = @intCast(value.len);
            return result;
        }
        result.setHeap(try allocator.dupe(u8, value));
        return result;
    }

    pub fn slice(self: *const SmallValue) []const u8 {
        if (self.isHeap()) return self.heapSlice();
        return self.buf[0..self.len_or_tag];
    }

    pub fn deinit(self: *SmallValue, allocator: std.mem.Allocator) void {
        if (self.isHeap()) allocator.free(self.heapSlice());
        self.len_or_tag = 0;
    }

    pub fn set(self: *SmallValue, allocator: std.mem.Allocator, value: []const u8) !void {
        // Aliasing guard: if `value` points into our own storage,
        // copy it out before freeing/overwriting anything.
        const current = self.slice();
        if (value.len > 0 and current.len > 0) {
            const v_start = @intFromPtr(value.ptr);
            const c_start = @intFromPtr(current.ptr);
            if (v_start >= c_start and v_start < c_start + current.len) {
                const copy = try allocator.dupe(u8, value);
                defer allocator.free(copy);
                return self.set(allocator, copy);
            }
        }
        if (value.len <= inline_capacity) {
            self.deinit(allocator);
            @memcpy(self.buf[0..value.len], value);
            self.len_or_tag = @intCast(value.len);
            return;
        }
        // Heap path: allocate before freeing the old value so an OOM
        // leaves the previous value intact.
        const owned = try allocator.dupe(u8, value);
        self.deinit(allocator);
        self.setHeap(owned);
    }
};

/// OOM-safe get-or-insert for maps with owned string keys and a
/// value that can be initialized without allocating. Reserves
/// capacity and duplicates the key BEFORE inserting, so no failure
/// path leaves an uninitialized slot in the map. Caller must hold
/// whatever lock protects the map (the getPtr pre-check and the
/// insert must be atomic with respect to other writers).
pub fn getOrPutOwned(
    comptime V: type,
    map: *std.StringHashMap(V),
    allocator: std.mem.Allocator,
    key: []const u8,
    init_value: V,
) !*V {
    if (map.getPtr(key)) |existing| return existing;
    try map.ensureUnusedCapacity(1);
    const owned_key = try allocator.dupe(u8, key);
    errdefer allocator.free(owned_key);
    const gop = map.getOrPutAssumeCapacity(owned_key);
    std.debug.assert(!gop.found_existing);
    gop.key_ptr.* = owned_key;
    gop.value_ptr.* = init_value;
    return gop.value_ptr;
}

pub const Store = struct {
    /// One key partition: own mutex, own maps. All operations on a
    /// key take exactly this shard's mutex.
    pub const Shard = struct {
        mutex: sys.Mutex = .{},
        values: std.StringHashMap(SmallValue),
        counters: std.StringHashMap(crdt.GCounter),
        sets: std.StringHashMap(crdt.OrSet),

        fn init(allocator: std.mem.Allocator) Shard {
            return .{
                .values = std.StringHashMap(SmallValue).init(allocator),
                .counters = std.StringHashMap(crdt.GCounter).init(allocator),
                .sets = std.StringHashMap(crdt.OrSet).init(allocator),
            };
        }

        fn deinit(self: *Shard, allocator: std.mem.Allocator) void {
            var vit = self.values.iterator();
            while (vit.next()) |e| {
                allocator.free(e.key_ptr.*);
                e.value_ptr.deinit(allocator);
            }
            self.values.deinit();
            var cit = self.counters.iterator();
            while (cit.next()) |e| {
                allocator.free(e.key_ptr.*);
                e.value_ptr.deinit();
            }
            self.counters.deinit();
            var sit = self.sets.iterator();
            while (sit.next()) |e| {
                allocator.free(e.key_ptr.*);
                e.value_ptr.deinit();
            }
            self.sets.deinit();
        }
    };

    allocator: std.mem.Allocator,
    shards: []Shard,
    wal: ?*wal_mod.Wal = null,
    lsm: ?*lsm_mod.Lsm = null,
    node_id: []const u8,
    tag_seq: std.atomic.Value(u64) = .init(0),
    replicate_fn: ?ReplicateFn = null,
    replicate_ctx: ?*anyopaque = null,

    /// Single-shard store: the original single-core behavior.
    pub fn init(
        allocator: std.mem.Allocator,
        node_id: []const u8,
        wal: ?*wal_mod.Wal,
        lsm: ?*lsm_mod.Lsm,
    ) Store {
        return initShards(allocator, node_id, wal, lsm, 1) catch
            @panic("Store.init: out of memory allocating one shard");
    }

    pub fn initShards(
        allocator: std.mem.Allocator,
        node_id: []const u8,
        wal: ?*wal_mod.Wal,
        lsm: ?*lsm_mod.Lsm,
        shard_count: usize,
    ) !Store {
        // Node id goes into fixed tag/WAL buffers; main validates
        // --node length, this assert catches library misuse.
        std.debug.assert(node_id.len >= 1 and node_id.len <= 64);
        std.debug.assert(shard_count >= 1);
        const shards = try allocator.alloc(Shard, shard_count);
        for (shards) |*shard| shard.* = Shard.init(allocator);
        return .{
            .allocator = allocator,
            .shards = shards,
            .wal = wal,
            .lsm = lsm,
            .node_id = node_id,
        };
    }

    pub fn deinit(self: *Store) void {
        for (self.shards) |*shard| shard.deinit(self.allocator);
        self.allocator.free(self.shards);
    }

    pub fn shardCount(self: *const Store) usize {
        return self.shards.len;
    }

    /// Owner shard index for a key. Stable for a given shard count;
    /// every operation on the key routes here, which is what makes
    /// per-key ordering hold across reactors.
    pub fn ownerIndex(self: *const Store, key: []const u8) usize {
        if (self.shards.len == 1) return 0;
        return @intCast(simd.hashBytes(key) % @as(u64, @intCast(self.shards.len)));
    }

    pub fn shardFor(self: *Store, key: []const u8) *Shard {
        return &self.shards[self.ownerIndex(key)];
    }

    pub const CommandKind = enum {
        set,
        get,
        del,
        incr,
        addset,
        hasset,
        ping,
        quit,
        crash,
        unknown,
        empty,
        too_many,

        pub fn isKeyCommand(self: CommandKind) bool {
            return switch (self) {
                .set, .get, .del, .incr, .addset, .hasset => true,
                else => false,
            };
        }

        pub fn isRead(self: CommandKind) bool {
            return self == .get or self == .hasset;
        }
    };

    /// One parsed protocol line. Parsing once in the reactor lets
    /// routing (kind + key + owner hash) and execution share the
    /// tokenize instead of each redoing it.
    pub const Parsed = struct {
        kind: CommandKind,
        tokens: [4][]const u8 = undefined,
        count: usize = 0,
        key: ?[]const u8 = null,
    };

    pub fn parseCommand(line: []const u8) Parsed {
        var parsed = Parsed{ .kind = .unknown };
        parsed.count = tokenize(line, &parsed.tokens) orelse {
            parsed.kind = .too_many;
            return parsed;
        };
        if (parsed.count == 0) {
            parsed.kind = .empty;
            return parsed;
        }
        const cmd = parsed.tokens[0];
        parsed.kind = switch (cmd.len) {
            3 => if (std.mem.eql(u8, cmd, "SET"))
                .set
            else if (std.mem.eql(u8, cmd, "GET"))
                .get
            else if (std.mem.eql(u8, cmd, "DEL"))
                .del
            else
                .unknown,
            4 => if (std.mem.eql(u8, cmd, "PING"))
                .ping
            else if (std.mem.eql(u8, cmd, "QUIT"))
                .quit
            else if (std.mem.eql(u8, cmd, "INCR"))
                .incr
            else
                .unknown,
            5 => if (std.mem.eql(u8, cmd, "CRASH")) .crash else .unknown,
            6 => if (std.mem.eql(u8, cmd, "ADDSET"))
                .addset
            else if (std.mem.eql(u8, cmd, "HASSET"))
                .hasset
            else
                .unknown,
            else => .unknown,
        };
        if (parsed.kind.isKeyCommand() and parsed.count >= 2) {
            parsed.key = parsed.tokens[1];
        }
        return parsed;
    }

    /// The key a wire-protocol line operates on, or null for
    /// keyless commands (PING/QUIT/CRASH/unknown/malformed).
    pub fn commandKey(line: []const u8) ?[]const u8 {
        return parseCommand(line).key;
    }

    pub fn setReplicator(self: *Store, f: ?ReplicateFn, ctx: ?*anyopaque) void {
        self.replicate_fn = f;
        self.replicate_ctx = ctx;
    }

    // -- internal helpers; caller must hold the shard's mutex -----------------------

    fn putValueLocked(self: *Store, shard: *Shard, key: []const u8, value: []const u8) !void {
        if (shard.values.getPtr(key)) |existing| {
            return existing.set(self.allocator, value);
        }
        // Reserve + duplicate key and value before inserting: any
        // OOM leaves the map exactly as it was.
        try shard.values.ensureUnusedCapacity(1);
        const owned_key = try self.allocator.dupe(u8, key);
        errdefer self.allocator.free(owned_key);
        var owned_value = try SmallValue.init(self.allocator, value);
        errdefer owned_value.deinit(self.allocator);
        const gop = shard.values.getOrPutAssumeCapacity(owned_key);
        std.debug.assert(!gop.found_existing);
        gop.key_ptr.* = owned_key;
        gop.value_ptr.* = owned_value;
    }

    fn removeValueLocked(self: *Store, shard: *Shard, key: []const u8) void {
        if (shard.values.fetchRemove(key)) |kv| {
            self.allocator.free(kv.key);
            var value = kv.value;
            value.deinit(self.allocator);
        }
    }

    fn removeCounterLocked(self: *Store, shard: *Shard, key: []const u8) void {
        // Guard: most workloads have no counters; skip the hash
        // lookup on every SET/DEL when the map is empty.
        if (shard.counters.count() == 0) return;
        if (shard.counters.fetchRemove(key)) |kv| {
            self.allocator.free(kv.key);
            var c = kv.value;
            c.deinit();
        }
    }

    fn removeSetLocked(self: *Store, shard: *Shard, key: []const u8) void {
        if (shard.sets.count() == 0) return;
        if (shard.sets.fetchRemove(key)) |kv| {
            self.allocator.free(kv.key);
            var s = kv.value;
            s.deinit();
        }
    }

    /// Invoke the replication callback. Callers must NOT hold a
    /// shard mutex: the callback can block on a peer TCP connect
    /// (gossip fallback), and holding the shard lock across it
    /// stalls the owning reactor and snapshot save. Mutations
    /// format the payload under the lock, unlock, then call this.
    fn replicate(self: *Store, payload: []const u8) void {
        if (self.replicate_fn) |f| f(self.replicate_ctx.?, payload);
    }

    // -- public mutations (lock, WAL, replicate, LSM) ---------------------

    pub fn set(self: *Store, key: []const u8, value: []const u8) !void {
        return self.setShard(self.shardFor(key), key, value);
    }

    /// set() against a known shard (reactor already hashed the key
    /// for routing; hashing again here would be pure waste).
    pub fn setShard(self: *Store, shard: *Shard, key: []const u8, value: []const u8) !void {
        var repl_buf: [max_token_len * 2 + 8]u8 = undefined;
        var repl_len: usize = 0;
        {
            shard.mutex.lock();
            defer shard.mutex.unlock();
            if (self.wal) |w| try w.appendSet(key, value);
            try self.putValueLocked(shard, key, value);
            self.removeCounterLocked(shard, key); // SET wins over a previous counter
            if (self.lsm) |l| try l.put(key, value);
            // Formatting the replication payload when no peer is
            // configured is pure waste on every mutation.
            if (self.replicate_fn != null) {
                const payload = try std.fmt.bufPrint(&repl_buf, "SET {s} {s}", .{ key, value });
                repl_len = payload.len;
            }
        }
        if (repl_len > 0) self.replicate(repl_buf[0..repl_len]);
    }

    /// Returns true when a key was actually deleted.
    pub fn del(self: *Store, key: []const u8) !bool {
        return self.delShard(self.shardFor(key), key);
    }

    pub fn delShard(self: *Store, shard: *Shard, key: []const u8) !bool {
        var repl_buf: [max_token_len + 8]u8 = undefined;
        var repl_len: usize = 0;
        var deleted = false;
        {
            shard.mutex.lock();
            defer shard.mutex.unlock();
            // One entry lookup for values; counters/sets only consulted
            // when non-empty. Removal is by pointer, no second hash.
            const entry = shard.values.getEntry(key);
            const in_counters = shard.counters.count() > 0 and shard.counters.contains(key);
            const in_sets = shard.sets.count() > 0 and shard.sets.contains(key);
            if (entry == null and !in_counters and !in_sets) return false;
            if (self.wal) |w| try w.appendDel(key);
            if (entry) |e| {
                const owned_key = e.key_ptr.*;
                var value = e.value_ptr.*;
                _ = shard.values.removeByPtr(e.key_ptr);
                self.allocator.free(owned_key);
                value.deinit(self.allocator);
            }
            if (in_counters) self.removeCounterLocked(shard, key);
            if (in_sets) self.removeSetLocked(shard, key);
            if (self.lsm) |l| try l.delete(key);
            if (self.replicate_fn != null) {
                const payload = try std.fmt.bufPrint(&repl_buf, "DEL {s}", .{key});
                repl_len = payload.len;
            }
            deleted = true;
        }
        if (repl_len > 0) self.replicate(repl_buf[0..repl_len]);
        return deleted;
    }

    pub fn incr(self: *Store, key: []const u8) !i64 {
        return self.incrBy(key, self.node_id, 1);
    }

    /// CRDT increment: `node` is the replica that observed the increment,
    /// `delta` is how much that replica's entry grows. Local calls use our
    /// own node id and delta 1; replication calls carry the remote values.
    pub fn incrBy(self: *Store, key: []const u8, node: []const u8, delta: i64) !i64 {
        return self.incrShard(self.shardFor(key), key, node, delta);
    }

    pub fn incrShard(self: *Store, shard: *Shard, key: []const u8, node: []const u8, delta: i64) !i64 {
        var repl_buf: [max_token_len + 64]u8 = undefined;
        var repl_len: usize = 0;
        var total: i64 = 0;
        {
            shard.mutex.lock();
            defer shard.mutex.unlock();
            const is_local = std.mem.eql(u8, node, self.node_id);
            const counter = try getOrPutOwned(
                crdt.GCounter,
                &shard.counters,
                self.allocator,
                key,
                crdt.GCounter.init(self.allocator),
            );
            const node_value = try counter.increment(node, delta);
            total = counter.total();
            // WAL + replication carry the ABSOLUTE per-node value so a
            // replayed or duplicated record merges idempotently (max).
            if (is_local) {
                if (self.wal) |w| try w.appendIncr(key, node, node_value);
            }
            // Mirror into the plain value map so GET works.
            var num_buf: [32]u8 = undefined;
            const num = wal_mod.Wal.formatI64(&num_buf, total);
            try self.putValueLocked(shard, key, num);
            if (is_local and self.replicate_fn != null) {
                const payload = try std.fmt.bufPrint(&repl_buf, "INCR {s} {s} {d}", .{ key, node, node_value });
                repl_len = payload.len;
            }
        }
        if (repl_len > 0) self.replicate(repl_buf[0..repl_len]);
        return total;
    }

    /// Add a member to an OR-Set. Returns the unique tag used, for the WAL.
    pub fn addSet(self: *Store, key: []const u8, member: []const u8) ![]u8 {
        var tag_buf: [128]u8 = undefined;
        const tag = try self.addSetFast(key, member, &tag_buf);
        return self.allocator.dupe(u8, tag);
    }

    /// Allocation-light ADDSET used by the wire path. The tag is
    /// formatted into caller-owned stack storage; OrSet duplicates it
    /// only because the tag itself is durable CRDT state.
    pub fn addSetFast(
        self: *Store,
        key: []const u8,
        member: []const u8,
        tag_buf: []u8,
    ) ![]const u8 {
        return self.addSetFastShard(self.shardFor(key), key, member, tag_buf);
    }

    pub fn addSetFastShard(
        self: *Store,
        shard: *Shard,
        key: []const u8,
        member: []const u8,
        tag_buf: []u8,
    ) ![]const u8 {
        // Tag is "<node_id>:<seq>"; a long --node would overflow the
        // caller's stack buffer (panic in @memcpy / formatI64).
        if (self.node_id.len + 1 + 20 > tag_buf.len)
            return error.NodeIdTooLong;
        var repl_buf: [max_token_len * 2 + 64]u8 = undefined;
        var repl_len: usize = 0;
        var tag: []const u8 = undefined;
        {
            shard.mutex.lock();
            defer shard.mutex.unlock();
            const seq = self.tag_seq.fetchAdd(1, .monotonic);
            @memcpy(tag_buf[0..self.node_id.len], self.node_id);
            tag_buf[self.node_id.len] = ':';
            const seq_text = wal_mod.Wal.formatI64(
                tag_buf[self.node_id.len + 1 ..],
                @intCast(seq),
            );
            tag = tag_buf[0 .. self.node_id.len + 1 + seq_text.len];
            if (self.wal) |w| try w.appendAddSet(key, member, tag);
            const set_ptr = try getOrPutOwned(
                crdt.OrSet,
                &shard.sets,
                self.allocator,
                key,
                crdt.OrSet.init(self.allocator),
            );
            try set_ptr.add(member, tag);
            if (self.replicate_fn != null) {
                const payload = try std.fmt.bufPrint(&repl_buf, "ADDSET {s} {s} {s}", .{ key, member, tag });
                repl_len = payload.len;
            }
        }
        if (repl_len > 0) self.replicate(repl_buf[0..repl_len]);
        return tag;
    }

    pub fn hasSet(self: *Store, key: []const u8, member: []const u8) bool {
        return self.hasSetShard(self.shardFor(key), key, member);
    }

    pub fn hasSetShard(self: *Store, shard: *Shard, key: []const u8, member: []const u8) bool {
        _ = self;
        shard.mutex.lock();
        defer shard.mutex.unlock();
        const s = shard.sets.get(key) orelse return false;
        return s.contains(member);
    }

    pub fn get(self: *Store, key: []const u8, allocator: std.mem.Allocator) !?[]u8 {
        const shard = self.shardFor(key);
        shard.mutex.lock();
        defer shard.mutex.unlock();
        const v = shard.values.getPtr(key) orelse return null;
        return try allocator.dupe(u8, v.slice());
    }

    /// Append `$value` or `$-1` directly to a reusable output buffer.
    pub fn getInto(
        self: *Store,
        key: []const u8,
        out: *std.ArrayList(u8),
    ) !void {
        return self.getIntoShard(self.shardFor(key), key, out);
    }

    pub fn getIntoShard(
        self: *Store,
        shard: *Shard,
        key: []const u8,
        out: *std.ArrayList(u8),
    ) !void {
        shard.mutex.lock();
        defer shard.mutex.unlock();
        if (shard.values.getPtr(key)) |v| {
            try out.append(self.allocator, '$');
            try out.appendSlice(self.allocator, v.slice());
        } else {
            try out.appendSlice(self.allocator, "$-1");
        }
    }

    pub fn flushWalForReplies(self: *Store) !void {
        if (self.wal) |w| try w.flushForReplies();
    }

    pub fn syncWalIfDue(self: *Store) !void {
        if (self.wal) |w| try w.syncIfDue();
    }

    pub fn walHasUnsynced(self: *Store) bool {
        return if (self.wal) |w| w.hasUnsynced() else false;
    }

    /// Merge a deserialized G-Counter into the owning shard and
    /// mirror its total into the value map (snapshot load).
    pub fn mergeCounter(self: *Store, key: []const u8, src: *crdt.GCounter) !void {
        const shard = self.shardFor(key);
        shard.mutex.lock();
        defer shard.mutex.unlock();
        const counter = try getOrPutOwned(
            crdt.GCounter,
            &shard.counters,
            self.allocator,
            key,
            crdt.GCounter.init(self.allocator),
        );
        try counter.merge(src);
        var num_buf: [32]u8 = undefined;
        const num = wal_mod.Wal.formatI64(&num_buf, counter.total());
        try self.putValueLocked(shard, key, num);
    }

    /// Remove a member's tags on the owning shard (snapshot
    /// tombstone rebuild).
    pub fn removeSetMember(self: *Store, key: []const u8, member: []const u8) !void {
        const shard = self.shardFor(key);
        shard.mutex.lock();
        defer shard.mutex.unlock();
        if (shard.sets.getPtr(key)) |set_ptr| {
            const removed = try set_ptr.remove(member);
            for (removed) |t| self.allocator.free(t);
            self.allocator.free(removed);
        }
    }

    /// Tombstone exactly one tag of a member (snapshot load of an
    /// R line). Unlike removeSetMember this must not touch the
    /// member's other, live tags.
    pub fn removeSetTag(self: *Store, key: []const u8, member: []const u8, tag: []const u8) !void {
        const shard = self.shardFor(key);
        shard.mutex.lock();
        defer shard.mutex.unlock();
        const set_ptr = try getOrPutOwned(
            crdt.OrSet,
            &shard.sets,
            self.allocator,
            key,
            crdt.OrSet.init(self.allocator),
        );
        try set_ptr.removeTag(member, tag);
    }

    // -- apply a WAL / replication payload without re-logging --------------

    /// Apply one WAL record payload (`SET k v`, `DEL k`, `INCR k node d`,
    /// `ADDSET k member tag`). Used by WAL replay and gossip replication.
    /// Does not re-log to the WAL and does not re-replicate.
    pub fn applyPayload(self: *Store, payload: []const u8) !void {
        var it = std.mem.splitScalar(u8, payload, ' ');
        const op = it.next() orelse return;
        // Every payload form carries the key as its second token;
        // peek it to lock only the owning shard, then rewind.
        const saved = it;
        const key_peek = it.next() orelse return;
        it = saved;
        const shard = self.shardFor(key_peek);
        shard.mutex.lock();
        defer shard.mutex.unlock();
        if (std.mem.eql(u8, op, "SET")) {
            const key = it.next() orelse return;
            const value = it.next() orelse return;
            try self.putValueLocked(shard, key, value);
            self.removeCounterLocked(shard, key);
            if (self.lsm) |l| try l.put(key, value);
        } else if (std.mem.eql(u8, op, "DEL")) {
            const key = it.next() orelse return;
            self.removeValueLocked(shard, key);
            self.removeCounterLocked(shard, key);
            self.removeSetLocked(shard, key);
            if (self.lsm) |l| try l.delete(key);
        } else if (std.mem.eql(u8, op, "INCR")) {
            const key = it.next() orelse return;
            const node = it.next() orelse return;
            // Third field is the ABSOLUTE per-node value (max-merged, so
            // replays and duplicate deliveries are idempotent).
            const value = std.fmt.parseInt(i64, it.next() orelse return, 10) catch return;
            const counter = try getOrPutOwned(
                crdt.GCounter,
                &shard.counters,
                self.allocator,
                key,
                crdt.GCounter.init(self.allocator),
            );
            try counter.setEntry(node, value);
            var num_buf: [32]u8 = undefined;
            const num = wal_mod.Wal.formatI64(&num_buf, counter.total());
            try self.putValueLocked(shard, key, num);
        } else if (std.mem.eql(u8, op, "ADDSET")) {
            const key = it.next() orelse return;
            const member = it.next() orelse return;
            const tag = it.next() orelse return;
            const set_ptr = try getOrPutOwned(
                crdt.OrSet,
                &shard.sets,
                self.allocator,
                key,
                crdt.OrSet.init(self.allocator),
            );
            try set_ptr.add(member, tag);
        }
    }

    /// Apply an op received from a peer: WAL-log it first (so a
    /// replicated write is durable here too), then apply it. Never
    /// re-replicates.
    pub fn applyReplicated(self: *Store, payload: []const u8) !void {
        if (self.wal) |w| {
            try w.append(payload);
            try w.flushForReplies();
        }
        try self.applyPayload(payload);
    }

    // -- wire protocol ------------------------------------------------------

    fn validToken(tok: []const u8) bool {
        if (tok.len == 0 or tok.len > max_token_len) return false;
        // Branchless accumulate: printable ASCII excluding space
        // (0x21..0x7e). One predictable loop, no early-exit branch
        // mispredicts on mostly-valid tokens.
        var bad: u8 = 0;
        for (tok) |ch| {
            bad |= @intFromBool(ch < 0x21 or ch > 0x7e);
        }
        return bad == 0;
    }

    pub const ExecuteResult = enum { replied, quit };

    /// Split a protocol line into at most 4 tokens on space/tab/CR,
    /// single pass, no iterator state machine. Returns token count,
    /// or null when there are more than 4 tokens.
    fn tokenize(line: []const u8, tokens: *[4][]const u8) ?usize {
        var count: usize = 0;
        var i: usize = 0;
        while (i < line.len) {
            while (i < line.len and (line[i] == ' ' or line[i] == '\t' or line[i] == '\r')) : (i += 1) {}
            if (i >= line.len) break;
            if (count == tokens.len) return null;
            const start = i;
            while (i < line.len and line[i] != ' ' and line[i] != '\t' and line[i] != '\r') : (i += 1) {}
            tokens[count] = line[start..i];
            count += 1;
        }
        return count;
    }

    /// Execute one protocol line and append the reply, including its
    /// trailing newline, to a reusable output buffer.
    ///
    /// Durability contract: a mutation may still be in the WAL group-
    /// commit buffer when this returns. The caller must call
    /// `flushWalForReplies` before sending the appended reply.
    pub fn executeInto(
        self: *Store,
        line: []const u8,
        out: *std.ArrayList(u8),
    ) !ExecuteResult {
        return self.executeParsed(parseCommand(line), out, null);
    }

    /// executeInto for an already-parsed line. `shard_hint` is the
    /// owner shard index the reactor computed while routing (it
    /// hashed the key once); null hashes here. A wrong hint would
    /// put the key in the wrong shard, so only the routing code
    /// that computed ownerIndex(key) may pass one.
    pub fn executeParsed(
        self: *Store,
        parsed: Parsed,
        out: *std.ArrayList(u8),
        shard_hint: ?usize,
    ) !ExecuteResult {
        const allocator = self.allocator;
        if (parsed.kind == .too_many) {
            try out.appendSlice(allocator, "-ERR too many arguments\n");
            return .replied;
        }
        if (parsed.kind == .empty) {
            try out.appendSlice(allocator, "-ERR empty command\n");
            return .replied;
        }
        const args = parsed.tokens[1..parsed.count];
        const shard: ?*Shard = if (parsed.key) |key|
            if (shard_hint) |hint| &self.shards[hint] else self.shardFor(key)
        else
            null;

        switch (parsed.kind) {
            .set => {
                if (args.len != 2) {
                    try out.appendSlice(allocator, "-ERR SET needs <key> <value>\n");
                    return .replied;
                }
                if (!validToken(args[0]) or !validToken(args[1])) {
                    try out.appendSlice(
                        allocator,
                        "-ERR key/value must be printable ASCII, max 256 bytes, no spaces\n",
                    );
                    return .replied;
                }
                try self.setShard(shard.?, args[0], args[1]);
                try out.appendSlice(allocator, "+OK\n");
                return .replied;
            },
            .get => {
                if (args.len != 1) {
                    try out.appendSlice(allocator, "-ERR GET needs <key>\n");
                    return .replied;
                }
                if (!validToken(args[0])) {
                    try out.appendSlice(allocator, "-ERR bad key\n");
                    return .replied;
                }
                try self.getIntoShard(shard.?, args[0], out);
                try out.append(allocator, '\n');
                return .replied;
            },
            .del => {
                if (args.len != 1) {
                    try out.appendSlice(allocator, "-ERR DEL needs <key>\n");
                    return .replied;
                }
                if (!validToken(args[0])) {
                    try out.appendSlice(allocator, "-ERR bad key\n");
                    return .replied;
                }
                const deleted = try self.delShard(shard.?, args[0]);
                try out.appendSlice(allocator, if (deleted) ":1\n" else ":0\n");
                return .replied;
            },
            .ping => {
                if (args.len != 0) {
                    try out.appendSlice(allocator, "-ERR PING takes no arguments\n");
                } else {
                    try out.appendSlice(allocator, "+PONG\n");
                }
                return .replied;
            },
            .quit => {
                try out.appendSlice(allocator, "+BYE\n");
                return .quit;
            },
            .incr => {
                if (args.len != 1) {
                    try out.appendSlice(allocator, "-ERR INCR needs <key>\n");
                    return .replied;
                }
                if (!validToken(args[0])) {
                    try out.appendSlice(allocator, "-ERR bad key\n");
                    return .replied;
                }
                const total = try self.incrShard(shard.?, args[0], self.node_id, 1);
                var buf: [32]u8 = undefined;
                buf[0] = ':';
                const num = wal_mod.Wal.formatI64(buf[1..], total);
                try out.appendSlice(allocator, buf[0 .. 1 + num.len]);
                try out.append(allocator, '\n');
                return .replied;
            },
            .crash => return error.ActorCrashed,
            .addset => {
                if (args.len != 2) {
                    try out.appendSlice(allocator, "-ERR ADDSET needs <key> <member>\n");
                    return .replied;
                }
                if (!validToken(args[0]) or !validToken(args[1])) {
                    try out.appendSlice(
                        allocator,
                        "-ERR key/member must be printable ASCII, max 256 bytes, no spaces\n",
                    );
                    return .replied;
                }
                var tag_buf: [128]u8 = undefined;
                _ = try self.addSetFastShard(shard.?, args[0], args[1], &tag_buf);
                try out.appendSlice(allocator, "+OK\n");
                return .replied;
            },
            .hasset => {
                if (args.len != 2) {
                    try out.appendSlice(allocator, "-ERR HASSET needs <key> <member>\n");
                    return .replied;
                }
                if (!validToken(args[0]) or !validToken(args[1])) {
                    try out.appendSlice(allocator, "-ERR bad key/member\n");
                    return .replied;
                }
                const present = self.hasSetShard(shard.?, args[0], args[1]);
                try out.appendSlice(allocator, if (present) ":1\n" else ":0\n");
                return .replied;
            },
            .unknown, .empty, .too_many => {},
        }

        try out.appendSlice(allocator, "-ERR unknown command '");
        try out.appendSlice(allocator, parsed.tokens[0]);
        try out.appendSlice(allocator, "'\n");
        return .replied;
    }

    /// Compatibility wrapper for threaded/TLS paths and tests. Unlike
    /// `executeInto`, it flushes the WAL group-commit buffer before
    /// returning the owned reply (without trailing newline).
    pub fn execute(self: *Store, line: []const u8, allocator: std.mem.Allocator) ![]u8 {
        var out: std.ArrayList(u8) = .empty;
        errdefer out.deinit(allocator);
        _ = try self.executeInto(line, &out);
        try self.flushWalForReplies();
        if (out.items.len > 0 and out.items[out.items.len - 1] == '\n') {
            out.shrinkRetainingCapacity(out.items.len - 1);
        }
        return out.toOwnedSlice(allocator);
    }
};

test "kv: small value sso boundaries" {
    const alloc = testing.allocator;
    try testing.expectEqual(@as(usize, 16), @sizeOf(SmallValue));

    var v = try SmallValue.init(alloc, "123456789012345"); // 15 bytes
    defer v.deinit(alloc);
    try testing.expect(!v.isHeap());
    try testing.expectEqualStrings("123456789012345", v.slice());

    try v.set(alloc, "1234567890123456"); // 16 bytes -> heap
    try testing.expect(v.isHeap());
    try testing.expectEqualStrings("1234567890123456", v.slice());

    try v.set(alloc, "tiny"); // back inline, heap freed
    try testing.expect(!v.isHeap());
    try testing.expectEqualStrings("tiny", v.slice());

    // Aliasing: set from a slice of our own storage.
    try v.set(alloc, "abcdefghijklmnopqrstuvwxyz0123456789");
    const own = v.slice()[2..10];
    try v.set(alloc, own);
    try testing.expectEqualStrings("cdefghij", v.slice());
}

test "kv: protocol round trip in-memory" {
    const alloc = testing.allocator;
    var store = Store.init(alloc, "node-a", null, null);
    defer store.deinit();

    // Each reply is owned and freed right after the check: `defer
    // alloc.free(r)` in a loop would free the LAST reply many times
    // (defer evaluates its argument at scope exit, not at the defer
    // statement) — that double-free is what this used to do.
    const check = struct {
        fn call(s: *Store, line: []const u8, expected: []const u8) !void {
            const r = try s.execute(line, testing.allocator);
            defer testing.allocator.free(r);
            try testing.expectEqualStrings(expected, r);
        }
    }.call;
    const checkPrefix = struct {
        fn call(s: *Store, line: []const u8, prefix: []const u8) !void {
            const r = try s.execute(line, testing.allocator);
            defer testing.allocator.free(r);
            try testing.expect(std.mem.startsWith(u8, r, prefix));
        }
    }.call;

    try check(&store, "PING", "+PONG");
    try check(&store, "GET missing", "$-1");
    try check(&store, "SET k1 hello", "+OK");
    try check(&store, "GET k1", "$hello");
    try check(&store, "SET k1 a-value-longer-than-twenty-three-bytes", "+OK");
    try check(&store, "GET k1", "$a-value-longer-than-twenty-three-bytes");
    try check(&store, "INCR ctr", ":1");
    try check(&store, "INCR ctr", ":2");
    try check(&store, "GET ctr", "$2");
    try check(&store, "ADDSET s m1", "+OK");
    try check(&store, "HASSET s m1", ":1");
    try check(&store, "HASSET s m2", ":0");
    try check(&store, "DEL k1", ":1");
    try check(&store, "DEL k1", ":0");
    try check(&store, "DEL ctr", ":1");
    try check(&store, "GET ctr", "$-1");
    try checkPrefix(&store, "BOGUS x", "-ERR");
    try checkPrefix(&store, "SET onlyone", "-ERR");

    try testing.expectError(error.ActorCrashed, store.execute("CRASH", alloc));
}

test "kv: wal replay restores state" {
    const alloc = testing.allocator;
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const wal_path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/wal.log", .{tmp.sub_path});
    defer alloc.free(wal_path);

    {
        var w = try wal_mod.Wal.open(alloc, wal_path);
        defer w.close();
        var store = Store.init(alloc, "node-a", &w, null);
        defer store.deinit();
        try store.set("k1", "v1");
        _ = try store.incr("ctr");
        _ = try store.incr("ctr");
        const _tag = try store.addSet("s", "m1");
        alloc.free(_tag);
    }
    // New store, replay the WAL.
    {
        var store = Store.init(alloc, "node-a", null, null);
        defer store.deinit();
        const Ctx = struct {
            store: *Store,
            fn apply(ctx: *anyopaque, payload: []const u8) !void {
                const self: *@This() = @ptrCast(@alignCast(ctx));
                try self.store.applyPayload(payload);
            }
        };
        var ctx = Ctx{ .store = &store };
        const res = try wal_mod.Wal.replay(alloc, wal_path, Ctx.apply, &ctx);
        try testing.expectEqual(@as(usize, 4), res.applied);
        const v = try store.get("k1", alloc);
        defer if (v) |x| alloc.free(x);
        try testing.expectEqualStrings("v1", v.?);
        const c = try store.get("ctr", alloc);
        defer if (c) |x| alloc.free(x);
        try testing.expectEqualStrings("2", c.?);
        try testing.expect(store.hasSet("s", "m1"));
    }
}

const testing = std.testing;

test "kv: sharded store routes keys to owners" {
    const alloc = testing.allocator;
    var store = try Store.initShards(alloc, "node-a", null, null, 4);
    defer store.deinit();
    try testing.expectEqual(@as(usize, 4), store.shardCount());

    // Keys spread across more than one shard, owner is stable.
    var seen: [4]bool = @splat(false);
    var buf: [32]u8 = undefined;
    for (0..200) |i| {
        const key = try std.fmt.bufPrint(&buf, "key{d}", .{i});
        const owner = store.ownerIndex(key);
        try testing.expect(owner < 4);
        try testing.expectEqual(owner, store.ownerIndex(key));
        seen[owner] = true;
    }
    var used: usize = 0;
    for (seen) |s| used += @intFromBool(s);
    try testing.expect(used > 1);

    // Operations land on the owning shard and read back.
    for (0..200) |i| {
        const key = try std.fmt.bufPrint(&buf, "key{d}", .{i});
        try store.set(key, "v");
    }
    for (0..200) |i| {
        const key = try std.fmt.bufPrint(&buf, "key{d}", .{i});
        const v = try store.get(key, alloc);
        defer if (v) |x| alloc.free(x);
        try testing.expectEqualStrings("v", v.?);
        // The value physically lives in the owner shard's map.
        const shard = store.shardFor(key);
        shard.mutex.lock();
        const present = shard.values.contains(key);
        shard.mutex.unlock();
        try testing.expect(present);
    }

    // Single-shard store: every key owned by shard 0.
    var single = Store.init(alloc, "node-a", null, null);
    defer single.deinit();
    try testing.expectEqual(@as(usize, 1), single.shardCount());
    try testing.expectEqual(@as(usize, 0), single.ownerIndex("anything"));
}

test "kv: commandKey extraction" {
    try testing.expectEqualStrings("k", Store.commandKey("SET k v").?);
    try testing.expectEqualStrings("k", Store.commandKey("GET k").?);
    try testing.expectEqualStrings("k", Store.commandKey("DEL k").?);
    try testing.expectEqualStrings("k", Store.commandKey("INCR k").?);
    try testing.expectEqualStrings("k", Store.commandKey("ADDSET k m").?);
    try testing.expectEqualStrings("k", Store.commandKey("HASSET k m").?);
    try testing.expectEqualStrings("k", Store.commandKey("  GET   k  ").?);
    try testing.expect(Store.commandKey("PING") == null);
    try testing.expect(Store.commandKey("QUIT") == null);
    try testing.expect(Store.commandKey("CRASH") == null);
    try testing.expect(Store.commandKey("BOGUS k") == null);
    try testing.expect(Store.commandKey("GET") == null);
    try testing.expect(Store.commandKey("") == null);
}

/// Counting allocator (TigerBeetle's counting_allocator pattern):
/// wraps a backing allocator and tracks live requested bytes, so
/// memory budgets are measured, not guessed.
pub const CountingAllocator = struct {
    backing: std.mem.Allocator,
    live_bytes: usize = 0,
    live_allocs: usize = 0,
    peak_bytes: usize = 0,

    pub fn allocator(self: *CountingAllocator) std.mem.Allocator {
        return .{ .ptr = self, .vtable = &vtable };
    }

    const vtable: std.mem.Allocator.VTable = .{
        .alloc = alloc,
        .resize = resize,
        .remap = remap,
        .free = free,
    };

    fn alloc(ctx: *anyopaque, len: usize, alignment: std.mem.Alignment, ret_addr: usize) ?[*]u8 {
        const self: *CountingAllocator = @ptrCast(@alignCast(ctx));
        const ptr = self.backing.rawAlloc(len, alignment, ret_addr) orelse return null;
        self.live_bytes += len;
        self.live_allocs += 1;
        self.peak_bytes = @max(self.peak_bytes, self.live_bytes);
        return ptr;
    }

    fn resize(ctx: *anyopaque, memory: []u8, alignment: std.mem.Alignment, new_len: usize, ret_addr: usize) bool {
        const self: *CountingAllocator = @ptrCast(@alignCast(ctx));
        if (!self.backing.rawResize(memory, alignment, new_len, ret_addr)) return false;
        self.live_bytes = self.live_bytes - memory.len + new_len;
        self.peak_bytes = @max(self.peak_bytes, self.live_bytes);
        return true;
    }

    fn remap(ctx: *anyopaque, memory: []u8, alignment: std.mem.Alignment, new_len: usize, ret_addr: usize) ?[*]u8 {
        const self: *CountingAllocator = @ptrCast(@alignCast(ctx));
        const ptr = self.backing.rawRemap(memory, alignment, new_len, ret_addr) orelse return null;
        self.live_bytes = self.live_bytes - memory.len + new_len;
        self.peak_bytes = @max(self.peak_bytes, self.live_bytes);
        return ptr;
    }

    fn free(ctx: *anyopaque, memory: []u8, alignment: std.mem.Alignment, ret_addr: usize) void {
        const self: *CountingAllocator = @ptrCast(@alignCast(ctx));
        self.live_bytes -= memory.len;
        self.live_allocs -= 1;
        self.backing.rawFree(memory, alignment, ret_addr);
    }
};

test "kv: state memory footprint is budgeted" {
    // Bench-shaped state per connection: 25 value keys, 1 counter,
    // 1 set with 10 members x ~1 tag. Budget is bytes per
    // connection of state; regression here is RSS at 200k conns.
    var counting = CountingAllocator{ .backing = std.heap.page_allocator };
    const alloc = counting.allocator();
    var store = Store.init(alloc, "node-a", null, null);
    defer store.deinit();

    const conns = 1000;
    var key_buf: [64]u8 = undefined;
    var val_buf: [64]u8 = undefined;
    for (0..conns) |conn| {
        for (0..25) |i| {
            const key = try std.fmt.bufPrint(&key_buf, "k{d}:{d}", .{ conn, i });
            const val = try std.fmt.bufPrint(&val_buf, "v{d}", .{i});
            try store.set(key, val);
        }
        const cnt = try std.fmt.bufPrint(&key_buf, "cnt{d}", .{conn});
        _ = try store.incr(cnt);
        const set_key = try std.fmt.bufPrint(&key_buf, "s{d}", .{conn});
        for (0..10) |m| {
            const member = try std.fmt.bufPrint(&val_buf, "m{d}", .{m});
            var tag_buf: [128]u8 = undefined;
            _ = try store.addSetFast(set_key, member, &tag_buf);
        }
    }
    const per_conn = counting.live_bytes / conns;
    std.debug.print(
        "footprint: {d} live bytes, {d} allocs, {d} B/conn state\n",
        .{ counting.live_bytes, counting.live_allocs, per_conn },
    );
    // Measured 2026-12-11 after compact CRDTs; budget leaves ~15%
    // headroom so growth is a deliberate, reviewed change.
    try testing.expect(per_conn <= 2600);
}
