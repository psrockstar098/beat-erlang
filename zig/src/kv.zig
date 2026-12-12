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
//! `Wyhash(key) % shards.len` (same hash the shard maps use), so every operation on one key
//! serializes on exactly one shard (per-key order is preserved) while
//! different keys proceed in parallel. One shard is the original
//! single-core store, byte for byte in behavior; N shards back the
//! multi-core reactor mode, where every command executes directly
//! on the connection's reactor under the key's shard mutex (pass 5;
//! see event_loop.zig for the FIFO/WAL-order argument). WAL, LSM,
//! and the replication callback are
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

/// Adapted hash-map context carrying a precomputed key hash, so a
/// probe-then-insert sequence hashes the key exactly once instead
/// of once per map operation. The hash MUST match
/// std.hash_map.StringContext (Wyhash, seed 0) or entries inserted
/// through this context would be invisible to plain lookups.
const PrehashedKey = struct {
    hash_value: u64,

    pub fn hash(self: @This(), key: []const u8) u64 {
        _ = key;
        return self.hash_value;
    }

    pub fn eql(self: @This(), a: []const u8, b: []const u8) bool {
        _ = self;
        return std.mem.eql(u8, a, b);
    }

    fn of(key: []const u8) PrehashedKey {
        return .{ .hash_value = std.hash.Wyhash.hash(0, key) };
    }
};

/// A map insertion with every fallible step already done: capacity
/// reserved and the key duplicated (or the existing entry found).
/// `commit` is infallible, which is what lets mutations append to
/// the WAL between prepare and commit without risking a WAL record
/// whose in-memory apply then fails on OOM (or the reverse).
/// Caller must hold whatever lock protects the map from prepare
/// through commit, and must call exactly one of commit/discard.
fn PreparedSlot(comptime V: type) type {
    return struct {
        existing: ?*V = null,
        owned_key: ?[]u8 = null,
        ctx: PrehashedKey,

        fn commit(
            self: *@This(),
            map: *std.StringHashMap(V),
            init_value: V,
        ) *V {
            if (self.existing) |entry| return entry;
            const owned_key = self.owned_key.?;
            self.owned_key = null;
            const gop = map.getOrPutAssumeCapacityAdapted(owned_key, self.ctx);
            std.debug.assert(!gop.found_existing);
            gop.key_ptr.* = owned_key;
            gop.value_ptr.* = init_value;
            return gop.value_ptr;
        }

        fn discard(self: *@This(), allocator: std.mem.Allocator) void {
            if (self.owned_key) |owned_key| allocator.free(owned_key);
            self.owned_key = null;
        }
    };
}

fn prepareSlot(
    comptime V: type,
    map: *std.StringHashMap(V),
    allocator: std.mem.Allocator,
    key: []const u8,
) !PreparedSlot(V) {
    return prepareSlotHash(V, map, allocator, key, Store.keyHash(key));
}

fn prepareSlotHash(
    comptime V: type,
    map: *std.StringHashMap(V),
    allocator: std.mem.Allocator,
    key: []const u8,
    hash: u64,
) !PreparedSlot(V) {
    const ctx = PrehashedKey{ .hash_value = hash };
    if (map.getPtrAdapted(key, ctx)) |existing| {
        return .{ .existing = existing, .ctx = ctx };
    }
    try map.ensureUnusedCapacity(1);
    return .{
        .owned_key = try allocator.dupe(u8, key),
        .ctx = ctx,
    };
}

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
    var slot = try prepareSlot(V, map, allocator, key);
    return slot.commit(map, init_value);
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
                e.value_ptr.deinit(allocator);
            }
            self.counters.deinit();
            var sit = self.sets.iterator();
            while (sit.next()) |e| {
                allocator.free(e.key_ptr.*);
                e.value_ptr.deinit(allocator);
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
    /// The one in-memory key hash: Wyhash seed 0, identical to
    /// std.hash_map.StringContext, so the value computed for
    /// shard routing is reused for every map probe on the command
    /// path (pass 5 single-hash). WAL record checksums keep
    /// simd.hashBytes — that is on-disk format, unchanged.
    pub fn keyHash(key: []const u8) u64 {
        return std.hash.Wyhash.hash(0, key);
    }

    pub fn ownerIndexHash(self: *const Store, hash: u64) usize {
        if (self.shards.len == 1) return 0;
        return @intCast(hash % @as(u64, @intCast(self.shards.len)));
    }

    pub fn ownerIndex(self: *const Store, key: []const u8) usize {
        return self.ownerIndexHash(keyHash(key));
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
        /// Wyhash of key (Store.keyHash), computed once here when
        /// the command will actually execute against a shard;
        /// routing and all map probes reuse it.
        key_hash: u64 = 0,
        /// True when the argument count matches the command's arity
        /// (QUIT/CRASH accept any count, as executeParsed always
        /// has). Routing code should check this before paying a
        /// cross-core hop for a command that will only error.
        args_valid: bool = false,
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
        const argc = parsed.count - 1;
        parsed.args_valid = switch (parsed.kind) {
            .set, .addset, .hasset => argc == 2,
            .get, .del, .incr => argc == 1,
            .ping => argc == 0,
            .quit, .crash => true,
            .unknown, .empty, .too_many => false,
        };
        if (parsed.args_valid) {
            if (parsed.key) |key| parsed.key_hash = keyHash(key);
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

    /// A value-map put with all allocation done up front (slot
    /// reserved, key and value duplicated). Commit cannot fail, so
    /// callers can WAL-append between prepare and commit and never
    /// diverge WAL from memory on OOM. Exactly one of
    /// commit must be called under the shard mutex; discard is
    /// errdefer-safe before and after commit.
    const PreparedValuePut = struct {
        slot: PreparedSlot(SmallValue),
        value: SmallValue,
        committed: bool = false,

        fn commit(self: *@This(), allocator: std.mem.Allocator, shard: *Shard) void {
            self.committed = true;
            if (self.slot.existing) |existing| {
                // The prepared value already copied the source
                // bytes, so freeing the old value cannot alias.
                existing.deinit(allocator);
                existing.* = self.value;
            } else {
                _ = self.slot.commit(&shard.values, self.value);
            }
        }

        /// Safe to call via errdefer after commit: a no-op then,
        /// since ownership moved into the map.
        fn discard(self: *@This(), allocator: std.mem.Allocator) void {
            if (self.committed) return;
            self.slot.discard(allocator);
            self.value.deinit(allocator);
        }
    };

    fn prepareValuePutLocked(
        self: *Store,
        shard: *Shard,
        key: []const u8,
        hash: u64,
        value: []const u8,
    ) !PreparedValuePut {
        var slot = try prepareSlotHash(SmallValue, &shard.values, self.allocator, key, hash);
        errdefer slot.discard(self.allocator);
        return .{
            .slot = slot,
            .value = try SmallValue.init(self.allocator, value),
        };
    }

    fn putValueLocked(self: *Store, shard: *Shard, key: []const u8, value: []const u8) !void {
        var prepared = try self.prepareValuePutLocked(shard, key, keyHash(key), value);
        prepared.commit(self.allocator, shard);
    }

    /// An OR-Set add with all allocation done up front: map slot,
    /// pair-list capacity, and both InlineStrs. Commit is
    /// infallible (appendAssumeCapacity), for the same
    /// WAL-between-prepare-and-commit reason as PreparedValuePut.
    /// `pair` is null when the (member, tag) add already exists, so
    /// re-applying a record stays idempotent. This reaches into
    /// OrSet's public fields instead of calling OrSet.add, whose
    /// allocations cannot be pre-reserved from outside crdt.zig.
    const PreparedSetAdd = struct {
        slot: PreparedSlot(crdt.OrSet),
        new_set: crdt.OrSet,
        pair: ?crdt.OrSet.Pair,
        committed: bool = false,

        fn commit(self: *@This(), shard: *Shard) void {
            self.committed = true;
            const set_ptr = self.slot.commit(&shard.sets, self.new_set);
            if (self.pair) |pair| set_ptr.adds.appendAssumeCapacity(pair);
        }

        fn discard(self: *@This(), allocator: std.mem.Allocator) void {
            if (self.committed) return;
            self.slot.discard(allocator);
            self.new_set.deinit(allocator);
            if (self.pair) |*pair| {
                pair.member.deinit(allocator);
                pair.tag.deinit(allocator);
            }
        }
    };

    fn prepareSetAddLocked(
        self: *Store,
        shard: *Shard,
        key: []const u8,
        hash: u64,
        member: []const u8,
        tag: []const u8,
    ) !PreparedSetAdd {
        var slot = try prepareSlotHash(crdt.OrSet, &shard.sets, self.allocator, key, hash);
        errdefer slot.discard(self.allocator);
        var new_set = crdt.OrSet.init();
        errdefer new_set.deinit(self.allocator);
        if (slot.existing) |set_ptr| {
            for (set_ptr.adds.items) |*pair| {
                if (pair.member.eql(member) and pair.tag.eql(tag)) {
                    return .{ .slot = slot, .new_set = new_set, .pair = null };
                }
            }
            try set_ptr.adds.ensureUnusedCapacity(self.allocator, 1);
        } else {
            try new_set.adds.ensureUnusedCapacity(self.allocator, 1);
        }
        var pair = crdt.OrSet.Pair{
            .member = try crdt.InlineStr.init(self.allocator, member),
            .tag = undefined,
        };
        errdefer pair.member.deinit(self.allocator);
        pair.tag = try crdt.InlineStr.init(self.allocator, tag);
        return .{ .slot = slot, .new_set = new_set, .pair = pair };
    }

    fn removeValueLocked(self: *Store, shard: *Shard, key: []const u8) void {
        if (shard.values.fetchRemove(key)) |kv| {
            self.allocator.free(kv.key);
            var value = kv.value;
            value.deinit(self.allocator);
        }
    }

    fn removeCounterLocked(self: *Store, shard: *Shard, key: []const u8, hash: u64) void {
        // Guard: most workloads have no counters; skip the hash
        // lookup on every SET/DEL when the map is empty.
        if (shard.counters.count() == 0) return;
        if (shard.counters.fetchRemoveAdapted(key, PrehashedKey{ .hash_value = hash })) |kv| {
            self.allocator.free(kv.key);
            var c = kv.value;
            c.deinit(self.allocator);
        }
    }

    fn removeSetLocked(self: *Store, shard: *Shard, key: []const u8, hash: u64) void {
        if (shard.sets.count() == 0) return;
        if (shard.sets.fetchRemoveAdapted(key, PrehashedKey{ .hash_value = hash })) |kv| {
            self.allocator.free(kv.key);
            var s = kv.value;
            s.deinit(self.allocator);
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
        return self.setShard(self.shardFor(key), key, keyHash(key), value);
    }

    /// set() against a known shard (reactor already hashed the key
    /// for routing; hashing again here would be pure waste).
    pub fn setShard(self: *Store, shard: *Shard, key: []const u8, hash: u64, value: []const u8) !void {
        var repl_buf: [max_token_len * 2 + 8]u8 = undefined;
        var repl_len: usize = 0;
        {
            shard.mutex.lock();
            defer shard.mutex.unlock();
            // Everything fallible (allocation, payload formatting)
            // happens before the WAL append; commit after it cannot
            // fail, so WAL and memory never diverge on OOM.
            var prepared = try self.prepareValuePutLocked(shard, key, hash, value);
            errdefer prepared.discard(self.allocator);
            // Formatting the replication payload when no peer is
            // configured is pure waste on every mutation.
            if (self.replicate_fn != null) {
                const payload = try std.fmt.bufPrint(&repl_buf, "SET {s} {s}", .{ key, value });
                repl_len = payload.len;
            }
            if (self.wal) |w| try w.appendSet(key, value);
            prepared.commit(self.allocator, shard);
            self.removeCounterLocked(shard, key, hash); // SET wins over a previous counter
            if (self.lsm) |l| try l.put(key, value);
        }
        if (repl_len > 0) self.replicate(repl_buf[0..repl_len]);
    }

    /// Returns true when a key was actually deleted.
    pub fn del(self: *Store, key: []const u8) !bool {
        return self.delShard(self.shardFor(key), key, keyHash(key));
    }

    pub fn delShard(self: *Store, shard: *Shard, key: []const u8, hash: u64) !bool {
        var repl_buf: [max_token_len + 8]u8 = undefined;
        var repl_len: usize = 0;
        var deleted = false;
        {
            shard.mutex.lock();
            defer shard.mutex.unlock();
            // One entry lookup for values; counters/sets only consulted
            // when non-empty. Removal is by pointer, no second hash.
            const entry = shard.values.getEntryAdapted(key, PrehashedKey{ .hash_value = hash });
            const in_counters = shard.counters.count() > 0 and shard.counters.containsAdapted(key, PrehashedKey{ .hash_value = hash });
            const in_sets = shard.sets.count() > 0 and shard.sets.containsAdapted(key, PrehashedKey{ .hash_value = hash });
            if (entry == null and !in_counters and !in_sets) return false;
            // Removal below is infallible; format the replication
            // payload before the WAL append so a formatting failure
            // cannot leave WAL ahead of memory either.
            if (self.replicate_fn != null) {
                const payload = try std.fmt.bufPrint(&repl_buf, "DEL {s}", .{key});
                repl_len = payload.len;
            }
            if (self.wal) |w| try w.appendDel(key);
            if (entry) |e| {
                const owned_key = e.key_ptr.*;
                var value = e.value_ptr.*;
                _ = shard.values.removeByPtr(e.key_ptr);
                self.allocator.free(owned_key);
                value.deinit(self.allocator);
            }
            if (in_counters) self.removeCounterLocked(shard, key, hash);
            if (in_sets) self.removeSetLocked(shard, key, hash);
            if (self.lsm) |l| try l.delete(key);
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
        return self.incrShard(self.shardFor(key), key, keyHash(key), node, delta);
    }

    pub fn incrShard(self: *Store, shard: *Shard, key: []const u8, hash: u64, node: []const u8, delta: i64) !i64 {
        // Sized for max key + max node id + i64 text; the old
        // max_token_len + 64 overflowed on exactly that valid input.
        var repl_buf: [max_token_len + 128]u8 = undefined;
        var repl_len: usize = 0;
        var total: i64 = 0;
        {
            shard.mutex.lock();
            defer shard.mutex.unlock();
            const is_local = std.mem.eql(u8, node, self.node_id);
            var slot = try prepareSlotHash(crdt.GCounter, &shard.counters, self.allocator, key, hash);
            const created_counter = slot.existing == null;
            const counter = slot.commit(&shard.counters, crdt.GCounter.init());
            // Any failure before the WAL append must leave memory
            // as it was: a counter this call created is removed
            // again. (A zero-valued entry pre-created below inside
            // a pre-existing counter is left behind on failure; it
            // changes no total and max-merges as a no-op.)
            errdefer if (created_counter) self.removeCounterLocked(shard, key, hash);
            // Pre-create the node's entry at its current value so
            // the increment after the WAL append allocates nothing.
            // Saturating (crdt.addClamped): an entry at maxInt
            // must not overflow-panic/wrap, and the predicted
            // total must match increment()'s actual result.
            const current_entry = counter.getEntry(node);
            const node_value = crdt.addClamped(current_entry, delta);
            try counter.setEntry(self.allocator, node, current_entry);
            total = crdt.addClamped(counter.total(), @as(i128, node_value) - current_entry);
            // Mirror into the plain value map so GET works; prepare
            // it now, commit it after the WAL append.
            var num_buf: [32]u8 = undefined;
            const num = wal_mod.Wal.formatI64(&num_buf, total);
            var mirror = try self.prepareValuePutLocked(shard, key, hash, num);
            errdefer mirror.discard(self.allocator);
            if (is_local and self.replicate_fn != null) {
                const payload = try std.fmt.bufPrint(&repl_buf, "INCR {s} {s} {d}", .{ key, node, node_value });
                repl_len = payload.len;
            }
            // WAL + replication carry the ABSOLUTE per-node value so a
            // replayed or duplicated record merges idempotently (max).
            if (is_local) {
                if (self.wal) |w| try w.appendIncr(key, node, node_value);
            }
            // Entry exists: increment is now pure arithmetic.
            _ = counter.increment(self.allocator, node, delta) catch unreachable;
            std.debug.assert(counter.total() == total);
            mirror.commit(self.allocator, shard);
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
        return self.addSetFastShard(self.shardFor(key), key, keyHash(key), member, tag_buf);
    }

    pub fn addSetFastShard(
        self: *Store,
        shard: *Shard,
        key: []const u8,
        hash: u64,
        member: []const u8,
        tag_buf: []u8,
    ) ![]const u8 {
        // Tag is "<node_id>:<seq>"; a long --node would overflow the
        // caller's stack buffer (panic in @memcpy / formatI64).
        if (self.node_id.len + 1 + 20 > tag_buf.len)
            return error.NodeIdTooLong;
        // Sized for max key + max member + max tag (64-byte node id
        // + ':' + 20-digit seq): 606 bytes. The old
        // max_token_len * 2 + 64 = 576 overflowed on that valid
        // input, after the WAL append and the in-memory add.
        var repl_buf: [max_token_len * 2 + 128]u8 = undefined;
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
            // All allocation + formatting before the WAL append;
            // commit after it cannot fail.
            var prepared = try self.prepareSetAddLocked(shard, key, hash, member, tag);
            errdefer prepared.discard(self.allocator);
            if (self.replicate_fn != null) {
                const payload = try std.fmt.bufPrint(&repl_buf, "ADDSET {s} {s} {s}", .{ key, member, tag });
                repl_len = payload.len;
            }
            if (self.wal) |w| try w.appendAddSet(key, member, tag);
            prepared.commit(shard);
        }
        if (repl_len > 0) self.replicate(repl_buf[0..repl_len]);
        return tag;
    }

    pub fn hasSet(self: *Store, key: []const u8, member: []const u8) bool {
        return self.hasSetShard(self.shardFor(key), key, keyHash(key), member);
    }

    pub fn hasSetShard(self: *Store, shard: *Shard, key: []const u8, hash: u64, member: []const u8) bool {
        _ = self;
        shard.mutex.lock();
        defer shard.mutex.unlock();
        const s = shard.sets.getAdapted(key, PrehashedKey{ .hash_value = hash }) orelse return false;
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
        return self.getIntoShard(self.shardFor(key), key, keyHash(key), out);
    }

    pub fn getIntoShard(
        self: *Store,
        shard: *Shard,
        key: []const u8,
        hash: u64,
        out: *std.ArrayList(u8),
    ) !void {
        shard.mutex.lock();
        defer shard.mutex.unlock();
        if (shard.values.getPtrAdapted(key, PrehashedKey{ .hash_value = hash })) |v| {
            const value = v.slice();
            // One capacity reservation for the whole reply, then
            // infallible appends (was append + appendSlice, each
            // with its own capacity check).
            try out.ensureUnusedCapacity(self.allocator, 1 + value.len);
            out.appendAssumeCapacity('$');
            out.appendSliceAssumeCapacity(value);
        } else {
            try out.ensureUnusedCapacity(self.allocator, 3);
            out.appendSliceAssumeCapacity("$-1");
        }
    }

    /// Copy the value for `key` into caller-owned `out` with zero
    /// allocation. Returns the full value length, which may exceed
    /// `out.len` (only `out.len` bytes were copied; truncation is
    /// detectable by comparing), or null when the key is missing.
    pub fn getIntoSlice(self: *Store, key: []const u8, out: []u8) ?usize {
        const shard = self.shardFor(key);
        shard.mutex.lock();
        defer shard.mutex.unlock();
        const v = shard.values.getPtr(key) orelse return null;
        const value = v.slice();
        const n = @min(out.len, value.len);
        @memcpy(out[0..n], value[0..n]);
        return value.len;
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

    /// Direct state apply without WAL or replication (snapshot
    /// load). Taking key/value as slices avoids re-serializing a
    /// payload into a fixed buffer, which overflowed on max-size
    /// key+member+tag records and aborted startup.
    pub fn putValueDirect(self: *Store, key: []const u8, value: []const u8) !void {
        const shard = self.shardFor(key);
        shard.mutex.lock();
        defer shard.mutex.unlock();
        try self.putValueLocked(shard, key, value);
        self.removeCounterLocked(shard, key, keyHash(key));
    }

    /// Direct OR-Set add without WAL or replication (snapshot
    /// load); idempotent for an already-present (member, tag).
    pub fn addSetDirect(self: *Store, key: []const u8, member: []const u8, tag: []const u8) !void {
        const shard = self.shardFor(key);
        shard.mutex.lock();
        defer shard.mutex.unlock();
        var prepared = try self.prepareSetAddLocked(shard, key, keyHash(key), member, tag);
        prepared.commit(shard);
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
            crdt.GCounter.init(),
        );
        // Predicted post-merge total, so the mirror put is prepared
        // (all allocation done) before the merge mutates anything.
        var new_total = counter.total();
        var i: usize = 0;
        while (src.entryAt(i)) |entry| : (i += 1) {
            const current = counter.getEntry(entry.node);
            if (entry.value > current)
                new_total = crdt.addClamped(new_total, @as(i128, entry.value) - current);
        }
        var num_buf: [32]u8 = undefined;
        const num = wal_mod.Wal.formatI64(&num_buf, new_total);
        var mirror = try self.prepareValuePutLocked(shard, key, keyHash(key), num);
        errdefer mirror.discard(self.allocator);
        try counter.merge(self.allocator, src);
        std.debug.assert(counter.total() == new_total);
        mirror.commit(self.allocator, shard);
    }

    /// Remove a member's tags on the owning shard (snapshot
    /// tombstone rebuild).
    pub fn removeSetMember(self: *Store, key: []const u8, member: []const u8) !void {
        const shard = self.shardFor(key);
        shard.mutex.lock();
        defer shard.mutex.unlock();
        if (shard.sets.getPtr(key)) |set_ptr| {
            const removed = try set_ptr.remove(self.allocator, member);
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
            crdt.OrSet.init(),
        );
        try set_ptr.removeTag(self.allocator, member, tag);
    }

    // -- apply a WAL / replication payload without re-logging --------------

    /// The key a WAL/replication payload operates on (second
    /// token of every form), or null when malformed.
    fn payloadKey(payload: []const u8) ?[]const u8 {
        var it = std.mem.splitScalar(u8, payload, ' ');
        _ = it.next() orelse return null;
        return it.next();
    }

    /// Apply one WAL record payload (`SET k v`, `DEL k`, `INCR k node d`,
    /// `ADDSET k member tag`). Used by WAL replay and gossip replication.
    /// Does not re-log to the WAL and does not re-replicate.
    pub fn applyPayload(self: *Store, payload: []const u8) !void {
        const key_peek = payloadKey(payload) orelse return;
        const shard = self.shardFor(key_peek);
        shard.mutex.lock();
        defer shard.mutex.unlock();
        try self.applyPayloadLocked(shard, payload);
    }

    /// applyPayload with the owning shard's mutex already held.
    fn applyPayloadLocked(self: *Store, shard: *Shard, payload: []const u8) !void {
        var it = std.mem.splitScalar(u8, payload, ' ');
        const op = it.next() orelse return;
        if (std.mem.eql(u8, op, "SET")) {
            const key = it.next() orelse return;
            const value = it.next() orelse return;
            try self.putValueLocked(shard, key, value);
            self.removeCounterLocked(shard, key, keyHash(key));
            if (self.lsm) |l| try l.put(key, value);
        } else if (std.mem.eql(u8, op, "DEL")) {
            const key = it.next() orelse return;
            self.removeValueLocked(shard, key);
            self.removeCounterLocked(shard, key, keyHash(key));
            self.removeSetLocked(shard, key, keyHash(key));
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
                crdt.GCounter.init(),
            );
            // Pre-create the entry and prepare the mirror before
            // mutating, so an OOM cannot leave the counter ahead
            // of its value-map mirror.
            const current = counter.getEntry(node);
            try counter.setEntry(self.allocator, node, current);
            const new_total = crdt.addClamped(
                counter.total(),
                @max(@as(i128, 0), @as(i128, value) - current),
            );
            var num_buf: [32]u8 = undefined;
            const num = wal_mod.Wal.formatI64(&num_buf, new_total);
            var mirror = try self.prepareValuePutLocked(shard, key, keyHash(key), num);
            errdefer mirror.discard(self.allocator);
            counter.setEntry(self.allocator, node, value) catch unreachable;
            mirror.commit(self.allocator, shard);
        } else if (std.mem.eql(u8, op, "ADDSET")) {
            const key = it.next() orelse return;
            const member = it.next() orelse return;
            const tag = it.next() orelse return;
            var prepared = try self.prepareSetAddLocked(shard, key, keyHash(key), member, tag);
            prepared.commit(shard);
        }
    }

    /// Validate a replicated payload BEFORE it is WAL-logged or
    /// applied. Exactly the four forms a peer can legitimately
    /// send, single-space separated (as every producer formats
    /// them), every token a validToken (printable ASCII, no
    /// control/newline, <= 256 bytes), arity exact per verb:
    ///   SET <key> <value>            DEL <key>
    ///   INCR <key> <node> <absolute> ADDSET <key> <member> <tag>
    /// INCR's node is a node id (<= 64 bytes, as --node enforces)
    /// and its absolute value must be a non-negative i64.
    /// Anything else is rejected and never reaches the WAL: the
    /// old path logged malformed payloads verbatim, so one bad
    /// datagram permanently poisoned replay and could smuggle
    /// control bytes / oversized tokens into durable state.
    pub fn validateReplicatedPayload(payload: []const u8) bool {
        // Longest legitimate form is ADDSET with three max tokens.
        if (payload.len == 0 or payload.len > 1024) return false;
        var tokens: [4][]const u8 = undefined;
        var count: usize = 0;
        var it = std.mem.splitScalar(u8, payload, ' ');
        while (it.next()) |tok| {
            // Empty token = leading/trailing/double space.
            if (tok.len == 0 or count == tokens.len) return false;
            if (!validToken(tok)) return false;
            tokens[count] = tok;
            count += 1;
        }
        const verb = tokens[0];
        if (std.mem.eql(u8, verb, "SET")) return count == 3;
        if (std.mem.eql(u8, verb, "DEL")) return count == 2;
        if (std.mem.eql(u8, verb, "ADDSET")) return count == 4;
        if (std.mem.eql(u8, verb, "INCR")) {
            if (count != 4 or tokens[2].len > 64) return false;
            const value = std.fmt.parseInt(i64, tokens[3], 10) catch return false;
            return value >= 0;
        }
        return false;
    }

    /// Apply an op received from a peer: validate, WAL-log it
    /// first (so a replicated write is durable here too), then
    /// apply it. Never re-replicates. Malformed payloads return
    /// error.InvalidReplicatedPayload without touching the WAL
    /// or the store.
    ///
    /// The shard mutex is held across BOTH the WAL append and the
    /// in-memory apply, exactly as local mutations hold it across
    /// append+commit. That is the ordering barrier that makes
    /// WAL order equal apply order per key: a gossip append can
    /// never overtake a same-key local mutation in the WAL while
    /// applying after it in memory (the old append-then-lock order
    /// allowed precisely that, so crash replay could diverge from
    /// live state). The flush runs after unlocking; the record's
    /// position in the WAL stream is already fixed by then.
    pub fn applyReplicated(self: *Store, payload: []const u8) !void {
        if (!validateReplicatedPayload(payload))
            return error.InvalidReplicatedPayload;
        const key_peek = payloadKey(payload).?;
        const shard = self.shardFor(key_peek);
        {
            shard.mutex.lock();
            defer shard.mutex.unlock();
            if (self.wal) |w| try w.append(payload);
            try self.applyPayloadLocked(shard, payload);
        }
        if (self.wal) |w| try w.flushForReplies();
    }

    // -- wire protocol ------------------------------------------------------

    /// Printable ASCII token, 1..256 bytes, no spaces/control.
    /// Public: the VM host imports enforce the same rule on guest
    /// slices that the wire protocol enforces on client tokens.
    pub fn validToken(tok: []const u8) bool {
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
        // On error the caller appends its own "-ERR ..." reply.
        // Roll back any partial reply appended here first, or the
        // wire gets e.g. "$val-ERR internal error" as one line.
        const saved_len = out.items.len;
        errdefer out.shrinkRetainingCapacity(saved_len);
        if (parsed.kind == .too_many) {
            try out.appendSlice(allocator, "-ERR too many arguments\n");
            return .replied;
        }
        if (parsed.kind == .empty) {
            try out.appendSlice(allocator, "-ERR empty command\n");
            return .replied;
        }
        const args = parsed.tokens[1..parsed.count];
        // Arg-count check before hashing/routing work: a malformed
        // command errors out below without touching a shard. (The
        // cross-core routing decision itself lives in
        // event_loop.zig; it can consult parsed.args_valid the
        // same way before dispatching remotely.)
        const shard: ?*Shard = if (parsed.args_valid)
            if (parsed.key) |key|
                if (shard_hint) |hint| &self.shards[hint] else self.shardFor(key)
            else
                null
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
                try self.setShard(shard.?, args[0], parsed.key_hash, args[1]);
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
                try self.getIntoShard(shard.?, args[0], parsed.key_hash, out);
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
                const deleted = try self.delShard(shard.?, args[0], parsed.key_hash);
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
                const total = try self.incrShard(shard.?, args[0], parsed.key_hash, self.node_id, 1);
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
                _ = try self.addSetFastShard(shard.?, args[0], parsed.key_hash, args[1], &tag_buf);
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
                const present = self.hasSetShard(shard.?, args[0], parsed.key_hash, args[1]);
                try out.appendSlice(allocator, if (present) ":1\n" else ":0\n");
                return .replied;
            },
            .unknown, .empty, .too_many => {},
        }

        // Never reflect raw client bytes: echo the command only
        // when it is a short printable token, else a generic
        // error (binary/control input must not come back on the
        // wire or into logs that capture replies).
        const cmd = parsed.tokens[0];
        if (cmd.len <= 64 and validToken(cmd)) {
            try out.appendSlice(allocator, "-ERR unknown command '");
            try out.appendSlice(allocator, cmd);
            try out.appendSlice(allocator, "'\n");
        } else {
            try out.appendSlice(allocator, "-ERR unknown command\n");
        }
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

test "kv: replicated payload validation rejects malformed before WAL" {
    const alloc = testing.allocator;
    // Valid forms.
    for ([_][]const u8{
        "SET k v",
        "DEL k",
        "INCR k node-a 0",
        "INCR k node-a 9223372036854775807",
        "ADDSET k m node-a:1",
    }) |payload| try testing.expect(Store.validateReplicatedPayload(payload));
    // Malformed: wrong arity, unknown verb, control/newline bytes,
    // double/leading/trailing space, negative/overflowing counter,
    // oversized node id.
    for ([_][]const u8{
        "",
        "SET k",
        "SET k v extra",
        "DEL",
        "DEL k extra",
        "INCR k node-a",
        "INCR k node-a -1",
        "INCR k node-a 9223372036854775808",
        "INCR k node-a 1x",
        "ADDSET k m",
        "BOGUS k v",
        "SET k v\nDEL k",
        "SET k bad\x01value",
        "SET  k v",
        " SET k v",
        "SET k v ",
        "INCR k nnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnn 1",
    }) |payload| try testing.expect(!Store.validateReplicatedPayload(payload));

    // Rejected payloads are neither applied nor WAL-logged.
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const wal_path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/wal.log", .{tmp.sub_path});
    defer alloc.free(wal_path);
    {
        var w = try wal_mod.Wal.open(alloc, wal_path);
        defer w.close();
        var store = Store.init(alloc, "node-a", &w, null);
        defer store.deinit();
        try testing.expectError(
            error.InvalidReplicatedPayload,
            store.applyReplicated("SET evil v\nDEL k"),
        );
        try testing.expectError(
            error.InvalidReplicatedPayload,
            store.applyReplicated("INCR ctr node-b -5"),
        );
        try store.applyReplicated("SET good yes");
        // Counter saturation through replication: no panic/wrap.
        try store.applyReplicated("INCR ctr node-b 9223372036854775807");
        try store.applyReplicated("INCR ctr node-c 9223372036854775807");
        const ctr = try store.get("ctr", alloc);
        defer if (ctr) |c| alloc.free(c);
        try testing.expectEqualStrings("9223372036854775807", ctr.?);
        // Local INCR on a saturated counter stays at the ceiling.
        try testing.expectEqual(
            std.math.maxInt(i64),
            try store.incr("ctr"),
        );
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
    const res = try wal_mod.Wal.replay(alloc, wal_path, Ctx.apply, &ctx);
    // Only the valid ops were logged: three replicated + the
    // local INCR. The two rejected payloads never reached the WAL.
    try testing.expectEqual(@as(usize, 4), res.applied);
    try testing.expect(!res.truncated_tail);
}

test "kv: unknown command echo never reflects raw binary" {
    const alloc = testing.allocator;
    var store = Store.init(alloc, "node-a", null, null);
    defer store.deinit();
    const check = struct {
        fn call(s: *Store, line: []const u8, expected: []const u8) !void {
            const r = try s.execute(line, testing.allocator);
            defer testing.allocator.free(r);
            try testing.expectEqualStrings(expected, r);
        }
    }.call;
    try check(&store, "BOGUS x", "-ERR unknown command 'BOGUS'");
    try check(&store, "BAD\x01CMD x", "-ERR unknown command");
    try check(&store, "BAD\x7fCMD x", "-ERR unknown command");
    // Overlong printable command: generic, not echoed.
    try check(&store, "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA x", "-ERR unknown command");
}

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

test "kv: getIntoSlice copies, reports full length, null on miss" {
    const alloc = testing.allocator;
    var store = Store.init(alloc, "node-a", null, null);
    defer store.deinit();
    try store.set("k", "a-value-longer-than-fifteen-bytes");

    var big: [64]u8 = undefined;
    const full = store.getIntoSlice("k", &big).?;
    try testing.expectEqual(@as(usize, 33), full);
    try testing.expectEqualStrings("a-value-longer-than-fifteen-bytes", big[0..full]);

    // Truncation is detectable: return value exceeds out.len.
    var small: [4]u8 = undefined;
    try testing.expectEqual(@as(usize, 33), store.getIntoSlice("k", &small).?);
    try testing.expectEqualStrings("a-va", &small);

    try testing.expect(store.getIntoSlice("missing", &big) == null);
}

test "kv: parseCommand arg-count validity" {
    try testing.expect(Store.parseCommand("SET k v").args_valid);
    try testing.expect(!Store.parseCommand("SET k").args_valid);
    try testing.expect(!Store.parseCommand("GET k extra").args_valid);
    try testing.expect(Store.parseCommand("PING").args_valid);
    try testing.expect(!Store.parseCommand("PING x").args_valid);
    try testing.expect(!Store.parseCommand("BOGUS k").args_valid);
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
