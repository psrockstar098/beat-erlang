//! In-memory key/value store on top of WAL + snapshots (+ optional LSM).
//!
//! State:
//! * `values` — plain string keys/values (SET/GET/DEL), stored as
//!   SmallValue: values up to 15 bytes live inline in the map entry
//!   (no allocation, no extra cache miss on GET/SET), longer values
//!   heap-allocate exactly once.
//! * `counters` — G-Counter CRDTs (INCR). GET falls back to the
//!   counters map on a values miss and formats the total; the old
//!   decimal mirror entry in `values` cost a second map entry, key
//!   allocation and probe per counter (200k counters at bench
//!   scale) for no semantic gain. SET still wins over a counter
//!   (it removes the counter), DEL removes both.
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
//! with its own mutex and maps, decoupled from the reactor/worker
//! count: at least `default_shard_count` (256) shards always, so
//! multi-core reactors and multi-worker VM hosts never serialize
//! mixed writes on a handful of shard mutexes, and single-core
//! pays only ~32 KiB of empty shard headers. A key's owner shard
//! is the TOP bits of Wyhash(key) — deliberately not the low
//! bits: std.HashMap buckets on `hash & (capacity-1)`, so a
//! low-bit shard index would fix the low bits of every key in a
//! shard and cluster its map probes into a few starting buckets
//! (measured: 256 low-bit shards were slower than 2). Every
//! operation on one key serializes on exactly one shard (per-key
//! order is preserved) while different keys proceed in parallel;
//! every command executes directly on the connection's reactor
//! under the key's shard mutex (pass 5; see event_loop.zig for
//! the FIFO/WAL-order argument). WAL, LSM,
//! and the replication callback are
//! shared by all shards (WAL appends are striped inside wal.zig
//! by the top 2 hash bits — one shard group per stripe, so a
//! key's records stay in one stripe in apply order while
//! different shard groups append in parallel; RocksDB's C API
//! is thread-safe for put/delete).
//! Batch-locking a shard once per event-loop round was considered
//! and rejected: the uncontended futex mutex is already syscall-free,
//! and snapshot save holds a shard lock for its scan, so longer
//! batch holds would only stall snapshot/gossip for no gain.
//!
//! Map inserts are OOM-safe in one probe (PreparedSlot): the
//! insert slot is claimed and the key duplicated before the WAL
//! append, commit is infallible, and discard removes the claimed
//! slot so a failed allocation never leaves a ghost entry.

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

/// Map key: small-string-optimized (crdt.InlineStr, 16 B — the
/// same size as the []const u8 slice it replaces, so map entries
/// do not grow). Keys up to 15 bytes live inline in the entry:
/// no heap allocation per inserted key and no extra cache miss
/// chasing key bytes on probe compare. At bench scale (1M keys,
/// nearly all <= 15 B) the old per-key dupe cost ~16 MB of slab
/// allocations plus allocator work on every insert. Longer keys
/// heap-allocate exactly once, as before.
pub const Key = crdt.InlineStr;

pub const KeyContext = struct {
    pub fn hash(self: @This(), key: Key) u64 {
        _ = self;
        return std.hash.Wyhash.hash(0, key.slice());
    }

    pub fn eql(self: @This(), a: Key, b: Key) bool {
        _ = self;
        return std.mem.eql(u8, a.slice(), b.slice());
    }
};

pub fn KeyMap(comptime V: type) type {
    return std.HashMap(Key, V, KeyContext, std.hash_map.default_max_load_percentage);
}

/// Adapted hash-map context carrying a precomputed key hash, so a
/// probe-then-insert sequence hashes the key exactly once instead
/// of once per map operation. The hash MUST match KeyContext
/// (Wyhash, seed 0) or entries inserted through this context
/// would be invisible to plain lookups. The adapted key is the
/// borrowed wire slice; the stored key is the SSO Key.
const PrehashedKey = struct {
    hash_value: u64,

    pub fn hash(self: @This(), key: []const u8) u64 {
        _ = key;
        return self.hash_value;
    }

    pub fn eql(self: @This(), a: []const u8, b: Key) bool {
        _ = self;
        return std.mem.eql(u8, a, b.slice());
    }

    fn of(key: []const u8) PrehashedKey {
        return .{ .hash_value = std.hash.Wyhash.hash(0, key) };
    }
};

/// A map insertion with the fallible steps (growth, key SSO
/// init) already done, in ONE map probe: prepare runs
/// getOrPutAdapted, which either finds the existing entry or
/// claims the insert slot, then initializes the owned key. `commit` only writes the owned
/// key and init value into the claimed slot, so it is infallible —
/// that is what lets mutations append to the WAL between prepare
/// and commit without risking a WAL record whose in-memory apply
/// then fails on OOM (or the reverse). The claimed slot holds an
/// uninitialized key and value until commit (adapted insert
/// leaves both to the caller);
/// that state is invisible outside the shard mutex, which the
/// caller must hold from prepare through commit/discard, and no
/// other insert/remove on the SAME map may run in between (it
/// could rehash and invalidate the slot pointers). Every current
/// caller satisfies this: between prepare and commit they only
/// format payloads, append to the WAL, or touch other maps.
/// `discard` removes the claimed slot, restoring the map exactly
/// (the old probe-then-reprobe commit paid a second metadata scan
/// + key compare on every insert, the common case at bench scale
/// where most SET/INCR/ADDSET keys are new).
fn PreparedSlot(comptime V: type) type {
    return struct {
        existing: ?*V = null,
        key_ptr: *Key = undefined,
        value_ptr: *V = undefined,
        owned_key: ?Key = null,
        committed: bool = false,

        fn commit(self: *@This(), init_value: V) *V {
            self.committed = true;
            if (self.existing) |entry| return entry;
            self.key_ptr.* = self.owned_key.?;
            self.owned_key = null;
            self.value_ptr.* = init_value;
            return self.value_ptr;
        }

        fn discard(
            self: *@This(),
            map: *KeyMap(V),
            allocator: std.mem.Allocator,
        ) void {
            if (self.committed or self.existing != null) return;
            _ = map.removeByPtr(self.key_ptr);
            if (self.owned_key) |*owned_key| owned_key.deinit(allocator);
            self.owned_key = null;
            // A second discard must not remove whatever later
            // lands in this slot.
            self.existing = self.value_ptr;
        }
    };
}

fn prepareSlot(
    comptime V: type,
    map: *KeyMap(V),
    allocator: std.mem.Allocator,
    key: []const u8,
) !PreparedSlot(V) {
    return prepareSlotHash(V, map, allocator, key, Store.keyHash(key));
}

fn prepareSlotHash(
    comptime V: type,
    map: *KeyMap(V),
    allocator: std.mem.Allocator,
    key: []const u8,
    hash: u64,
) !PreparedSlot(V) {
    const ctx = PrehashedKey{ .hash_value = hash };
    const gop = try map.getOrPutAdapted(key, ctx);
    if (gop.found_existing) return .{ .existing = gop.value_ptr };
    const owned_key = Key.init(allocator, key) catch |err| {
        _ = map.removeByPtr(gop.key_ptr);
        return err;
    };
    return .{
        .key_ptr = gop.key_ptr,
        .value_ptr = gop.value_ptr,
        .owned_key = owned_key,
    };
}

/// OOM-safe get-or-insert for maps with owned string keys and a
/// value that can be initialized without allocating. Caller must
/// hold whatever lock protects the map.
pub fn getOrPutOwned(
    comptime V: type,
    map: *KeyMap(V),
    allocator: std.mem.Allocator,
    key: []const u8,
    init_value: V,
) !*V {
    return getOrPutOwnedHash(V, map, allocator, key, Store.keyHash(key), init_value);
}

fn getOrPutOwnedHash(
    comptime V: type,
    map: *KeyMap(V),
    allocator: std.mem.Allocator,
    key: []const u8,
    hash: u64,
    init_value: V,
) !*V {
    var slot = try prepareSlotHash(V, map, allocator, key, hash);
    return slot.commit(init_value);
}

pub const Store = struct {
    /// One key partition: own mutex, own maps. All operations on a
    /// key take exactly this shard's mutex.
    pub const Shard = struct {
        // align(64): shards sit in one array and different
        // reactors hammer different shards; the 64-byte alignment
        // (size rounds up to a multiple of it) keeps adjacent
        // shards off shared cachelines, so mutex/map-header
        // writes do not ping-pong between cores. No explicit tail
        // pad: alignment already provides it.
        mutex: sys.Mutex align(64) = .{},
        values: KeyMap(SmallValue),
        counters: KeyMap(crdt.GCounter),
        sets: KeyMap(crdt.OrSet),
        /// OR-Set tag sequence for keys owned by this shard. Tags
        /// only need uniqueness within one set, and a set lives
        /// entirely on its key's shard, so a per-shard plain
        /// counter under the shard mutex replaces the old global
        /// atomic fetchAdd every ADDSET contended on.
        tag_seq: u64 = 0,

        fn init(allocator: std.mem.Allocator) Shard {
            return .{
                .values = KeyMap(SmallValue).init(allocator),
                .counters = KeyMap(crdt.GCounter).init(allocator),
                .sets = KeyMap(crdt.OrSet).init(allocator),
            };
        }

        fn deinit(self: *Shard, allocator: std.mem.Allocator) void {
            var vit = self.values.iterator();
            while (vit.next()) |e| {
                e.key_ptr.deinit(allocator);
                e.value_ptr.deinit(allocator);
            }
            self.values.deinit();
            var cit = self.counters.iterator();
            while (cit.next()) |e| {
                e.key_ptr.deinit(allocator);
                e.value_ptr.deinit(allocator);
            }
            self.counters.deinit();
            var sit = self.sets.iterator();
            while (sit.next()) |e| {
                e.key_ptr.deinit(allocator);
                e.value_ptr.deinit(allocator);
            }
            self.sets.deinit();
        }
    };

    allocator: std.mem.Allocator,
    shards: []Shard,
    /// shards.len - 1 (shard count is always a power of two).
    shard_mask: u64,
    /// 64 - log2(shards.len): owner = top bits of the key hash.
    shard_shift: u6,
    wal: ?*wal_mod.Wal = null,
    lsm: ?*lsm_mod.Lsm = null,
    node_id: []const u8,
    replicate_fn: ?ReplicateFn = null,
    replicate_ctx: ?*anyopaque = null,
    /// Bumped by applyReplicated before a replicated record is
    /// WAL-appended/applied. Lets a single-reactor event loop
    /// skip its WAL flush barrier on read-only rounds without
    /// ever replying to a read that observed a replicated write
    /// whose record has not reached the kernel: if this changed
    /// since the loop last flushed, it flushes. Gossip-rate
    /// only; local mutations never touch it.
    external_wal_seq: std.atomic.Value(u64) = .init(0),

    /// Minimum shard count, independent of worker/reactor count.
    /// 256 shards x 128 B = 32 KiB of headers; empty shard maps
    /// allocate nothing. Snapshot save and gossip full-state scan
    /// every shard (lock/unlock each) — 256 uncontended locks on
    /// those rare paths is noise next to the scan itself.
    pub const default_shard_count: usize = 256;

    /// Default-sharded store (single-core and VM hosts included:
    /// mixed writes must not serialize on one shard mutex when
    /// several VM workers share this store).
    pub fn init(
        allocator: std.mem.Allocator,
        node_id: []const u8,
        wal: ?*wal_mod.Wal,
        lsm: ?*lsm_mod.Lsm,
    ) Store {
        return initShards(allocator, node_id, wal, lsm, default_shard_count) catch
            @panic("Store.init: out of memory allocating shards");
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
        // `shard_count` is a floor, not an exact count: round up
        // to a power of two and never below the default, so a
        // caller passing its worker count (the old wiring) still
        // gets decoupled sharding. Cap keeps a bogus count from
        // allocating unbounded headers.
        const wanted = @max(shard_count, default_shard_count);
        std.debug.assert(wanted <= 65536);
        const count = std.math.ceilPowerOfTwo(usize, wanted) catch
            return error.ShardCountTooLarge;
        const shards = try allocator.alloc(Shard, count);
        for (shards) |*shard| shard.* = Shard.init(allocator);
        return .{
            .allocator = allocator,
            .shards = shards,
            .shard_mask = @intCast(count - 1),
            .shard_shift = @intCast(@as(usize, 64) - std.math.log2_int(usize, count)),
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
        // Top bits, not `hash & mask`: the shard maps bucket on
        // the low bits (std.HashMap `hash & (capacity - 1)`), so
        // low-bit sharding would cluster every probe in a shard.
        // Wyhash's high bits are as well distributed as its low.
        return @intCast((hash >> self.shard_shift) & self.shard_mask);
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
        // First-byte dispatch + tail compares: one predictable
        // switch instead of a chain of mem.eql calls per command.
        parsed.kind = switch (cmd.len) {
            3 => switch (cmd[0]) {
                'S' => if (cmd[1] == 'E' and cmd[2] == 'T') .set else .unknown,
                'G' => if (cmd[1] == 'E' and cmd[2] == 'T') .get else .unknown,
                'D' => if (cmd[1] == 'E' and cmd[2] == 'L') .del else .unknown,
                else => .unknown,
            },
            4 => switch (cmd[0]) {
                'P' => if (std.mem.eql(u8, cmd[1..], "ING")) .ping else .unknown,
                'Q' => if (std.mem.eql(u8, cmd[1..], "UIT")) .quit else .unknown,
                'I' => if (std.mem.eql(u8, cmd[1..], "NCR")) .incr else .unknown,
                else => .unknown,
            },
            5 => if (std.mem.eql(u8, cmd, "CRASH")) .crash else .unknown,
            6 => switch (cmd[0]) {
                'A' => if (std.mem.eql(u8, cmd[1..], "DDSET")) .addset else .unknown,
                'H' => if (std.mem.eql(u8, cmd[1..], "ASSET")) .hasset else .unknown,
                else => .unknown,
            },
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

        fn commit(self: *@This(), allocator: std.mem.Allocator) void {
            self.committed = true;
            if (self.slot.existing) |existing| {
                // The prepared value already copied the source
                // bytes, so freeing the old value cannot alias.
                existing.deinit(allocator);
                existing.* = self.value;
            } else {
                _ = self.slot.commit(self.value);
            }
        }

        /// Safe to call via errdefer after commit: a no-op then,
        /// since ownership moved into the map.
        fn discard(self: *@This(), allocator: std.mem.Allocator, shard: *Shard) void {
            if (self.committed) return;
            self.slot.discard(&shard.values, allocator);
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
        errdefer slot.discard(&shard.values, self.allocator);
        return .{
            .slot = slot,
            .value = try SmallValue.init(self.allocator, value),
        };
    }

    fn putValueLocked(self: *Store, shard: *Shard, key: []const u8, hash: u64, value: []const u8) !void {
        var prepared = try self.prepareValuePutLocked(shard, key, hash, value);
        prepared.commit(self.allocator);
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

        fn commit(self: *@This()) void {
            self.committed = true;
            const set_ptr = self.slot.commit(self.new_set);
            if (self.pair) |pair| set_ptr.adds.appendAssumeCapacity(pair);
        }

        fn discard(self: *@This(), allocator: std.mem.Allocator, shard: *Shard) void {
            if (self.committed) return;
            self.slot.discard(&shard.sets, allocator);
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
        errdefer slot.discard(&shard.sets, self.allocator);
        var new_set = crdt.OrSet.init();
        errdefer new_set.deinit(self.allocator);
        if (slot.existing) |set_ptr| {
            for (set_ptr.adds.items) |*pair| {
                if (pair.tag.eql(tag) and pair.member.eql(member)) {
                    return .{ .slot = slot, .new_set = new_set, .pair = null };
                }
            }
            try set_ptr.ensureOneMoreAdd(self.allocator);
        } else {
            try new_set.ensureOneMoreAdd(self.allocator);
        }
        var pair = crdt.OrSet.Pair{
            .member = try crdt.InlineStr.init(self.allocator, member),
            .tag = undefined,
        };
        errdefer pair.member.deinit(self.allocator);
        pair.tag = try crdt.InlineStr.init(self.allocator, tag);
        return .{ .slot = slot, .new_set = new_set, .pair = pair };
    }

    fn removeValueLocked(self: *Store, shard: *Shard, key: []const u8, hash: u64) void {
        if (shard.values.fetchRemoveAdapted(key, PrehashedKey{ .hash_value = hash })) |kv| {
            var owned_key = kv.key;
            owned_key.deinit(self.allocator);
            var value = kv.value;
            value.deinit(self.allocator);
        }
    }

    fn removeCounterLocked(self: *Store, shard: *Shard, key: []const u8, hash: u64) void {
        // Guard: most workloads have no counters; skip the hash
        // lookup on every SET/DEL when the map is empty.
        if (shard.counters.count() == 0) return;
        if (shard.counters.fetchRemoveAdapted(key, PrehashedKey{ .hash_value = hash })) |kv| {
            var owned_key = kv.key;
            owned_key.deinit(self.allocator);
            var c = kv.value;
            c.deinit(self.allocator);
        }
    }

    fn removeSetLocked(self: *Store, shard: *Shard, key: []const u8, hash: u64) void {
        if (shard.sets.count() == 0) return;
        if (shard.sets.fetchRemoveAdapted(key, PrehashedKey{ .hash_value = hash })) |kv| {
            var owned_key = kv.key;
            owned_key.deinit(self.allocator);
            var s = kv.value;
            s.deinit(self.allocator);
        }
    }

    /// Write through to the LSM mirror. Failure is logged and
    /// swallowed, never returned: by the time this runs the
    /// mutation is already WAL-appended and committed in memory,
    /// so reporting an error would tell the client a committed
    /// write failed (and a retry would double-apply INCR-shaped
    /// retries elsewhere). The WAL is the durability authority;
    /// recovery replays it after LSM warm-up, so a stale/missing
    /// LSM entry is repaired on restart. Rollback is not an
    /// option: the WAL record cannot be un-appended.
    fn lsmPut(self: *Store, key: []const u8, value: []const u8) void {
        if (self.lsm) |l| l.put(key, value) catch |err| {
            std.debug.print("kv: LSM put failed ({}) for committed write; WAL remains authoritative\n", .{err});
        };
    }

    fn lsmDelete(self: *Store, key: []const u8) void {
        if (self.lsm) |l| l.delete(key) catch |err| {
            std.debug.print("kv: LSM delete failed ({}) for committed write; WAL remains authoritative\n", .{err});
        };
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
            errdefer prepared.discard(self.allocator, shard);
            // Formatting the replication payload when no peer is
            // configured is pure waste on every mutation.
            if (self.replicate_fn != null) {
                const payload = try std.fmt.bufPrint(&repl_buf, "SET {s} {s}", .{ key, value });
                repl_len = payload.len;
            }
            if (self.wal) |w| try w.appendSetStripe(wal_mod.stripeForHash(hash), key, value);
            prepared.commit(self.allocator);
            self.removeCounterLocked(shard, key, hash); // SET wins over a previous counter
        }
        // LSM mirror outside the shard mutex: a RocksDB put can
        // stall on compaction and must not block the shard.
        // Concurrent same-key SETs may reach the LSM out of order;
        // that is safe because the WAL (appended in order under
        // the shard mutex) is replayed after LSM warm-up.
        self.lsmPut(key, value);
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
            if (self.wal) |w| try w.appendDelStripe(wal_mod.stripeForHash(hash), key);
            if (entry) |e| {
                var owned_key = e.key_ptr.*;
                var value = e.value_ptr.*;
                _ = shard.values.removeByPtr(e.key_ptr);
                owned_key.deinit(self.allocator);
                value.deinit(self.allocator);
            }
            if (in_counters) self.removeCounterLocked(shard, key, hash);
            if (in_sets) self.removeSetLocked(shard, key, hash);
            deleted = true;
        }
        self.lsmDelete(key); // outside shard mutex, see setShard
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
            const counter = slot.commit(crdt.GCounter.init());
            // Any failure before the WAL append must leave memory
            // as it was: a counter this call created is removed
            // again. (A zero-valued entry pre-created below inside
            // a pre-existing counter is left behind on failure; it
            // changes no total and max-merges as a no-op.)
            errdefer if (created_counter) self.removeCounterLocked(shard, key, hash);
            // Find the node's entry ONCE. The old path scanned for
            // it four times (getEntry x2, setEntry's getOrCreate,
            // increment's getOrCreate); the common case is the
            // inline first entry. Reaching into GCounter's public
            // fields, same as PreparedSetAdd does for OrSet: when
            // the entry exists the post-WAL update is pure
            // arithmetic on these fields, no allocation.
            var entry_ptr: ?*i64 = null;
            if (counter.has_first and counter.first_node.eql(node)) {
                entry_ptr = &counter.first_value;
            } else {
                for (counter.restItemsMut()) |*e| {
                    if (std.mem.eql(u8, e.node, node)) {
                        entry_ptr = &e.value;
                        break;
                    }
                }
            }
            const current_entry = if (entry_ptr) |p| p.* else 0;
            const node_value = crdt.addClamped(current_entry, delta);
            if (entry_ptr == null) {
                // Pre-create the node's entry at 0 so the increment
                // after the WAL append allocates nothing.
                try counter.setEntry(self.allocator, node, 0);
            }
            if (is_local and self.replicate_fn != null) {
                const payload = try std.fmt.bufPrint(&repl_buf, "INCR {s} {s} {d}", .{ key, node, node_value });
                repl_len = payload.len;
            }
            // WAL + replication carry the ABSOLUTE per-node value so a
            // replayed or duplicated record merges idempotently (max).
            if (is_local) {
                if (self.wal) |w| try w.appendIncrStripe(wal_mod.stripeForHash(hash), key, node, node_value);
            }
            // Entry exists: increment is now pure arithmetic.
            if (entry_ptr) |p| {
                p.* = node_value;
            } else {
                _ = counter.increment(self.allocator, node, delta) catch unreachable;
            }
            total = counter.total();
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
            const seq = shard.tag_seq;
            shard.tag_seq += 1;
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
            errdefer prepared.discard(self.allocator, shard);
            if (self.replicate_fn != null) {
                const payload = try std.fmt.bufPrint(&repl_buf, "ADDSET {s} {s} {s}", .{ key, member, tag });
                repl_len = payload.len;
            }
            if (self.wal) |w| try w.appendAddSetStripe(wal_mod.stripeForHash(hash), key, member, tag);
            prepared.commit();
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
        const hash = keyHash(key);
        if (shard.values.getPtrAdapted(key, PrehashedKey{ .hash_value = hash })) |v| {
            return try allocator.dupe(u8, v.slice());
        }
        if (shard.counters.count() > 0) {
            if (shard.counters.getPtrAdapted(key, PrehashedKey{ .hash_value = hash })) |counter| {
                var num_buf: [32]u8 = undefined;
                return try allocator.dupe(u8, wal_mod.Wal.formatI64(&num_buf, counter.total()));
            }
        }
        return null;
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
        } else if (if (shard.counters.count() > 0)
            shard.counters.getPtrAdapted(key, PrehashedKey{ .hash_value = hash })
        else
            null) |counter|
        {
            // Counter key: GET formats the total (no mirror entry).
            var num_buf: [32]u8 = undefined;
            const num = wal_mod.Wal.formatI64(&num_buf, counter.total());
            try out.ensureUnusedCapacity(self.allocator, 1 + num.len);
            out.appendAssumeCapacity('$');
            out.appendSliceAssumeCapacity(num);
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
        const hash = keyHash(key);
        if (shard.values.getPtrAdapted(key, PrehashedKey{ .hash_value = hash })) |v| {
            const value = v.slice();
            const n = @min(out.len, value.len);
            @memcpy(out[0..n], value[0..n]);
            return value.len;
        }
        if (shard.counters.count() > 0) {
            if (shard.counters.getPtrAdapted(key, PrehashedKey{ .hash_value = hash })) |counter| {
                var num_buf: [32]u8 = undefined;
                const num = wal_mod.Wal.formatI64(&num_buf, counter.total());
                const n = @min(out.len, num.len);
                @memcpy(out[0..n], num[0..n]);
                return num.len;
            }
        }
        return null;
    }

    pub fn flushWalForReplies(self: *Store) !void {
        if (self.wal) |w| try w.flushForReplies();
    }

    pub fn syncWalIfDue(self: *Store) !void {
        if (self.wal) |w| try w.syncIfDue();
    }

    pub fn externalWalSeq(self: *const Store) u64 {
        return self.external_wal_seq.load(.acquire);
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
        const hash = keyHash(key);
        try self.putValueLocked(shard, key, hash, value);
        self.removeCounterLocked(shard, key, hash);
    }

    /// Direct OR-Set add without WAL or replication (snapshot
    /// load); idempotent for an already-present (member, tag).
    pub fn addSetDirect(self: *Store, key: []const u8, member: []const u8, tag: []const u8) !void {
        const shard = self.shardFor(key);
        shard.mutex.lock();
        defer shard.mutex.unlock();
        var prepared = try self.prepareSetAddLocked(shard, key, keyHash(key), member, tag);
        prepared.commit();
    }

    /// Merge a deserialized G-Counter into the owning shard
    /// (snapshot load). Any values entry for the key is removed:
    /// pre-mirror-removal snapshots carry the counter total as a
    /// K line, and GET must not serve that stale copy.
    pub fn mergeCounter(self: *Store, key: []const u8, src: *crdt.GCounter) !void {
        const shard = self.shardFor(key);
        shard.mutex.lock();
        defer shard.mutex.unlock();
        const hash = keyHash(key);
        const counter = try getOrPutOwnedHash(
            crdt.GCounter,
            &shard.counters,
            self.allocator,
            key,
            hash,
            crdt.GCounter.init(),
        );
        try counter.merge(self.allocator, src);
        self.removeValueLocked(shard, key, hash);
    }

    /// Remove a member's tags on the owning shard (snapshot
    /// tombstone rebuild).
    pub fn removeSetMember(self: *Store, key: []const u8, member: []const u8) !void {
        const shard = self.shardFor(key);
        shard.mutex.lock();
        defer shard.mutex.unlock();
        if (shard.sets.getPtrAdapted(key, PrehashedKey.of(key))) |set_ptr| {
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
            const hash = keyHash(key);
            try self.putValueLocked(shard, key, hash, value);
            self.removeCounterLocked(shard, key, hash);
            self.lsmPut(key, value);
        } else if (std.mem.eql(u8, op, "DEL")) {
            const key = it.next() orelse return;
            const hash = keyHash(key);
            self.removeValueLocked(shard, key, hash);
            self.removeCounterLocked(shard, key, hash);
            self.removeSetLocked(shard, key, hash);
            self.lsmDelete(key);
        } else if (std.mem.eql(u8, op, "INCR")) {
            const key = it.next() orelse return;
            const node = it.next() orelse return;
            // Third field is the ABSOLUTE per-node value (max-merged, so
            // replays and duplicate deliveries are idempotent).
            const value = std.fmt.parseInt(i64, it.next() orelse return, 10) catch return;
            const hash = keyHash(key);
            const counter = try getOrPutOwnedHash(
                crdt.GCounter,
                &shard.counters,
                self.allocator,
                key,
                hash,
                crdt.GCounter.init(),
            );
            // Find the node's entry once (see incrShard).
            var entry_ptr: ?*i64 = null;
            if (counter.has_first and counter.first_node.eql(node)) {
                entry_ptr = &counter.first_value;
            } else {
                for (counter.restItemsMut()) |*e| {
                    if (std.mem.eql(u8, e.node, node)) {
                        entry_ptr = &e.value;
                        break;
                    }
                }
            }
            if (entry_ptr) |ptr| {
                if (value > ptr.*) ptr.* = value;
            } else {
                try counter.setEntry(self.allocator, node, value);
            }
        } else if (std.mem.eql(u8, op, "ADDSET")) {
            const key = it.next() orelse return;
            const member = it.next() orelse return;
            const tag = it.next() orelse return;
            var prepared = try self.prepareSetAddLocked(shard, key, keyHash(key), member, tag);
            prepared.commit();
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
        const hash = keyHash(key_peek);
        const shard = &self.shards[self.ownerIndexHash(hash)];
        _ = self.external_wal_seq.fetchAdd(1, .release);
        {
            shard.mutex.lock();
            defer shard.mutex.unlock();
            // Same stripe the key's local mutations use (top
            // hash bits), so replicated and local records for
            // one key stay in one stripe, in apply order.
            if (self.wal) |w| try w.appendStripe(wal_mod.stripeForHash(hash), payload);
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
        // SWAR: 8 bytes per step, printable ASCII excluding space
        // (0x21..0x7e). Pass-6 microbench: ~4 ns vs ~20-40 ns for
        // the byte loop on bench-shaped keys/values, and this runs
        // on every key/value/member token. The tail re-checks the
        // last 8 bytes (overlap is harmless: same predicate).
        var i: usize = 0;
        while (i + 8 <= tok.len) : (i += 8) {
            if (!swarPrintable(std.mem.readInt(u64, tok[i..][0..8], .little)))
                return false;
        }
        if (i < tok.len) {
            if (tok.len >= 8) {
                return swarPrintable(std.mem.readInt(
                    u64,
                    tok[tok.len - 8 ..][0..8],
                    .little,
                ));
            }
            for (tok[i..]) |ch| {
                if (ch < 0x21 or ch > 0x7e) return false;
            }
        }
        return true;
    }

    fn swarPrintable(w: u64) bool {
        // Per byte: < 0x21 borrows in (w - 0x21..) setting the
        // high bit where ~w also has it; > 0x7e means >= 0x7f,
        // caught by ((w + 0x01..) | w) high bits (0xff wraps the
        // add to 0x00 but the | w term keeps its high bit).
        const lo = (w -% 0x2121212121212121) & ~w & 0x8080808080808080;
        const hi = ((w +% 0x0101010101010101) | w) & 0x8080808080808080;
        return (lo | hi) == 0;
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
    /// owner shard index computed from `parsed.key_hash` (the key
    /// was hashed once, in parseCommand); null re-derives it from
    /// the key. A wrong hint would put the key in the wrong
    /// shard, so only code that computed
    /// ownerIndexHash(parsed.key_hash) may pass one.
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
        // One capacity reservation covers every fixed reply and
        // the longest GET reply ($ + 256-byte value + newline);
        // the arms below then appendAssumeCapacity instead of
        // paying a capacity check per appendSlice/append. The
        // unknown-command arm echoes an unbounded token and keeps
        // the checked appends.
        try out.ensureUnusedCapacity(allocator, max_token_len + 32);
        if (parsed.kind == .too_many) {
            out.appendSliceAssumeCapacity("-ERR too many arguments\n");
            return .replied;
        }
        if (parsed.kind == .empty) {
            out.appendSliceAssumeCapacity("-ERR empty command\n");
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
                    out.appendSliceAssumeCapacity("-ERR SET needs <key> <value>\n");
                    return .replied;
                }
                if (!validToken(args[0]) or !validToken(args[1])) {
                    out.appendSliceAssumeCapacity(
                        "-ERR key/value must be printable ASCII, max 256 bytes, no spaces\n",
                    );
                    return .replied;
                }
                try self.setShard(shard.?, args[0], parsed.key_hash, args[1]);
                out.appendSliceAssumeCapacity("+OK\n");
                return .replied;
            },
            .get => {
                if (args.len != 1) {
                    out.appendSliceAssumeCapacity("-ERR GET needs <key>\n");
                    return .replied;
                }
                if (!validToken(args[0])) {
                    out.appendSliceAssumeCapacity("-ERR bad key\n");
                    return .replied;
                }
                try self.getIntoShard(shard.?, args[0], parsed.key_hash, out);
                // Checked append: a stored value longer than the
                // 256-byte token cap (only via WAL/snapshot apply)
                // can exactly fill the reservation above.
                try out.append(allocator, '\n');
                return .replied;
            },
            .del => {
                if (args.len != 1) {
                    out.appendSliceAssumeCapacity("-ERR DEL needs <key>\n");
                    return .replied;
                }
                if (!validToken(args[0])) {
                    out.appendSliceAssumeCapacity("-ERR bad key\n");
                    return .replied;
                }
                const deleted = try self.delShard(shard.?, args[0], parsed.key_hash);
                out.appendSliceAssumeCapacity(if (deleted) ":1\n" else ":0\n");
                return .replied;
            },
            .ping => {
                if (args.len != 0) {
                    out.appendSliceAssumeCapacity("-ERR PING takes no arguments\n");
                } else {
                    out.appendSliceAssumeCapacity("+PONG\n");
                }
                return .replied;
            },
            .quit => {
                out.appendSliceAssumeCapacity("+BYE\n");
                return .quit;
            },
            .incr => {
                if (args.len != 1) {
                    out.appendSliceAssumeCapacity("-ERR INCR needs <key>\n");
                    return .replied;
                }
                if (!validToken(args[0])) {
                    out.appendSliceAssumeCapacity("-ERR bad key\n");
                    return .replied;
                }
                const total = try self.incrShard(shard.?, args[0], parsed.key_hash, self.node_id, 1);
                var buf: [32]u8 = undefined;
                buf[0] = ':';
                const num = wal_mod.Wal.formatI64(buf[1..], total);
                out.appendSliceAssumeCapacity(buf[0 .. 1 + num.len]);
                out.appendAssumeCapacity('\n');
                return .replied;
            },
            .crash => return error.ActorCrashed,
            .addset => {
                if (args.len != 2) {
                    out.appendSliceAssumeCapacity("-ERR ADDSET needs <key> <member>\n");
                    return .replied;
                }
                if (!validToken(args[0]) or !validToken(args[1])) {
                    out.appendSliceAssumeCapacity(
                        "-ERR key/member must be printable ASCII, max 256 bytes, no spaces\n",
                    );
                    return .replied;
                }
                var tag_buf: [128]u8 = undefined;
                _ = try self.addSetFastShard(shard.?, args[0], parsed.key_hash, args[1], &tag_buf);
                out.appendSliceAssumeCapacity("+OK\n");
                return .replied;
            },
            .hasset => {
                if (args.len != 2) {
                    out.appendSliceAssumeCapacity("-ERR HASSET needs <key> <member>\n");
                    return .replied;
                }
                if (!validToken(args[0]) or !validToken(args[1])) {
                    out.appendSliceAssumeCapacity("-ERR bad key/member\n");
                    return .replied;
                }
                const present = self.hasSetShard(shard.?, args[0], parsed.key_hash, args[1]);
                out.appendSliceAssumeCapacity(if (present) ":1\n" else ":0\n");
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
    // shard_count is a floor: a worker-count-sized request still
    // gets the decoupled default, rounded to a power of two.
    var store = try Store.initShards(alloc, "node-a", null, null, 4);
    defer store.deinit();
    try testing.expectEqual(Store.default_shard_count, store.shardCount());
    var big = try Store.initShards(alloc, "node-a", null, null, 300);
    defer big.deinit();
    try testing.expectEqual(@as(usize, 512), big.shardCount());

    // Keys spread across many shards, owner is stable, and the
    // owner index is the hash's top bits (low bits would cluster
    // the shard maps' buckets).
    var seen: [Store.default_shard_count]bool = @splat(false);
    var buf: [32]u8 = undefined;
    for (0..2000) |i| {
        const key = try std.fmt.bufPrint(&buf, "key{d}", .{i});
        const owner = store.ownerIndex(key);
        try testing.expect(owner < Store.default_shard_count);
        try testing.expectEqual(owner, store.ownerIndex(key));
        try testing.expectEqual(
            @as(usize, @intCast(Store.keyHash(key) >> 56)),
            owner,
        );
        seen[owner] = true;
    }
    var used: usize = 0;
    for (seen) |s| used += @intFromBool(s);
    try testing.expect(used > Store.default_shard_count / 2);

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
        const present = shard.values.containsAdapted(key, PrehashedKey.of(key));
        shard.mutex.unlock();
        try testing.expect(present);
    }

    // Default store (single-core / VM wiring): still fully
    // sharded, so shared-store writers never serialize on one
    // shard mutex.
    var single = Store.init(alloc, "node-a", null, null);
    defer single.deinit();
    try testing.expectEqual(Store.default_shard_count, single.shardCount());
}

test "kv: parseCommand key extraction" {
    try testing.expectEqualStrings("k", Store.parseCommand("SET k v").key.?);
    try testing.expectEqualStrings("k", Store.parseCommand("GET k").key.?);
    try testing.expectEqualStrings("k", Store.parseCommand("  GET   k  ").key.?);
    try testing.expect(Store.parseCommand("PING").key == null);
    try testing.expect(Store.parseCommand("BOGUS k").key == null);
    try testing.expect(Store.parseCommand("GET").key == null);
    try testing.expect(Store.parseCommand("").key == null);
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
    // Measured 2242 B/conn 2026-12-12 after SSO keys, no counter
    // mirror, precise OrSet growth; budget leaves ~7% headroom
    // so growth is a deliberate, reviewed change.
    try testing.expect(per_conn <= 2400);
}

test "kv: validToken SWAR matches scalar predicate" {
    var buf: [24]u8 = undefined;
    for (1..buf.len + 1) |len| {
        for (0..256) |b| {
            @memset(buf[0..len], 'a');
            buf[len - 1] = @truncate(b);
            const expected = b >= 0x21 and b <= 0x7e;
            try testing.expectEqual(expected, Store.validToken(buf[0..len]));
            @memset(buf[0..len], 'a');
            buf[0] = @truncate(b);
            try testing.expectEqual(expected, Store.validToken(buf[0..len]));
        }
    }
    try testing.expect(!Store.validToken(""));
    try testing.expect(Store.validToken("k123456:12"));
}

test "kv: prepared slot discard rolls back the claimed insert" {
    const alloc = testing.allocator;
    var map = KeyMap(SmallValue).init(alloc);
    defer {
        var it = map.iterator();
        while (it.next()) |e| {
            e.key_ptr.deinit(alloc);
            e.value_ptr.deinit(alloc);
        }
        map.deinit();
    }
    // Discard before commit: map must be exactly as before, and a
    // later insert of the same key must work (no ghost slot).
    var slot = try prepareSlot(SmallValue, &map, alloc, "ghost");
    slot.discard(&map, alloc);
    slot.discard(&map, alloc); // second discard is a no-op
    try testing.expectEqual(@as(usize, 0), map.count());
    try testing.expect(!map.containsAdapted("ghost", PrehashedKey.of("ghost")));

    var slot2 = try prepareSlot(SmallValue, &map, alloc, "ghost");
    _ = slot2.commit(try SmallValue.init(alloc, "v"));
    try testing.expectEqualStrings("v", map.getAdapted("ghost", PrehashedKey.of("ghost")).?.slice());

    // Discard of an existing-entry slot leaves the entry alone.
    var slot3 = try prepareSlot(SmallValue, &map, alloc, "ghost");
    try testing.expect(slot3.existing != null);
    slot3.discard(&map, alloc);
    try testing.expectEqualStrings("v", map.getAdapted("ghost", PrehashedKey.of("ghost")).?.slice());
}

test "kv: striped wal replay preserves per-key order across stripes" {
    const alloc = testing.allocator;
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const wal_path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/wal.log", .{tmp.sub_path});
    defer alloc.free(wal_path);

    // Many keys (spread over stripes by hash), each overwritten
    // repeatedly and interleaved; the last write per key must
    // win after replay, and a DEL after SETs must stick.
    const keys = 64;
    const rounds = 20;
    {
        var w = try wal_mod.Wal.open(alloc, wal_path);
        defer w.close();
        var store = Store.init(alloc, "node-a", &w, null);
        defer store.deinit();
        var key_buf: [32]u8 = undefined;
        var val_buf: [32]u8 = undefined;
        for (0..rounds) |round| {
            for (0..keys) |k| {
                const key = try std.fmt.bufPrint(&key_buf, "key-{d}", .{k});
                const val = try std.fmt.bufPrint(&val_buf, "v{d}", .{round});
                try store.set(key, val);
            }
        }
        _ = try store.del("key-7");
        try store.flushWalForReplies();
    }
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
    try testing.expectEqual(@as(usize, keys * rounds + 1), res.applied);
    try testing.expect(!res.truncated_tail);
    var key_buf: [32]u8 = undefined;
    for (0..keys) |k| {
        const key = try std.fmt.bufPrint(&key_buf, "key-{d}", .{k});
        const v = try store.get(key, alloc);
        if (k == 7) {
            try testing.expect(v == null);
        } else {
            defer alloc.free(v.?);
            try testing.expectEqualStrings("v19", v.?);
        }
    }
}

test "kv: counter GET without mirror, SET wins, stale snapshot K cleared" {
    const alloc = testing.allocator;
    var store = Store.init(alloc, "node-a", null, null);
    defer store.deinit();

    // INCR creates no values entry; GET formats the counter total.
    _ = try store.incr("cnt");
    _ = try store.incr("cnt");
    const shard = store.shardFor("cnt");
    shard.mutex.lock();
    const in_values = shard.values.containsAdapted("cnt", PrehashedKey.of("cnt"));
    shard.mutex.unlock();
    try testing.expect(!in_values);
    const got = (try store.get("cnt", alloc)).?;
    defer alloc.free(got);
    try testing.expectEqualStrings("2", got);
    var buf: [8]u8 = undefined;
    try testing.expectEqual(@as(usize, 1), store.getIntoSlice("cnt", &buf).?);
    try testing.expectEqualStrings("2", buf[0..1]);

    // SET wins over the counter; GET serves the value after.
    try store.set("cnt", "plain");
    const got2 = (try store.get("cnt", alloc)).?;
    defer alloc.free(got2);
    try testing.expectEqualStrings("plain", got2);

    // Old snapshot shape: K line (stale mirror) then C line.
    // mergeCounter must clear the values entry so GET is fresh.
    try store.putValueDirect("old", "999");
    var counter = crdt.GCounter.init();
    defer counter.deinit(alloc);
    try counter.setEntry(alloc, "node-a", 7);
    try store.mergeCounter("old", &counter);
    const got3 = (try store.get("old", alloc)).?;
    defer alloc.free(got3);
    try testing.expectEqualStrings("7", got3);
}

test "kv: sso key boundaries and entry sizes" {
    const alloc = testing.allocator;
    var store = Store.init(alloc, "node-a", null, null);
    defer store.deinit();
    // 15-byte key inline, 16-byte and 256-byte keys heap-backed.
    try store.set("123456789012345", "a");
    try store.set("1234567890123456", "b");
    var long_key: [256]u8 = @splat('k');
    try store.set(&long_key, "c");
    for ([_][]const u8{ "123456789012345", "1234567890123456", &long_key }) |key| {
        const v = (try store.get(key, alloc)).?;
        defer alloc.free(v);
        try testing.expectEqual(@as(usize, 1), v.len);
    }
    try testing.expectEqual(@as(usize, 16), @sizeOf(Key));
    try testing.expectEqual(@as(usize, 40), @sizeOf(crdt.GCounter));
    try testing.expectEqual(@as(usize, 32), @sizeOf(crdt.OrSet));
}
