//! CRDTs (hand-built): G-Counter and OR-Set with merge functions.
//!
//! G-Counter: one entry per node id; a node's local increments only ever
//! raise its own entry, so merging is a per-entry max. Total = sum.
//!
//! OR-Set (observed-remove set): every add carries a globally unique tag
//! (node id + local sequence). An element is present when it has at least
//! one add tag that has not been removed. Merge = union of add tags and
//! union of remove tags. Remove only removes tags the remover has observed,
//! so a concurrent add wins over a remove (add-wins semantics).
//! A remove issued by a node that has NOT observed an add cannot remove it.

const std = @import("std");
const testing = std.testing;

/// 16-byte small string: up to 15 bytes inline, longer heap-owned.
/// Members, tags and node ids are short; inlining them removes a
/// heap allocation (and its slab rounding) per string.
pub const InlineStr = extern struct {
    buf: [15]u8 = undefined,
    len_or_tag: u8 = 0,
    const heap_tag: u8 = 0xff;

    pub fn init(allocator: std.mem.Allocator, text: []const u8) !InlineStr {
        var result = InlineStr{};
        if (text.len <= 15) {
            @memcpy(result.buf[0..text.len], text);
            result.len_or_tag = @intCast(text.len);
            return result;
        }
        const owned = try allocator.dupe(u8, text);
        const ptr = owned.ptr;
        const len: u32 = @intCast(owned.len);
        @memcpy(result.buf[0..8], std.mem.asBytes(&ptr));
        @memcpy(result.buf[8..12], std.mem.asBytes(&len));
        result.len_or_tag = heap_tag;
        return result;
    }

    pub fn slice(self: *const InlineStr) []const u8 {
        if (self.len_or_tag == heap_tag) {
            var ptr: [*]u8 = undefined;
            var len: u32 = undefined;
            @memcpy(std.mem.asBytes(&ptr), self.buf[0..8]);
            @memcpy(std.mem.asBytes(&len), self.buf[8..12]);
            return ptr[0..len];
        }
        return self.buf[0..self.len_or_tag];
    }

    pub fn eql(self: *const InlineStr, text: []const u8) bool {
        return std.mem.eql(u8, self.slice(), text);
    }

    pub fn deinit(self: *InlineStr, allocator: std.mem.Allocator) void {
        if (self.len_or_tag == heap_tag) {
            allocator.free(@constCast(self.slice()));
        }
        self.len_or_tag = 0;
    }
};

/// total + diff clamped to i64 range, computed in i128 so the
/// intermediate cannot overflow. Counter arithmetic saturates at
/// maxInt(i64) instead of panicking (safe builds) or wrapping
/// negative (ReleaseFast) when a replicated entry is at/near the
/// ceiling. Shared with kv.zig, whose predicted totals must match
/// the counter's actual post-merge total exactly.
pub fn addClamped(total: i64, diff: i128) i64 {
    const sum = @as(i128, total) + diff;
    if (sum > std.math.maxInt(i64)) return std.math.maxInt(i64);
    if (sum < std.math.minInt(i64)) return std.math.minInt(i64);
    return @intCast(sum);
}

/// Grow-only counter with one entry per replica.
///
/// Compact layout (TigerBeetle lesson: fixed, bounded records, no
/// per-object hash tables): the first replica entry lives inline in
/// the struct (node name inlined, no allocation) and only
/// multi-replica counters spill to a list. The common single-node
/// counter therefore costs zero allocations and zero hash lookups,
/// instead of a whole StringHashMap table per counter key.
/// Replica counts are small (cluster size), so linear scans beat
/// hashing here.
pub const GCounter = struct {
    pub const Entry = struct { node: []const u8, value: i64 };
    const OwnedEntry = struct { node: []u8, value: i64 };

    first_node: InlineStr = .{},
    first_value: i64 = 0,
    has_first: bool = false,
    /// Spill entries (2nd replica onward), heap-boxed only when a
    /// second replica appears: an inline ArrayList header cost
    /// 24 B in every counters-map entry even though the common
    /// single-replica counter never allocates it. Boxing saves
    /// 16 B/entry; total() is computed from the entries (the
    /// rest list is cluster-sized) instead of a cached field
    /// (-8 B/entry more). GCounter is 40 B, was 64 B.
    rest: ?*std.ArrayList(OwnedEntry) = null,

    pub fn restItems(self: *const GCounter) []const OwnedEntry {
        return if (self.rest) |rest| rest.items else &.{};
    }

    pub fn restItemsMut(self: *GCounter) []OwnedEntry {
        return if (self.rest) |rest| rest.items else &.{};
    }

    /// Unmanaged (pass 5): no stored allocator (-16 B per
    /// counter/set); callers pass theirs to allocating methods.
    pub fn init() GCounter {
        return .{};
    }

    pub fn deinit(self: *GCounter, allocator: std.mem.Allocator) void {
        self.first_node.deinit(allocator);
        if (self.rest) |rest| {
            for (rest.items) |e| allocator.free(e.node);
            rest.deinit(allocator);
            allocator.destroy(rest);
            self.rest = null;
        }
    }

    pub fn entryCount(self: *const GCounter) usize {
        return (if (self.has_first) @as(usize, 1) else 0) + self.restItems().len;
    }

    pub fn entryAt(self: *const GCounter, index: usize) ?Entry {
        if (index == 0) {
            if (!self.has_first) return null;
            return .{ .node = self.first_node.slice(), .value = self.first_value };
        }
        const rest_index = index - 1;
        const rest = self.restItems();
        if (rest_index >= rest.len) return null;
        const e = rest[rest_index];
        return .{ .node = e.node, .value = e.value };
    }

    fn find(self: *GCounter, node_id: []const u8) ?*i64 {
        if (self.has_first and self.first_node.eql(node_id)) {
            return &self.first_value;
        }
        for (self.restItemsMut()) |*e| {
            if (std.mem.eql(u8, e.node, node_id)) return &e.value;
        }
        return null;
    }

    fn getOrCreate(self: *GCounter, allocator: std.mem.Allocator, node_id: []const u8) !*i64 {
        if (self.find(node_id)) |value| return value;
        if (!self.has_first) {
            self.first_node = try InlineStr.init(allocator, node_id);
            self.first_value = 0;
            self.has_first = true;
            return &self.first_value;
        }
        if (self.rest == null) {
            const rest = try allocator.create(std.ArrayList(OwnedEntry));
            rest.* = .empty;
            self.rest = rest;
        }
        const rest = self.rest.?;
        try rest.ensureUnusedCapacity(allocator, 1);
        const owned = try allocator.dupe(u8, node_id);
        rest.appendAssumeCapacity(.{ .node = owned, .value = 0 });
        return &rest.items[rest.items.len - 1].value;
    }

    /// Increment and return this node's new entry value, so callers
    /// that need it for the WAL/replication do not look the node id
    /// up a second time.
    pub fn increment(self: *GCounter, allocator: std.mem.Allocator, node_id: []const u8, delta: i64) !i64 {
        const entry = try self.getOrCreate(allocator, node_id);
        // Saturating: a replicated entry at maxInt(i64) (or a local
        // counter driven there) must never overflow-panic in safe
        // builds or wrap negative in ReleaseFast. total() clamps
        // the entry sum the same way.
        entry.* = addClamped(entry.*, delta);
        return entry.*;
    }

    /// Idempotent set: the entry becomes max(current, value). This is
    /// what replication and WAL replay use, so a duplicated or replayed
    /// INCR record can never double-count.
    pub fn setEntry(self: *GCounter, allocator: std.mem.Allocator, node_id: []const u8, value: i64) !void {
        const entry = try self.getOrCreate(allocator, node_id);
        if (value > entry.*) {
            // Saturating (see increment): the sum of two near-max
            // entries exceeds i64; total() pins at maxInt(i64)
            // instead of panicking/wrapping. Exact totals past
            // that point are unrepresentable anyway.
            entry.* = value;
        }
    }

    pub fn getEntry(self: *const GCounter, node_id: []const u8) i64 {
        if (self.has_first and self.first_node.eql(node_id)) {
            return self.first_value;
        }
        for (self.restItems()) |e| {
            if (std.mem.eql(u8, e.node, node_id)) return e.value;
        }
        return 0;
    }

    /// Merge another counter into this one (per-entry max).
    pub fn merge(self: *GCounter, allocator: std.mem.Allocator, other: *const GCounter) !void {
        var i: usize = 0;
        while (other.entryAt(i)) |entry| : (i += 1) {
            const node = entry.node;
            const value = entry.value;
            try self.setEntry(allocator, node, value);
        }
    }

    pub fn total(self: *const GCounter) i64 {
        // Computed, not cached (-8 B/entry): the common
        // single-replica counter is one branch, and replica
        // counts are cluster-sized. Clamped like the entries.
        var sum: i128 = if (self.has_first) self.first_value else 0;
        for (self.restItems()) |e| sum += e.value;
        if (sum > std.math.maxInt(i64)) return std.math.maxInt(i64);
        if (sum < std.math.minInt(i64)) return std.math.minInt(i64);
        return @intCast(sum);
    }

    /// Serialize as `node:count,node:count` (used by WAL replay / gossip).
    pub fn serialize(self: *const GCounter, allocator: std.mem.Allocator) ![]u8 {
        var aw: std.Io.Writer.Allocating = .init(allocator);
        errdefer aw.deinit();
        var i: usize = 0;
        while (self.entryAt(i)) |entry| : (i += 1) {
            if (i > 0) try aw.writer.writeByte(',');
            try aw.writer.print("{s}:{d}", .{ entry.node, entry.value });
        }
        return aw.toOwnedSlice();
    }

    pub fn deserialize(allocator: std.mem.Allocator, text: []const u8) !GCounter {
        var counter = GCounter.init();
        errdefer counter.deinit(allocator);
        if (text.len == 0) return counter;
        var parts = std.mem.splitScalar(u8, text, ',');
        while (parts.next()) |part| {
            const colon = std.mem.indexOfScalar(u8, part, ':') orelse continue;
            const node = part[0..colon];
            const value = std.fmt.parseInt(i64, part[colon + 1 ..], 10) catch continue;
            try counter.setEntry(allocator, node, value);
        }
        return counter;
    }
};

/// PN-Counter: a G-Counter for positive movement and a second
/// G-Counter (heap-boxed, allocated only on first decrement)
/// for negative movement magnitude. Total = pos - neg. Each
/// half merges by per-node max, so concurrent INCRBY/DECR on
/// different nodes both survive merge, and WAL/replication
/// records carry the absolute per-node half value (INCR for
/// pos, NEGCR for neg), making replay/duplicate delivery
/// idempotent. Boxing neg keeps the common increment-only
/// counter at 48 B (GCounter 40 + pointer) instead of 80 B.
/// Per-node cumulative movement in one direction is capped at
/// maxInt(i64) (the half entry itself); kv.zig reports that
/// as overflow, per docs/protocol.md.
pub const PNCounter = struct {
    pos: GCounter = .{},
    neg: ?*GCounter = null,

    pub fn init() PNCounter {
        return .{};
    }

    pub fn deinit(self: *PNCounter, allocator: std.mem.Allocator) void {
        self.pos.deinit(allocator);
        if (self.neg) |neg| {
            neg.deinit(allocator);
            allocator.destroy(neg);
            self.neg = null;
        }
    }

    fn negOrCreate(self: *PNCounter, allocator: std.mem.Allocator) !*GCounter {
        if (self.neg) |neg| return neg;
        const neg = try allocator.create(GCounter);
        neg.* = GCounter.init();
        self.neg = neg;
        return neg;
    }

    pub fn total(self: *const PNCounter) i64 {
        const p: i128 = self.pos.total();
        const n: i128 = if (self.neg) |neg| neg.total() else 0;
        const t = p - n;
        if (t > std.math.maxInt(i64)) return std.math.maxInt(i64);
        if (t < std.math.minInt(i64)) return std.math.minInt(i64);
        return @intCast(t);
    }

    /// Exact total in i128 (unclamped): local overflow checks
    /// must see a merged total outside i64 range, not the
    /// clamped display value.
    pub fn totalWide(self: *const PNCounter) i128 {
        const p: i128 = self.pos.total();
        const n: i128 = if (self.neg) |neg| neg.total() else 0;
        return p - n;
    }

    pub fn merge(self: *PNCounter, allocator: std.mem.Allocator, other: *const PNCounter) !void {
        try self.pos.merge(allocator, &other.pos);
        if (other.neg) |other_neg| {
            const neg = try self.negOrCreate(allocator);
            try neg.merge(allocator, other_neg);
        }
    }

    /// Serialize as `<pos>;<neg>` where each half is the
    /// GCounter `node:count,...` form (either may be empty).
    /// A text with no ';' is a pre-PN snapshot counter: pos
    /// only. Node ids may not contain ':' ',' ';' (validated
    /// at --node), so the form is unambiguous.
    pub fn serialize(self: *const PNCounter, allocator: std.mem.Allocator) ![]u8 {
        const pos_text = try self.pos.serialize(allocator);
        defer allocator.free(pos_text);
        if (self.neg == null) return allocator.dupe(u8, pos_text);
        const neg_text = try self.neg.?.serialize(allocator);
        defer allocator.free(neg_text);
        return std.fmt.allocPrint(allocator, "{s};{s}", .{ pos_text, neg_text });
    }

    pub fn deserialize(allocator: std.mem.Allocator, text: []const u8) !PNCounter {
        var counter = PNCounter.init();
        errdefer counter.deinit(allocator);
        if (std.mem.indexOfScalar(u8, text, ';')) |semi| {
            counter.pos = try GCounter.deserialize(allocator, text[0..semi]);
            const neg = try counter.negOrCreate(allocator);
            neg.* = try GCounter.deserialize(allocator, text[semi + 1 ..]);
        } else {
            counter.pos = try GCounter.deserialize(allocator, text);
        }
        return counter;
    }
};

/// Observed-remove set. Tags are strings (normally `node:seq`).
///
/// Compact flat layout: adds and tombstones are lists of
/// (member, tag) pairs with both strings inlined (32 B/pair, zero
/// allocations for short members/tags). The old layout paid a hash
/// table per set, a hash table per member, and a heap dupe per
/// member and per tag. Pair counts per set are bounded by
/// concurrent adds, so linear scans are cheap; a set with a huge
/// number of pairs would want an index, which is a deliberate
/// trade for the common small-set case.
pub const OrSet = struct {
    pub const Pair = struct {
        member: InlineStr,
        tag: InlineStr,
    };

    adds: std.ArrayList(Pair) = .empty,
    /// Tombstones, heap-boxed only when a remove happens: most
    /// sets are add-only, and an inline ArrayList header cost
    /// 24 B in every sets-map entry. OrSet is 32 B, was 48 B.
    removes: ?*std.ArrayList(Pair) = null,
    /// Distinct members with at least one live (untombstoned)
    /// tag, maintained incrementally by add/remove/removeTag/
    /// merge so CARD is O(1) instead of an O(n^2) distinct
    /// scan on every presence-count read. kv.zig's prepared
    /// add commit maintains it too (it bypasses add()).
    /// OrSet is 40 B with this field (was 32 B).
    live_count: u32 = 0,

    pub fn card(self: *const OrSet) u32 {
        return self.live_count;
    }

    pub fn removesItems(self: *const OrSet) []const Pair {
        return if (self.removes) |removes| removes.items else &.{};
    }

    fn removesList(self: *OrSet, allocator: std.mem.Allocator) !*std.ArrayList(Pair) {
        if (self.removes) |removes| return removes;
        const removes = try allocator.create(std.ArrayList(Pair));
        removes.* = .empty;
        self.removes = removes;
        return removes;
    }

    /// Reserve room for one more pair with exact growth. The
    /// std growCapacity(1) for a 32 B Pair allocates 5 pairs
    /// (160 B) for every new set; at 200k sets that was ~32 MB
    /// of mostly-empty adds capacity. Precise doubling from 1
    /// keeps a 1-2 pair set at 32-64 B.
    pub fn ensureOneMoreAdd(self: *OrSet, allocator: std.mem.Allocator) !void {
        if (self.adds.items.len < self.adds.capacity) return;
        const new_capacity = @max(1, self.adds.capacity * 2);
        try self.adds.ensureTotalCapacityPrecise(allocator, new_capacity);
    }

    pub fn init() OrSet {
        return .{};
    }

    pub fn deinit(self: *OrSet, allocator: std.mem.Allocator) void {
        for (self.adds.items) |*pair| {
            pair.member.deinit(allocator);
            pair.tag.deinit(allocator);
        }
        self.adds.deinit(allocator);
        if (self.removes) |removes| {
            for (removes.items) |*pair| {
                pair.member.deinit(allocator);
                pair.tag.deinit(allocator);
            }
            removes.deinit(allocator);
            allocator.destroy(removes);
            self.removes = null;
        }
    }

    fn pairListContains(
        pairs: []const Pair,
        member: []const u8,
        tag: []const u8,
    ) bool {
        for (pairs) |*pair| {
            if (pair.member.eql(member) and pair.tag.eql(tag)) return true;
        }
        return false;
    }

    fn appendPair(
        _: *OrSet,
        allocator: std.mem.Allocator,
        pairs: *std.ArrayList(Pair),
        member: []const u8,
        tag: []const u8,
    ) !void {
        // Precise growth (see ensureOneMoreAdd): std growth
        // over-allocates small pair lists several-fold.
        if (pairs.items.len == pairs.capacity) {
            try pairs.ensureTotalCapacityPrecise(
                allocator,
                @max(1, pairs.capacity * 2),
            );
        }
        var pair = Pair{
            .member = try InlineStr.init(allocator, member),
            .tag = undefined,
        };
        errdefer pair.member.deinit(allocator);
        pair.tag = try InlineStr.init(allocator, tag);
        pairs.appendAssumeCapacity(pair);
    }

    pub fn add(self: *OrSet, allocator: std.mem.Allocator, member: []const u8, tag: []const u8) !void {
        if (pairListContains(self.adds.items, member, tag)) return;
        // A tombstoned (member, tag) re-added verbatim stays
        // dead: contains() decides, before and after.
        const was_present = self.contains(member);
        try self.appendPair(allocator, &self.adds, member, tag);
        if (!was_present and self.contains(member)) self.live_count += 1;
    }

    /// Remove every tag of `member` that this replica has observed.
    /// Returns the removed tags (caller owns them) so replication can carry
    /// the exact tombstones.
    pub fn remove(self: *OrSet, allocator: std.mem.Allocator, member: []const u8) ![][]u8 {
        const was_present = self.contains(member);
        var removed: std.ArrayList([]u8) = .empty;
        errdefer {
            for (removed.items) |t| allocator.free(t);
            removed.deinit(allocator);
        }
        var i: usize = 0;
        while (i < self.adds.items.len) {
            const pair = &self.adds.items[i];
            if (!pair.member.eql(member)) {
                i += 1;
                continue;
            }
            const tag = pair.tag.slice();
            try removed.ensureUnusedCapacity(allocator, 1);
            const owned_tag = try allocator.dupe(u8, tag);
            removed.appendAssumeCapacity(owned_tag);
            if (!pairListContains(self.removesItems(), member, tag)) {
                try self.appendPair(allocator, try self.removesList(allocator), member, tag);
            }
            var doomed = self.adds.swapRemove(i);
            doomed.member.deinit(allocator);
            doomed.tag.deinit(allocator);
        }
        if (was_present) self.live_count -= 1;
        return removed.toOwnedSlice(allocator);
    }

    /// Tombstone exactly one tag of `member`, leaving its other
    /// tags live. Snapshot load uses this for R lines: the old
    /// load path added the tombstoned tag then called remove(),
    /// which wiped every live tag the member had.
    pub fn removeTag(self: *OrSet, allocator: std.mem.Allocator, member: []const u8, tag: []const u8) !void {
        if (pairListContains(self.removesItems(), member, tag)) return;
        const was_present = self.contains(member);
        try self.appendPair(allocator, try self.removesList(allocator), member, tag);
        if (was_present and !self.contains(member)) self.live_count -= 1;
    }

    pub fn contains(self: *const OrSet, member: []const u8) bool {
        for (self.adds.items) |*pair| {
            if (!pair.member.eql(member)) continue;
            if (!pairListContains(
                self.removesItems(),
                member,
                pair.tag.slice(),
            )) return true;
        }
        return false;
    }

    /// Merge another OR-Set into this one (union of tags, union of tombstones).
    pub fn merge(self: *OrSet, allocator: std.mem.Allocator, other: *const OrSet) !void {
        for (other.adds.items) |*pair| {
            const member = pair.member.slice();
            const tag = pair.tag.slice();
            if (!pairListContains(self.adds.items, member, tag)) {
                try self.appendPair(allocator, &self.adds, member, tag);
            }
        }
        for (other.removesItems()) |*pair| {
            const member = pair.member.slice();
            const tag = pair.tag.slice();
            if (!pairListContains(self.removesItems(), member, tag)) {
                try self.appendPair(allocator, try self.removesList(allocator), member, tag);
            }
        }
        // Drop add pairs that are now tombstoned, keeping lists small.
        var i: usize = 0;
        while (i < self.adds.items.len) {
            const pair = &self.adds.items[i];
            if (pairListContains(
                self.removesItems(),
                pair.member.slice(),
                pair.tag.slice(),
            )) {
                var doomed = self.adds.swapRemove(i);
                doomed.member.deinit(allocator);
                doomed.tag.deinit(allocator);
            } else {
                i += 1;
            }
        }
        // Merge is the rare path (gossip/snapshot use per-tag
        // payloads): recount distinct live members exactly
        // instead of tracking deltas through the union.
        self.live_count = 0;
        for (self.adds.items, 0..) |*pair, idx| {
            var seen_before = false;
            for (self.adds.items[0..idx]) |*earlier| {
                if (earlier.member.eql(pair.member.slice())) {
                    seen_before = true;
                    break;
                }
            }
            if (!seen_before) self.live_count += 1;
        }
    }

    /// All members currently present.
    pub fn members(self: *const OrSet, allocator: std.mem.Allocator) ![][]u8 {
        var out: std.ArrayList([]u8) = .empty;
        errdefer {
            for (out.items) |m| allocator.free(m);
            out.deinit(allocator);
        }
        for (self.adds.items) |*pair| {
            const member = pair.member.slice();
            if (!self.contains(member)) continue;
            var seen = false;
            for (out.items) |existing| {
                if (std.mem.eql(u8, existing, member)) seen = true;
            }
            if (!seen) try out.append(allocator, try allocator.dupe(u8, member));
        }
        return out.toOwnedSlice(allocator);
    }
};

test "gcounter: concurrent increments merge correctly" {
    const alloc = testing.allocator;
    var a = GCounter.init();
    defer a.deinit(alloc);
    var b = GCounter.init();
    defer b.deinit(alloc);

    _ = try a.increment(alloc, "node-a", 5);
    _ = try a.increment(alloc, "node-a", 3);
    _ = try b.increment(alloc, "node-b", 7);
    _ = try b.increment(alloc, "node-a", 2); // b saw an older value of node-a

    try a.merge(alloc, &b);
    try b.merge(alloc, &a);
    try testing.expectEqual(@as(i64, 15), a.total());
    try testing.expectEqual(@as(i64, 15), b.total());

    // Merge is idempotent and commutative.
    try a.merge(alloc, &b);
    try testing.expectEqual(@as(i64, 15), a.total());
}

test "gcounter: arithmetic saturates, never overflows" {
    const alloc = testing.allocator;
    const max = std.math.maxInt(i64);
    var a = GCounter.init();
    defer a.deinit(alloc);
    // Replicated absolute value at the ceiling, then more.
    try a.setEntry(alloc, "node-a", max);
    try testing.expectEqual(max, a.total());
    _ = try a.increment(alloc, "node-a", 1);
    try testing.expectEqual(max, a.getEntry("node-a"));
    try testing.expectEqual(max, a.total());
    // A second near-max entry: total pins at max, no wrap.
    try a.setEntry(alloc, "node-b", max);
    try testing.expectEqual(max, a.total());
    // Merge of maxed counters is likewise safe and idempotent.
    var b = GCounter.init();
    defer b.deinit(alloc);
    try b.setEntry(alloc, "node-c", max);
    try a.merge(alloc, &b);
    try testing.expectEqual(max, a.total());
    // Very negative entry raised to max: the diff saturates.
    var c = GCounter.init();
    defer c.deinit(alloc);
    _ = try c.increment(alloc, "node-a", std.math.minInt(i64));
    try c.setEntry(alloc, "node-a", max);
    try testing.expectEqual(max, c.total());
}

test "gcounter: serialize round trip" {
    const alloc = testing.allocator;
    var a = GCounter.init();
    defer a.deinit(alloc);
    _ = try a.increment(alloc, "n1", 4);
    _ = try a.increment(alloc, "n2", 9);
    const text = try a.serialize(alloc);
    defer alloc.free(text);
    var b = try GCounter.deserialize(alloc, text);
    defer b.deinit(alloc);
    try testing.expectEqual(@as(i64, 13), b.total());
}

test "orset: add, contains, merge, add-wins over remove" {
    const alloc = testing.allocator;
    var a = OrSet.init();
    defer a.deinit(alloc);
    var b = OrSet.init();
    defer b.deinit(alloc);

    try a.add(alloc, "x", "node-a:1");
    try a.add(alloc, "y", "node-a:2");
    try testing.expect(a.contains("x"));
    try testing.expect(!a.contains("z"));

    // b removes x having observed a's add, then a concurrently adds x again.
    try b.merge(alloc, &a);
    const removed = try b.remove(alloc, "x");
    defer {
        for (removed) |t| alloc.free(t);
        alloc.free(removed);
    }
    try testing.expect(!b.contains("x"));
    try a.add(alloc, "x", "node-a:3"); // concurrent add, new tag b never saw

    try a.merge(alloc, &b);
    try b.merge(alloc, &a);
    // Add-wins: the new tag survives the remove.
    try testing.expect(a.contains("x"));
    try testing.expect(b.contains("x"));
    try testing.expect(a.contains("y"));

    // A remove that has observed ALL tags really removes the element.
    var c = OrSet.init();
    defer c.deinit(alloc);
    try c.merge(alloc, &a);
    const removed2 = try c.remove(alloc, "x");
    defer {
        for (removed2) |t| alloc.free(t);
        alloc.free(removed2);
    }
    try testing.expect(!c.contains("x"));
}

test "pncounter: incr/decr merge, serialize round trip, legacy form" {
    const alloc = testing.allocator;
    var a = PNCounter.init();
    defer a.deinit(alloc);
    var b = PNCounter.init();
    defer b.deinit(alloc);
    _ = try a.pos.increment(alloc, "node-a", 10);
    const a_neg = try a.negOrCreate(alloc);
    _ = try a_neg.increment(alloc, "node-a", 3);
    _ = try b.pos.increment(alloc, "node-b", 1);
    const b_neg = try b.negOrCreate(alloc);
    _ = try b_neg.increment(alloc, "node-b", 5);
    try testing.expectEqual(@as(i64, 7), a.total());
    try a.merge(alloc, &b);
    try b.merge(alloc, &a);
    try testing.expectEqual(@as(i64, 3), a.total());
    try testing.expectEqual(@as(i64, 3), b.total());
    // Idempotent re-merge.
    try a.merge(alloc, &b);
    try testing.expectEqual(@as(i64, 3), a.total());

    const text = try a.serialize(alloc);
    defer alloc.free(text);
    var c = try PNCounter.deserialize(alloc, text);
    defer c.deinit(alloc);
    try testing.expectEqual(@as(i64, 3), c.total());
    // Pre-PN snapshot form (no ';') loads as pos-only.
    var legacy = try PNCounter.deserialize(alloc, "node-a:4,node-b:2");
    defer legacy.deinit(alloc);
    try testing.expectEqual(@as(i64, 6), legacy.total());
    try testing.expect(legacy.neg == null);
    // Negative total.
    var d = PNCounter.init();
    defer d.deinit(alloc);
    const d_neg = try d.negOrCreate(alloc);
    _ = try d_neg.increment(alloc, "node-a", 9);
    try testing.expectEqual(@as(i64, -9), d.total());
}

test "orset: live_count tracks add/remove/removeTag/merge" {
    const alloc = testing.allocator;
    var a = OrSet.init();
    defer a.deinit(alloc);
    try a.add(alloc, "x", "n:1");
    try a.add(alloc, "x", "n:2"); // second tag, same member
    try a.add(alloc, "y", "n:3");
    try a.add(alloc, "x", "n:1"); // duplicate pair
    try testing.expectEqual(@as(u32, 2), a.card());
    try a.removeTag(alloc, "x", "n:1"); // still live via n:2
    try testing.expectEqual(@as(u32, 2), a.card());
    try a.removeTag(alloc, "x", "n:2");
    try testing.expectEqual(@as(u32, 1), a.card());
    // Re-adding a tombstoned tag verbatim stays dead.
    try a.add(alloc, "x", "n:2");
    try testing.expectEqual(@as(u32, 1), a.card());
    try testing.expect(!a.contains("x"));
    try a.add(alloc, "x", "n:4"); // fresh tag revives
    try testing.expectEqual(@as(u32, 2), a.card());
    const removed = try a.remove(alloc, "y");
    defer {
        for (removed) |t| alloc.free(t);
        alloc.free(removed);
    }
    try testing.expectEqual(@as(u32, 1), a.card());
    var b = OrSet.init();
    defer b.deinit(alloc);
    try b.add(alloc, "z", "n:9");
    try a.merge(alloc, &b);
    try testing.expectEqual(@as(u32, 2), a.card()); // x, z
}
