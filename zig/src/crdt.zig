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

/// OOM-safe get-or-insert for owned-string-key maps: reserve
/// capacity and duplicate the key before inserting, so a failed
/// allocation never leaves an uninitialized slot in the map.
/// (Same helper as kv.getOrPutOwned; duplicated here because kv
/// imports crdt, not the other way around.)
fn getOrPutOwned(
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

/// Grow-only counter with one entry per replica.
pub const GCounter = struct {
    entries: std.StringHashMap(i64),
    allocator: std.mem.Allocator,
    cached_total: i64 = 0,

    pub fn init(allocator: std.mem.Allocator) GCounter {
        return .{ .entries = std.StringHashMap(i64).init(allocator), .allocator = allocator };
    }

    pub fn deinit(self: *GCounter) void {
        var it = self.entries.keyIterator();
        while (it.next()) |k| self.allocator.free(k.*);
        self.entries.deinit();
    }

    /// Increment and return this node's new entry value, so callers
    /// that need it for the WAL/replication do not hash the node id
    /// a second time through getEntry.
    pub fn increment(self: *GCounter, node_id: []const u8, delta: i64) !i64 {
        const entry = try getOrPutOwned(i64, &self.entries, self.allocator, node_id, 0);
        entry.* += delta;
        self.cached_total += delta;
        return entry.*;
    }

    /// Idempotent set: the entry becomes max(current, value). This is
    /// what replication and WAL replay use, so a duplicated or replayed
    /// INCR record can never double-count.
    pub fn setEntry(self: *GCounter, node_id: []const u8, value: i64) !void {
        const entry = try getOrPutOwned(i64, &self.entries, self.allocator, node_id, 0);
        if (value > entry.*) {
            self.cached_total += value - entry.*;
            entry.* = value;
        }
    }

    pub fn getEntry(self: *const GCounter, node_id: []const u8) i64 {
        return self.entries.get(node_id) orelse 0;
    }

    /// Merge another counter into this one (per-entry max).
    pub fn merge(self: *GCounter, other: *const GCounter) !void {
        var it = other.entries.iterator();
        while (it.next()) |entry| {
            const mine = try getOrPutOwned(i64, &self.entries, self.allocator, entry.key_ptr.*, 0);
            if (entry.value_ptr.* > mine.*) {
                self.cached_total += entry.value_ptr.* - mine.*;
                mine.* = entry.value_ptr.*;
            }
        }
    }

    pub fn total(self: *const GCounter) i64 {
        return self.cached_total;
    }

    /// Serialize as `node:count,node:count` (used by WAL replay / gossip).
    pub fn serialize(self: *const GCounter, allocator: std.mem.Allocator) ![]u8 {
        var aw: std.Io.Writer.Allocating = .init(allocator);
        errdefer aw.deinit();
        var first = true;
        var it = self.entries.iterator();
        while (it.next()) |entry| {
            if (!first) try aw.writer.writeByte(',');
            first = false;
            try aw.writer.print("{s}:{d}", .{ entry.key_ptr.*, entry.value_ptr.* });
        }
        return aw.toOwnedSlice();
    }

    pub fn deserialize(allocator: std.mem.Allocator, text: []const u8) !GCounter {
        var counter = GCounter.init(allocator);
        errdefer counter.deinit();
        if (text.len == 0) return counter;
        var parts = std.mem.splitScalar(u8, text, ',');
        while (parts.next()) |part| {
            const colon = std.mem.indexOfScalar(u8, part, ':') orelse continue;
            const node = part[0..colon];
            const value = std.fmt.parseInt(i64, part[colon + 1 ..], 10) catch continue;
            const entry = try getOrPutOwned(i64, &counter.entries, allocator, node, 0);
            if (value > entry.*) {
                counter.cached_total += value - entry.*;
                entry.* = value;
            }
        }
        return counter;
    }
};

/// Observed-remove set. Tags are strings (normally `node:seq`).
pub const OrSet = struct {
    pub const TagSet = struct {
        tags: std.StringHashMap(void),
        /// Add tags not tombstoned. Maintained incrementally so
        /// contains() is O(1), not a scan over every historical tag.
        live: usize = 0,
    };

    /// member -> add tags plus their live count
    adds: std.StringHashMap(TagSet),
    /// member -> set of remove tags (tombstones)
    removes: std.StringHashMap(std.StringHashMap(void)),
    allocator: std.mem.Allocator,

    pub fn init(allocator: std.mem.Allocator) OrSet {
        return .{
            .adds = std.StringHashMap(TagSet).init(allocator),
            .removes = std.StringHashMap(std.StringHashMap(void)).init(allocator),
            .allocator = allocator,
        };
    }

    pub fn deinit(self: *OrSet) void {
        var ait = self.adds.iterator();
        while (ait.next()) |entry| {
            self.allocator.free(entry.key_ptr.*);
            var tit = entry.value_ptr.tags.keyIterator();
            while (tit.next()) |t| self.allocator.free(t.*);
            entry.value_ptr.tags.deinit();
        }
        self.adds.deinit();
        deinitTagMap(self.allocator, &self.removes);
    }

    fn deinitTagMap(allocator: std.mem.Allocator, map: *std.StringHashMap(std.StringHashMap(void))) void {
        var it = map.iterator();
        while (it.next()) |entry| {
            allocator.free(entry.key_ptr.*);
            var tags = entry.value_ptr.*;
            var tit = tags.keyIterator();
            while (tit.next()) |t| allocator.free(t.*);
            tags.deinit();
        }
        map.deinit();
    }

    pub fn add(self: *OrSet, member: []const u8, tag: []const u8) !void {
        const tag_set = try getOrPutOwned(
            TagSet,
            &self.adds,
            self.allocator,
            member,
            .{ .tags = std.StringHashMap(void).init(self.allocator) },
        );
        if (tag_set.tags.contains(tag)) return; // already observed
        _ = try getOrPutOwned(void, &tag_set.tags, self.allocator, tag, {});
        const tombstoned = if (self.removes.get(member)) |rtags|
            rtags.contains(tag)
        else
            false;
        if (!tombstoned) tag_set.live += 1;
    }

    /// Remove every tag of `member` that this replica has observed.
    /// Returns the removed tags (caller owns them) so replication can carry
    /// the exact tombstones.
    pub fn remove(self: *OrSet, member: []const u8) ![][]u8 {
        var removed: std.ArrayList([]u8) = .empty;
        errdefer {
            for (removed.items) |t| self.allocator.free(t);
            removed.deinit(self.allocator);
        }
        if (self.adds.getPtr(member)) |tag_set| {
            const tags = &tag_set.tags;
            var tit = tags.keyIterator();
            while (tit.next()) |t| {
                const tag = t.*;
                const owned_tag = try self.allocator.dupe(u8, tag);
                removed.append(self.allocator, owned_tag) catch |err| {
                    self.allocator.free(owned_tag);
                    return err;
                };
                const tombstones = try getOrPutOwned(
                    std.StringHashMap(void),
                    &self.removes,
                    self.allocator,
                    member,
                    std.StringHashMap(void).init(self.allocator),
                );
                _ = try getOrPutOwned(void, tombstones, self.allocator, tag, {});
            }
            // Clear observed adds; unobserved concurrent adds still win.
            var it = tags.keyIterator();
            while (it.next()) |t| self.allocator.free(t.*);
            tags.clearRetainingCapacity();
            tag_set.live = 0;
        }
        return removed.toOwnedSlice(self.allocator);
    }

    /// Tombstone exactly one tag of `member`, leaving its other
    /// tags live. Snapshot load uses this for R lines: the old
    /// load path added the tombstoned tag then called remove(),
    /// which wiped every live tag the member had.
    pub fn removeTag(self: *OrSet, member: []const u8, tag: []const u8) !void {
        const tombstones = try getOrPutOwned(
            std.StringHashMap(void),
            &self.removes,
            self.allocator,
            member,
            std.StringHashMap(void).init(self.allocator),
        );
        if (tombstones.contains(tag)) return;
        _ = try getOrPutOwned(void, tombstones, self.allocator, tag, {});
        if (self.adds.getPtr(member)) |tag_set| {
            if (tag_set.tags.contains(tag) and tag_set.live > 0) {
                tag_set.live -= 1;
            }
        }
    }

    pub fn contains(self: *const OrSet, member: []const u8) bool {
        const tag_set = self.adds.get(member) orelse return false;
        return tag_set.live > 0;
    }

    /// Merge another OR-Set into this one (union of tags, union of tombstones).
    pub fn merge(self: *OrSet, other: *const OrSet) !void {
        try mergeAddTagMap(self.allocator, &self.adds, &other.adds);
        try mergeTagMap(self.allocator, &self.removes, &other.removes);
        // Drop add tags that are now tombstoned, keeping the map small.
        var it = self.adds.iterator();
        while (it.next()) |entry| {
            if (self.removes.get(entry.key_ptr.*)) |rtags| {
                var tit = entry.value_ptr.tags.keyIterator();
                var doomed: std.ArrayList([]const u8) = .empty;
                defer doomed.deinit(self.allocator);
                while (tit.next()) |t| {
                    if (rtags.contains(t.*)) try doomed.append(self.allocator, t.*);
                }
                for (doomed.items) |tag| {
                    _ = entry.value_ptr.tags.remove(tag);
                    self.allocator.free(tag);
                }
            }
            entry.value_ptr.live = entry.value_ptr.tags.count();
        }
    }

    fn mergeAddTagMap(
        allocator: std.mem.Allocator,
        dst: *std.StringHashMap(TagSet),
        src: *const std.StringHashMap(TagSet),
    ) !void {
        var it = src.iterator();
        while (it.next()) |entry| {
            const tag_set = try getOrPutOwned(
                TagSet,
                dst,
                allocator,
                entry.key_ptr.*,
                .{ .tags = std.StringHashMap(void).init(allocator) },
            );
            var tit = entry.value_ptr.tags.keyIterator();
            while (tit.next()) |tag| {
                _ = try getOrPutOwned(void, &tag_set.tags, allocator, tag.*, {});
            }
        }
    }

    fn mergeTagMap(
        allocator: std.mem.Allocator,
        dst: *std.StringHashMap(std.StringHashMap(void)),
        src: *const std.StringHashMap(std.StringHashMap(void)),
    ) !void {
        var it = src.iterator();
        while (it.next()) |entry| {
            const tombstones = try getOrPutOwned(
                std.StringHashMap(void),
                dst,
                allocator,
                entry.key_ptr.*,
                std.StringHashMap(void).init(allocator),
            );
            var tit = entry.value_ptr.keyIterator();
            while (tit.next()) |tag| {
                _ = try getOrPutOwned(void, tombstones, allocator, tag.*, {});
            }
        }
    }

    /// All members currently present.
    pub fn members(self: *const OrSet, allocator: std.mem.Allocator) ![][]u8 {
        var out: std.ArrayList([]u8) = .empty;
        errdefer out.deinit(allocator);
        var it = self.adds.keyIterator();
        while (it.next()) |member| {
            if (self.contains(member.*)) try out.append(allocator, try allocator.dupe(u8, member.*));
        }
        return out.toOwnedSlice(allocator);
    }
};

test "gcounter: concurrent increments merge correctly" {
    const alloc = testing.allocator;
    var a = GCounter.init(alloc);
    defer a.deinit();
    var b = GCounter.init(alloc);
    defer b.deinit();

    _ = try a.increment("node-a", 5);
    _ = try a.increment("node-a", 3);
    _ = try b.increment("node-b", 7);
    _ = try b.increment("node-a", 2); // b saw an older value of node-a

    try a.merge(&b);
    try b.merge(&a);
    try testing.expectEqual(@as(i64, 15), a.total());
    try testing.expectEqual(@as(i64, 15), b.total());

    // Merge is idempotent and commutative.
    try a.merge(&b);
    try testing.expectEqual(@as(i64, 15), a.total());
}

test "gcounter: serialize round trip" {
    const alloc = testing.allocator;
    var a = GCounter.init(alloc);
    defer a.deinit();
    _ = try a.increment("n1", 4);
    _ = try a.increment("n2", 9);
    const text = try a.serialize(alloc);
    defer alloc.free(text);
    var b = try GCounter.deserialize(alloc, text);
    defer b.deinit();
    try testing.expectEqual(@as(i64, 13), b.total());
}

test "orset: add, contains, merge, add-wins over remove" {
    const alloc = testing.allocator;
    var a = OrSet.init(alloc);
    defer a.deinit();
    var b = OrSet.init(alloc);
    defer b.deinit();

    try a.add("x", "node-a:1");
    try a.add("y", "node-a:2");
    try testing.expect(a.contains("x"));
    try testing.expect(!a.contains("z"));

    // b removes x having observed a's add, then a concurrently adds x again.
    try b.merge(&a);
    const removed = try b.remove("x");
    defer {
        for (removed) |t| alloc.free(t);
        alloc.free(removed);
    }
    try testing.expect(!b.contains("x"));
    try a.add("x", "node-a:3"); // concurrent add, new tag b never saw

    try a.merge(&b);
    try b.merge(&a);
    // Add-wins: the new tag survives the remove.
    try testing.expect(a.contains("x"));
    try testing.expect(b.contains("x"));
    try testing.expect(a.contains("y"));

    // A remove that has observed ALL tags really removes the element.
    var c = OrSet.init(alloc);
    defer c.deinit();
    try c.merge(&a);
    const removed2 = try c.remove("x");
    defer {
        for (removed2) |t| alloc.free(t);
        alloc.free(removed2);
    }
    try testing.expect(!c.contains("x"));
}
