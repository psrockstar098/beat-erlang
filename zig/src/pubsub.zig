//! Pub/sub broker (docs/protocol.md): exact + glob-pattern
//! subscriptions, at-most-once delivery, no persistence.
//! Cross-node forwarding lives in gossip.zig: it calls publish()
//! here for remote messages and announces this node's channels
//! so CHANNELS can merge peers' channels (remote registry
//! below). One publish delivers at most one copy per subscriber
//! even when an exact and a pattern subscription both match.
//!
//! The broker knows nothing about sockets. A subscriber is a
//! callback triple:
//!   deliver(ctx, channel, msg) -> bool queued
//!   retain(ctx) / release(ctx)   (optional; refcount hooks)
//! publish() snapshots the channel's subscriber list under the
//! broker mutex, retains each, then delivers WITHOUT the mutex
//! (delivery appends to a connection's out queue and may wake a
//! reactor; holding the broker lock across that would serialize
//! publishers behind the slowest subscriber's queue lock) and
//! releases each. The connection layer (event_loop.zig) makes
//! its per-subscription context refcounted, so a connection
//! closing mid-publish cannot free the context under a
//! publisher: unsubscribe removes it from the broker (no new
//! snapshots see it) and drops the broker's reference; an
//! in-flight publish holds its own.
//!
//! Memory: channels and subscriber lists allocate only when a
//! subscription exists. A channel entry is removed when its
//! last subscriber leaves, so channel churn cannot grow the
//! map without bound. Subscriber count per channel is bounded
//! by live connections; delivery queues are bounded by the
//! connection layer (slow subscribers drop, see event_loop).

const std = @import("std");
const sys = @import("sys.zig");

pub const Subscriber = struct {
    ctx: *anyopaque,
    deliver_fn: *const fn (ctx: *anyopaque, channel: []const u8, msg: []const u8) bool,
    retain_fn: ?*const fn (ctx: *anyopaque) void = null,
    release_fn: ?*const fn (ctx: *anyopaque) void = null,
    /// Connection identity for exact+pattern dedupe: one
    /// connection may hold several SubCtx (one per subscribe),
    /// so ctx alone does not identify the connection. 0 = use
    /// ctx identity.
    conn_id: u64 = 0,

    fn retain(self: Subscriber) void {
        if (self.retain_fn) |f| f(self.ctx);
    }
    fn release(self: Subscriber) void {
        if (self.release_fn) |f| f(self.ctx);
    }
    fn same(self: Subscriber, other: Subscriber) bool {
        if (self.deliver_fn != other.deliver_fn) return false;
        if (self.conn_id != 0 and other.conn_id != 0)
            return self.conn_id == other.conn_id;
        return self.ctx == other.ctx;
    }
};

/// Node-local broker: at-most-once, no persistence. Cross-node
/// forwarding is gossip.zig's job, not the broker's.
pub const Broker = struct {
    mutex: sys.Mutex = .{},
    channels: std.StringHashMap(std.ArrayList(Subscriber)),
    /// Glob-pattern subscriptions, keyed by pattern text.
    patterns: std.StringHashMap(std.ArrayList(Subscriber)),
    /// Pattern index by literal-prefix bucket: key is the
    /// first up-to-16 literal bytes of the pattern (empty =
    /// starts with a wildcard, always a candidate), value is
    /// the pattern texts in that bucket (borrowed from the
    /// `patterns` map keys; removed before those keys free).
    /// Publish checks buckets channel[0..k] for k=0..16 instead
    /// of glob-matching every pattern on the node — with 1000
    /// patterns a non-matching publish was ~1000 glob scans.
    pattern_index: std.StringHashMap(std.ArrayList([]const u8)),
    /// Peers' announced channels, per announcing node id, for
    /// CHANNELS merging. Entries expire (see announceRemote);
    /// a peer that goes silent drops out of CHANNELS.
    remote: std.StringHashMap(RemoteChannels),

    pub const RemoteChannels = struct {
        channels: std.ArrayList([]u8) = .empty,
        expiry_ms: i64 = 0,

        fn deinit(self: *RemoteChannels, allocator: std.mem.Allocator) void {
            for (self.channels.items) |ch| allocator.free(ch);
            self.channels.deinit(allocator);
        }
    };

    pub fn init(allocator: std.mem.Allocator) Broker {
        return .{
            .channels = std.StringHashMap(std.ArrayList(Subscriber)).init(allocator),
            .patterns = std.StringHashMap(std.ArrayList(Subscriber)).init(allocator),
            .pattern_index = std.StringHashMap(std.ArrayList([]const u8)).init(allocator),
            .remote = std.StringHashMap(RemoteChannels).init(allocator),
        };
    }

    pub fn deinit(self: *Broker, allocator: std.mem.Allocator) void {
        var iit = self.pattern_index.iterator();
        while (iit.next()) |e| {
            e.value_ptr.deinit(allocator);
            allocator.free(e.key_ptr.*);
        }
        self.pattern_index.deinit();
        deinitSubMap(&self.channels, allocator);
        deinitSubMap(&self.patterns, allocator);
        var rit = self.remote.iterator();
        while (rit.next()) |e| {
            e.value_ptr.deinit(allocator);
            allocator.free(e.key_ptr.*);
        }
        self.remote.deinit();
    }

    fn deinitSubMap(
        map: *std.StringHashMap(std.ArrayList(Subscriber)),
        allocator: std.mem.Allocator,
    ) void {
        var it = map.iterator();
        while (it.next()) |e| {
            for (e.value_ptr.items) |sub| sub.release();
            e.value_ptr.deinit(allocator);
            allocator.free(e.key_ptr.*);
        }
        map.deinit();
    }

    /// Subscribe `sub` to `channel`. Idempotent per (channel,
    /// subscriber): subscribing twice is one subscription and
    /// one copy of each message (protocol spec). Returns true
    /// when a new subscription was added. The broker retains
    /// `sub` for as long as the subscription lives.
    pub fn subscribe(
        self: *Broker,
        allocator: std.mem.Allocator,
        channel: []const u8,
        sub: Subscriber,
    ) !bool {
        return self.subscribeIn(&self.channels, allocator, channel, sub, false);
    }

    /// PSUBSCRIBE: same idempotence/retention as subscribe(),
    /// keyed by glob pattern.
    pub fn subscribePattern(
        self: *Broker,
        allocator: std.mem.Allocator,
        pattern: []const u8,
        sub: Subscriber,
    ) !bool {
        return self.subscribeIn(&self.patterns, allocator, pattern, sub, true);
    }

    fn subscribeIn(
        self: *Broker,
        map: *std.StringHashMap(std.ArrayList(Subscriber)),
        allocator: std.mem.Allocator,
        channel: []const u8,
        sub: Subscriber,
        is_pattern: bool,
    ) !bool {
        self.mutex.lock();
        defer self.mutex.unlock();
        const gop = try map.getOrPut(channel);
        if (!gop.found_existing) {
            gop.key_ptr.* = allocator.dupe(u8, channel) catch |err| {
                _ = map.remove(channel);
                return err;
            };
            gop.value_ptr.* = .empty;
            if (is_pattern) {
                self.indexAdd(allocator, gop.key_ptr.*) catch |err| {
                    const kv = map.fetchRemove(channel).?;
                    var owned_list = kv.value;
                    owned_list.deinit(allocator);
                    allocator.free(kv.key);
                    return err;
                };
            }
        }
        for (gop.value_ptr.items) |existing| {
            if (existing.same(sub)) return false;
        }
        gop.value_ptr.append(allocator, sub) catch |err| {
            if (gop.value_ptr.items.len == 0) {
                if (is_pattern) self.indexRemove(allocator, gop.key_ptr.*);
                const kv = map.fetchRemove(channel).?;
                var owned_list = kv.value;
                owned_list.deinit(allocator);
                allocator.free(kv.key);
            }
            return err;
        };
        sub.retain();
        return true;
    }

    /// Bucket key for a pattern: first up-to-16 literal bytes
    /// (see pattern_index). Written into `buf`. Wider buckets
    /// keep patterns sharing a short prefix ("news:tech:*" vs
    /// "news:sport:*") from scanning each other on every publish.
    fn bucketKey(pattern: []const u8, buf: *[16]u8) []const u8 {
        var n: usize = 0;
        var i: usize = 0;
        while (i < pattern.len and n < 16) {
            const c = pattern[i];
            if (c == '*' or c == '?' or c == '[') break;
            if (c == '\\') {
                if (i + 1 >= pattern.len) break;
                buf[n] = pattern[i + 1];
                n += 1;
                i += 2;
            } else {
                buf[n] = c;
                n += 1;
                i += 1;
            }
        }
        return buf[0..n];
    }

    fn indexAdd(self: *Broker, allocator: std.mem.Allocator, pattern: []const u8) !void {
        var buf: [16]u8 = undefined;
        const key = bucketKey(pattern, &buf);
        const gop = try self.pattern_index.getOrPut(key);
        if (!gop.found_existing) {
            gop.key_ptr.* = allocator.dupe(u8, key) catch |err| {
                _ = self.pattern_index.remove(key);
                return err;
            };
            gop.value_ptr.* = .empty;
        }
        try gop.value_ptr.append(allocator, pattern);
    }

    fn indexRemove(self: *Broker, allocator: std.mem.Allocator, pattern: []const u8) void {
        var buf: [16]u8 = undefined;
        const key = bucketKey(pattern, &buf);
        const list = self.pattern_index.getPtr(key) orelse return;
        for (list.items, 0..) |existing, i| {
            if (existing.ptr == pattern.ptr and existing.len == pattern.len) {
                _ = list.swapRemove(i);
                break;
            }
        }
        if (list.items.len == 0) {
            const kv = self.pattern_index.fetchRemove(key).?;
            var owned_list = kv.value;
            owned_list.deinit(allocator);
            allocator.free(kv.key);
        }
    }

    /// Remove `sub` from `channel` (connection close). Returns
    /// true when a subscription was removed. The broker's
    /// reference is released after unlocking: release may free
    /// the context, and no broker state may be touched after.
    pub fn unsubscribe(
        self: *Broker,
        allocator: std.mem.Allocator,
        channel: []const u8,
        sub: Subscriber,
    ) bool {
        return self.unsubscribeIn(&self.channels, allocator, channel, sub, false);
    }

    pub fn unsubscribePattern(
        self: *Broker,
        allocator: std.mem.Allocator,
        pattern: []const u8,
        sub: Subscriber,
    ) bool {
        return self.unsubscribeIn(&self.patterns, allocator, pattern, sub, true);
    }

    fn unsubscribeIn(
        self: *Broker,
        map: *std.StringHashMap(std.ArrayList(Subscriber)),
        allocator: std.mem.Allocator,
        channel: []const u8,
        sub: Subscriber,
        is_pattern: bool,
    ) bool {
        var removed: ?Subscriber = null;
        {
            self.mutex.lock();
            defer self.mutex.unlock();
            const list = map.getPtr(channel) orelse return false;
            for (list.items, 0..) |existing, i| {
                if (existing.same(sub)) {
                    removed = list.swapRemove(i);
                    break;
                }
            }
            if (removed == null) return false;
            if (list.items.len == 0) {
                const kv = map.fetchRemove(channel).?;
                if (is_pattern) self.indexRemove(allocator, kv.key);
                var owned_list = kv.value;
                owned_list.deinit(allocator);
                allocator.free(kv.key);
            }
        }
        removed.?.release();
        return true;
    }

    /// Deliver `msg` to every current subscriber of `channel`.
    /// Returns how many subscribers queued it (the PUBLISH
    /// reply). A subscriber whose queue is full drops the
    /// message (deliver returns false) and is not counted —
    /// at-most-once, bounded memory, publisher never blocks on
    /// a slow reader beyond its queue lock.
    pub fn publish(
        self: *Broker,
        allocator: std.mem.Allocator,
        channel: []const u8,
        msg: []const u8,
    ) usize {
        // Snapshot under the lock: exact subscribers plus
        // pattern subscribers whose glob matches, deduped by
        // subscriber identity (one copy per connection even
        // when both match — protocol spec). The common fan-out
        // is small: stack snapshot up to 16, heap beyond.
        //
        // Exact subscribers are already deduped within their
        // channel list (subscribeIn), so they copy in bulk —
        // the old per-subscriber dedupe scan made a 10k-sub
        // fan-out O(n^2) (~50M identity checks) before the
        // first delivery. Only pattern-matched subscribers
        // dedupe against the snapshot (exact+pattern and
        // multi-pattern overlaps), and pattern candidates come
        // from the literal-prefix index, not a full glob scan
        // of every pattern on the node.
        var stack_buf: [16]Subscriber = undefined;
        var heap_list: std.ArrayList(Subscriber) = .empty;
        defer heap_list.deinit(allocator);
        var snapshot: []Subscriber = stack_buf[0..0];
        {
            self.mutex.lock();
            defer self.mutex.unlock();
            const exact = self.channels.get(channel);
            const exact_len = if (exact) |list| list.items.len else 0;
            if (exact_len == 0 and self.patterns.count() == 0) return 0;
            var count: usize = 0;
            if (exact) |list| {
                if (exact_len <= stack_buf.len) {
                    @memcpy(stack_buf[0..exact_len], list.items);
                    count = exact_len;
                } else {
                    heap_list.ensureTotalCapacity(allocator, exact_len) catch return 0;
                    heap_list.appendSliceAssumeCapacity(list.items);
                    count = exact_len;
                }
            }
            if (self.patterns.count() > 0) {
                // Dedupe identity set, built lazily once the
                // snapshot is large: the linear identity scan per
                // pattern subscriber made a 10k-subscriber
                // pattern fan-out O(n^2) under the broker mutex.
                // Keyed by (deliver_fn, conn_id); subscribers
                // with conn_id 0 (ctx identity) keep the linear
                // scan, preserving same() semantics exactly.
                var seen: ?std.AutoHashMap(u128, void) = null;
                defer if (seen) |*set| set.deinit();
                const identityKey = struct {
                    fn call(sub: Subscriber) u128 {
                        return (@as(u128, @intFromPtr(sub.deliver_fn)) << 64) |
                            @as(u128, sub.conn_id);
                    }
                }.call;
                // Candidate buckets: pattern bucket keys are the
                // first up-to-16 literal bytes, so a matching
                // pattern sits in bucket channel[0..k] for some
                // k in 0..min(16, channel.len) (k=0: wildcard-led).
                const max_k = @min(16, channel.len);
                var k: usize = 0;
                while (k <= max_k) : (k += 1) {
                    const bucket = self.pattern_index.get(channel[0..k]) orelse continue;
                    for (bucket.items) |pattern| {
                        if (!globMatch(pattern, channel)) continue;
                        const list = self.patterns.get(pattern) orelse continue;
                        for (list.items) |sub| {
                            const taken = if (heap_list.items.len > 0) heap_list.items else stack_buf[0..count];
                            if (sub.conn_id != 0 and count >= 64) {
                                if (seen == null) {
                                    seen = std.AutoHashMap(u128, void).init(allocator);
                                    for (taken) |existing| {
                                        if (existing.conn_id != 0)
                                            seen.?.put(identityKey(existing), {}) catch {};
                                    }
                                }
                                if (seen.?.contains(identityKey(sub))) continue;
                                // A conn_id-0 entry with the same
                                // ctx still dedupes via same().
                                var dup = false;
                                for (taken) |existing| {
                                    if (existing.conn_id == 0 and existing.same(sub)) {
                                        dup = true;
                                        break;
                                    }
                                }
                                if (dup) continue;
                                seen.?.put(identityKey(sub), {}) catch {};
                            } else {
                                var dup = false;
                                for (taken) |existing| {
                                    if (existing.same(sub)) {
                                        dup = true;
                                        break;
                                    }
                                }
                                if (dup) continue;
                                if (seen) |*set| {
                                    if (sub.conn_id != 0)
                                        set.put(identityKey(sub), {}) catch {};
                                }
                            }
                            if (heap_list.items.len > 0 or count == stack_buf.len) {
                                if (heap_list.items.len == 0) {
                                    heap_list.appendSlice(allocator, stack_buf[0..count]) catch break;
                                }
                                heap_list.append(allocator, sub) catch break;
                            } else {
                                stack_buf[count] = sub;
                            }
                            count += 1;
                        }
                    }
                }
            }
            snapshot = if (heap_list.items.len > 0)
                heap_list.items
            else
                stack_buf[0..count];
            for (snapshot) |sub| sub.retain();
        }
        var queued: usize = 0;
        for (snapshot) |sub| {
            if (sub.deliver_fn(sub.ctx, channel, msg)) queued += 1;
            sub.release();
        }
        return queued;
    }

    /// Channel names with at least one subscriber, duped.
    /// Caller frees every name and the slice. (Protocol v2
    /// CHANNELS merges these with v2 subscription channels.)
    pub fn channelNames(self: *Broker, allocator: std.mem.Allocator) ![][]u8 {
        self.mutex.lock();
        defer self.mutex.unlock();
        var out: std.ArrayList([]u8) = .empty;
        errdefer {
            for (out.items) |name| allocator.free(name);
            out.deinit(allocator);
        }
        var it = self.channels.keyIterator();
        while (it.next()) |key| {
            try out.append(allocator, try allocator.dupe(u8, key.*));
        }
        return out.toOwnedSlice(allocator);
    }

    pub fn subscriberCount(self: *Broker, channel: []const u8) usize {
        self.mutex.lock();
        defer self.mutex.unlock();
        const list = self.channels.get(channel) orelse return 0;
        return list.items.len;
    }

    /// CHANNELS: distinct channels with at least one exact
    /// subscriber — this node's plus peers' unexpired announced
    /// channels — filtered by `pattern` (null = all), sorted
    /// bytewise. Appends owned dupes to `out`; caller frees
    /// each item. Pattern subscriptions never create channels.
    pub fn channelsInto(
        self: *Broker,
        allocator: std.mem.Allocator,
        pattern: ?[]const u8,
        now_ms: i64,
        out: *std.ArrayList([]u8),
    ) !void {
        self.mutex.lock();
        defer self.mutex.unlock();
        var seen = std.StringHashMap(void).init(allocator);
        defer seen.deinit();
        var it = self.channels.keyIterator();
        while (it.next()) |key| {
            if (pattern) |pat| {
                if (!globMatch(pat, key.*)) continue;
            }
            try seen.put(key.*, {});
        }
        var rit = self.remote.valueIterator();
        while (rit.next()) |remote| {
            if (remote.expiry_ms <= now_ms) continue;
            for (remote.channels.items) |ch| {
                if (pattern) |pat| {
                    if (!globMatch(pat, ch)) continue;
                }
                try seen.put(ch, {});
            }
        }
        var kit = seen.keyIterator();
        while (kit.next()) |key| {
            const owned = try allocator.dupe(u8, key.*);
            out.append(allocator, owned) catch |err| {
                allocator.free(owned);
                return err;
            };
        }
        std.mem.sort([]u8, out.items, {}, struct {
            fn lt(_: void, a: []u8, b: []u8) bool {
                return std.mem.order(u8, a, b) == .lt;
            }
        }.lt);
    }

    /// This node's exact-subscription channels (owned dupes,
    /// caller frees each), for gossip announcement.
    pub fn localChannels(
        self: *Broker,
        allocator: std.mem.Allocator,
        out: *std.ArrayList([]u8),
    ) !void {
        self.mutex.lock();
        defer self.mutex.unlock();
        var it = self.channels.keyIterator();
        while (it.next()) |key| {
            const owned = try allocator.dupe(u8, key.*);
            out.append(allocator, owned) catch |err| {
                allocator.free(owned);
                return err;
            };
        }
    }

    /// Replace peer `node`'s announced channel set (gossip
    /// SUBS). The set expires at `expiry_ms`; a silent peer's
    /// channels leave CHANNELS then. Bounded by the caller
    /// (gossip caps channels per announcement).
    pub fn announceRemote(
        self: *Broker,
        allocator: std.mem.Allocator,
        node: []const u8,
        channels: []const []const u8,
        expiry_ms: i64,
    ) !void {
        // Dupe everything before taking the lock.
        var owned: std.ArrayList([]u8) = .empty;
        errdefer {
            for (owned.items) |ch| allocator.free(ch);
            owned.deinit(allocator);
        }
        for (channels) |ch| {
            const copy = try allocator.dupe(u8, ch);
            owned.append(allocator, copy) catch |err| {
                allocator.free(copy);
                return err;
            };
        }
        self.mutex.lock();
        defer self.mutex.unlock();
        const gop = try self.remote.getOrPut(node);
        if (!gop.found_existing) {
            gop.key_ptr.* = allocator.dupe(u8, node) catch |err| {
                _ = self.remote.remove(node);
                return err;
            };
            gop.value_ptr.* = .{};
        }
        gop.value_ptr.deinit(allocator);
        gop.value_ptr.* = .{ .channels = owned, .expiry_ms = expiry_ms };
        owned = .empty; // ownership moved
    }
};

/// Glob match for PSUBSCRIBE patterns / CHANNELS filter
/// (docs/protocol.md): `*` any run, `?` one byte, `[abc]` /
/// `[a-z]` / `[^abc]` byte class, `\\` escapes the next byte.
/// Iterative with star backtracking; patterns and channels are
/// at most 256 bytes, so the worst case is small and bounded.
pub fn globMatch(pattern: []const u8, text: []const u8) bool {
    var p: usize = 0;
    var t: usize = 0;
    var star_p: ?usize = null;
    var star_t: usize = 0;
    while (t < text.len) {
        if (p < pattern.len) {
            const pc = pattern[p];
            if (pc == '*') {
                star_p = p;
                star_t = t;
                p += 1;
                continue;
            }
            if (matchOne(pattern, p, text[t])) |next_p| {
                p = next_p;
                t += 1;
                continue;
            }
        }
        if (star_p) |sp| {
            // Let the last star swallow one more byte.
            p = sp + 1;
            star_t += 1;
            t = star_t;
            continue;
        }
        return false;
    }
    while (p < pattern.len and pattern[p] == '*') p += 1;
    return p == pattern.len;
}

/// Match one pattern unit at `p` against byte `ch`; returns the
/// pattern index just past the unit, or null on no match.
/// Assumes a valid pattern (validPattern); an unterminated `[`
/// simply never matches.
fn matchOne(pattern: []const u8, p: usize, ch: u8) ?usize {
    switch (pattern[p]) {
        '?' => return p + 1,
        '\\' => {
            if (p + 1 >= pattern.len) return null;
            return if (pattern[p + 1] == ch) p + 2 else null;
        },
        '[' => {
            var i = p + 1;
            var negate = false;
            if (i < pattern.len and pattern[i] == '^') {
                negate = true;
                i += 1;
            }
            var matched = false;
            var first = true;
            while (i < pattern.len and (pattern[i] != ']' or first)) {
                first = false;
                if (pattern[i] == '\\' and i + 1 < pattern.len) {
                    if (pattern[i + 1] == ch) matched = true;
                    i += 2;
                } else if (i + 2 < pattern.len and pattern[i + 1] == '-' and
                    pattern[i + 2] != ']')
                {
                    if (ch >= pattern[i] and ch <= pattern[i + 2])
                        matched = true;
                    i += 3;
                } else {
                    if (pattern[i] == ch) matched = true;
                    i += 1;
                }
            }
            if (i >= pattern.len) return null; // unterminated
            return if (matched != negate) i + 1 else null;
        },
        else => return if (pattern[p] == ch) p + 1 else null,
    }
}

/// Pattern syntax check (docs/protocol.md): unterminated `[`
/// or trailing `\\` is invalid. Token rules (printable,
/// 1-256) are checked by the caller.
pub fn validPattern(pattern: []const u8) bool {
    var i: usize = 0;
    while (i < pattern.len) : (i += 1) {
        switch (pattern[i]) {
            '\\' => {
                if (i + 1 >= pattern.len) return false;
                i += 1;
            },
            '[' => {
                i += 1;
                if (i < pattern.len and pattern[i] == '^') i += 1;
                var first = true;
                while (i < pattern.len and (pattern[i] != ']' or first)) {
                    first = false;
                    if (pattern[i] == '\\') i += 1;
                    i += 1;
                }
                if (i >= pattern.len) return false;
            },
            else => {},
        }
    }
    return true;
}

const testing = std.testing;

const FakeSub = struct {
    received: std.ArrayList([]u8) = .empty,
    refs: usize = 1, // owner's reference
    accept: bool = true,

    fn deliver(ctx: *anyopaque, channel: []const u8, msg: []const u8) bool {
        const self: *FakeSub = @ptrCast(@alignCast(ctx));
        if (!self.accept) return false;
        const text = std.fmt.allocPrint(testing.allocator, "{s} {s}", .{ channel, msg }) catch return false;
        self.received.append(testing.allocator, text) catch {
            testing.allocator.free(text);
            return false;
        };
        return true;
    }
    fn retain(ctx: *anyopaque) void {
        const self: *FakeSub = @ptrCast(@alignCast(ctx));
        self.refs += 1;
    }
    fn release(ctx: *anyopaque) void {
        const self: *FakeSub = @ptrCast(@alignCast(ctx));
        self.refs -= 1;
    }
    fn subscriber(self: *FakeSub) Subscriber {
        return .{ .ctx = self, .deliver_fn = deliver, .retain_fn = retain, .release_fn = release };
    }
    fn deinit(self: *FakeSub) void {
        for (self.received.items) |m| testing.allocator.free(m);
        self.received.deinit(testing.allocator);
    }
};

test "pubsub: subscribe idempotent, publish counts queued, unsubscribe stops delivery" {
    const alloc = testing.allocator;
    var broker = Broker.init(alloc);
    defer broker.deinit(alloc);
    var a = FakeSub{};
    defer a.deinit();
    var b = FakeSub{ .accept = false }; // slow/full queue: drops
    defer b.deinit();

    try testing.expectEqual(@as(usize, 0), broker.publish(alloc, "news", "hi"));
    try testing.expect(try broker.subscribe(alloc, "news", a.subscriber()));
    // Idempotent: second subscribe is not a second subscription.
    try testing.expect(!try broker.subscribe(alloc, "news", a.subscriber()));
    try testing.expect(try broker.subscribe(alloc, "news", b.subscriber()));
    try testing.expect(try broker.subscribe(alloc, "sports", a.subscriber()));
    try testing.expectEqual(@as(usize, 2), broker.subscriberCount("news"));

    // b drops (queue full): counted only a, one copy despite
    // the double subscribe.
    try testing.expectEqual(@as(usize, 1), broker.publish(alloc, "news", "hello"));
    try testing.expectEqual(@as(usize, 1), a.received.items.len);
    try testing.expectEqualStrings("news hello", a.received.items[0]);
    try testing.expectEqual(@as(usize, 0), b.received.items.len);

    try testing.expect(broker.unsubscribe(alloc, "news", a.subscriber()));
    try testing.expect(!broker.unsubscribe(alloc, "news", a.subscriber()));
    try testing.expectEqual(@as(usize, 0), broker.publish(alloc, "news", "again"));
    // Other channel unaffected; last unsubscribe frees the entry.
    try testing.expectEqual(@as(usize, 1), broker.publish(alloc, "sports", "goal"));
    try testing.expect(broker.unsubscribe(alloc, "sports", a.subscriber()));
    try testing.expect(broker.unsubscribe(alloc, "news", b.subscriber()));
    try testing.expectEqual(@as(usize, 0), broker.channels.count());
    // Owner reference only: every broker/publish retain released.
    try testing.expectEqual(@as(usize, 1), a.refs);
    try testing.expectEqual(@as(usize, 1), b.refs);
}

test "pubsub: glob match and pattern validation" {
    try testing.expect(globMatch("*", "anything"));
    try testing.expect(globMatch("*", ""));
    try testing.expect(globMatch("news:*", "news:tech"));
    try testing.expect(!globMatch("news:*", "sports:tech"));
    try testing.expect(globMatch("p:*", "p:123"));
    try testing.expect(globMatch("a?c", "abc"));
    try testing.expect(!globMatch("a?c", "ac"));
    try testing.expect(globMatch("[abc]x", "bx"));
    try testing.expect(!globMatch("[abc]x", "dx"));
    try testing.expect(globMatch("[a-z]x", "qx"));
    try testing.expect(globMatch("[^a-z]x", "1x"));
    try testing.expect(!globMatch("[^a-z]x", "qx"));
    try testing.expect(globMatch("a\\*b", "a*b"));
    try testing.expect(!globMatch("a\\*b", "axb"));
    try testing.expect(globMatch("*a*b*", "xxaybzz"));
    try testing.expect(!globMatch("*a*b*", "xxbyazz"));
    try testing.expect(globMatch("[]]x", "]x"));
    try testing.expect(validPattern("news:*"));
    try testing.expect(validPattern("[a-z]"));
    try testing.expect(!validPattern("[a-z"));
    try testing.expect(!validPattern("abc\\"));
    try testing.expect(!validPattern("["));
}

test "pubsub: pattern delivery dedupes exact+pattern, channels merge remote" {
    const alloc = testing.allocator;
    var broker = Broker.init(alloc);
    defer broker.deinit(alloc);
    var a = FakeSub{};
    defer a.deinit();
    var b = FakeSub{};
    defer b.deinit();

    try testing.expect(try broker.subscribe(alloc, "news:tech", a.subscriber()));
    try testing.expect(try broker.subscribePattern(alloc, "news:*", a.subscriber()));
    try testing.expect(try broker.subscribePattern(alloc, "news:*", b.subscriber()));
    // a matches exact + pattern but gets one copy; count is 2.
    try testing.expectEqual(@as(usize, 2), broker.publish(alloc, "news:tech", "hi"));
    try testing.expectEqual(@as(usize, 1), a.received.items.len);
    try testing.expectEqual(@as(usize, 1), b.received.items.len);
    try testing.expectEqual(@as(usize, 0), broker.publish(alloc, "sports", "hi"));

    // CHANNELS: local exact only (pattern creates none), plus
    // unexpired remote announcements, pattern-filtered, sorted.
    try broker.announceRemote(alloc, "node-b", &.{ "news:tech", "p:1", "p:2" }, 10_000);
    try broker.announceRemote(alloc, "node-c", &.{"old:chan"}, 500);
    var chans: std.ArrayList([]u8) = .empty;
    defer {
        for (chans.items) |ch| alloc.free(ch);
        chans.deinit(alloc);
    }
    try broker.channelsInto(alloc, null, 1_000, &chans);
    try testing.expectEqual(@as(usize, 3), chans.items.len);
    try testing.expectEqualStrings("news:tech", chans.items[0]);
    try testing.expectEqualStrings("p:1", chans.items[1]);
    try testing.expectEqualStrings("p:2", chans.items[2]);
    for (chans.items) |ch| alloc.free(ch);
    chans.clearRetainingCapacity();
    try broker.channelsInto(alloc, "p:*", 1_000, &chans);
    try testing.expectEqual(@as(usize, 2), chans.items.len);

    // Unsubscribe pattern stops pattern delivery; exact remains.
    try testing.expect(broker.unsubscribePattern(alloc, "news:*", a.subscriber()));
    try testing.expect(broker.unsubscribePattern(alloc, "news:*", b.subscriber()));
    try testing.expectEqual(@as(usize, 1), broker.publish(alloc, "news:tech", "again"));
    try testing.expectEqual(@as(usize, 2), a.received.items.len);
    try testing.expectEqual(@as(usize, 1), b.received.items.len);
}

test "pubsub: pattern prefix index candidates and removal" {
    const alloc = testing.allocator;
    var broker = Broker.init(alloc);
    defer broker.deinit(alloc);
    var a = FakeSub{};
    defer a.deinit();
    var b = FakeSub{};
    defer b.deinit();
    var c = FakeSub{};
    defer c.deinit();
    var d = FakeSub{};
    defer d.deinit();

    // Distinct literal prefixes, a wildcard-led pattern, an
    // escaped literal, and a short prefix.
    try testing.expect(try broker.subscribePattern(alloc, "news:*", a.subscriber()));
    try testing.expect(try broker.subscribePattern(alloc, "sports:*", b.subscriber()));
    try testing.expect(try broker.subscribePattern(alloc, "*:tech", c.subscriber()));
    try testing.expect(try broker.subscribePattern(alloc, "n\\*x*", d.subscriber()));
    try testing.expect(try broker.subscribePattern(alloc, "ne*", b.subscriber()));

    // news:tech: a (news:), c (*:tech), b (ne*) — not sports.
    try testing.expectEqual(@as(usize, 3), broker.publish(alloc, "news:tech", "hi"));
    try testing.expectEqual(@as(usize, 1), a.received.items.len);
    try testing.expectEqual(@as(usize, 1), b.received.items.len);
    try testing.expectEqual(@as(usize, 1), c.received.items.len);
    try testing.expectEqual(@as(usize, 0), d.received.items.len);
    // Escaped literal prefix bucket finds d only.
    try testing.expectEqual(@as(usize, 1), broker.publish(alloc, "n*x1", "hi"));
    try testing.expectEqual(@as(usize, 1), d.received.items.len);
    // No candidate bucket matches: nobody.
    try testing.expectEqual(@as(usize, 0), broker.publish(alloc, "weather", "hi"));

    // Removing the last subscriber of a pattern removes its
    // index entry; republishing does not resurrect it.
    try testing.expect(broker.unsubscribePattern(alloc, "news:*", a.subscriber()));
    try testing.expectEqual(@as(usize, 2), broker.publish(alloc, "news:tech", "again"));
    try testing.expectEqual(@as(usize, 1), a.received.items.len);
    // Resubscribe after removal re-indexes.
    try testing.expect(try broker.subscribePattern(alloc, "news:*", a.subscriber()));
    try testing.expectEqual(@as(usize, 3), broker.publish(alloc, "news:tech", "third"));
    try testing.expectEqual(@as(usize, 2), a.received.items.len);
}

test "pubsub: large pattern fanout dedupes exact+pattern per connection" {
    const alloc = testing.allocator;
    var broker = Broker.init(alloc);
    // 200 connections, each exact + two matching patterns: the
    // hash-dedupe path (>= 64 snapshot) must still deliver
    // exactly one copy per connection.
    const n = 200;
    const subs = try alloc.alloc(FakeSub, n);
    for (subs) |*sub| sub.* = .{};
    // Broker first: it releases its per-subscription retains
    // into the FakeSubs, so they must outlive broker.deinit.
    defer {
        broker.deinit(alloc);
        for (subs) |*sub| sub.deinit();
        alloc.free(subs);
    }
    for (subs, 0..) |*sub, i| {
        var s = sub.subscriber();
        s.conn_id = @intCast(i + 1);
        try testing.expect(try broker.subscribe(alloc, "news:tech", s));
        try testing.expect(try broker.subscribePattern(alloc, "news:*", s));
        try testing.expect(try broker.subscribePattern(alloc, "news:tech:*", s));
        try testing.expect(try broker.subscribePattern(alloc, "*", s));
    }
    try testing.expectEqual(@as(usize, n), broker.publish(alloc, "news:tech", "hi"));
    for (subs) |*sub| {
        try testing.expectEqual(@as(usize, 1), sub.received.items.len);
        // Owner + one broker retain per subscription (exact +
        // 3 patterns); publish retains are all released.
        try testing.expectEqual(@as(usize, 5), sub.refs);
    }
    // Long-prefix buckets: a pattern sharing only a short
    // prefix must not match, and must still be found when its
    // full literal prefix matches.
    var other = FakeSub{};
    try testing.expect(try broker.subscribePattern(alloc, "news:sport:*", other.subscriber()));
    try testing.expectEqual(@as(usize, n), broker.publish(alloc, "news:tech", "again"));
    try testing.expectEqual(@as(usize, 0), other.received.items.len);
    _ = broker.publish(alloc, "news:sport:final", "goal");
    try testing.expectEqual(@as(usize, 1), other.received.items.len);
    try testing.expect(broker.unsubscribePattern(alloc, "news:sport:*", other.subscriber()));
    other.deinit();
}
