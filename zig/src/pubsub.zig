//! Node-local pub/sub broker (docs/protocol.md: PUBLISH reaches
//! subscribers on the same node only, at most once, no
//! persistence, no UNSUBSCRIBE — a subscription lasts until the
//! connection closes).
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

    fn retain(self: Subscriber) void {
        if (self.retain_fn) |f| f(self.ctx);
    }
    fn release(self: Subscriber) void {
        if (self.release_fn) |f| f(self.ctx);
    }
    fn same(self: Subscriber, other: Subscriber) bool {
        return self.ctx == other.ctx and self.deliver_fn == other.deliver_fn;
    }
};

pub const Broker = struct {
    mutex: sys.Mutex = .{},
    channels: std.StringHashMap(std.ArrayList(Subscriber)),

    pub fn init(allocator: std.mem.Allocator) Broker {
        return .{ .channels = std.StringHashMap(std.ArrayList(Subscriber)).init(allocator) };
    }

    pub fn deinit(self: *Broker, allocator: std.mem.Allocator) void {
        var it = self.channels.iterator();
        while (it.next()) |e| {
            for (e.value_ptr.items) |sub| sub.release();
            e.value_ptr.deinit(allocator);
            allocator.free(e.key_ptr.*);
        }
        self.channels.deinit();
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
        self.mutex.lock();
        defer self.mutex.unlock();
        const gop = try self.channels.getOrPut(channel);
        if (!gop.found_existing) {
            gop.key_ptr.* = allocator.dupe(u8, channel) catch |err| {
                _ = self.channels.remove(channel);
                return err;
            };
            gop.value_ptr.* = .empty;
        }
        for (gop.value_ptr.items) |existing| {
            if (existing.same(sub)) return false;
        }
        try gop.value_ptr.append(allocator, sub);
        sub.retain();
        return true;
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
        var removed: ?Subscriber = null;
        {
            self.mutex.lock();
            defer self.mutex.unlock();
            const list = self.channels.getPtr(channel) orelse return false;
            for (list.items, 0..) |existing, i| {
                if (existing.same(sub)) {
                    removed = list.swapRemove(i);
                    break;
                }
            }
            if (removed == null) return false;
            if (list.items.len == 0) {
                const kv = self.channels.fetchRemove(channel).?;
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
        // Snapshot under the lock. The common fan-out is small:
        // stack snapshot up to 16 subscribers, heap beyond.
        var stack_buf: [16]Subscriber = undefined;
        var heap_buf: ?[]Subscriber = null;
        defer if (heap_buf) |b| allocator.free(b);
        var snapshot: []Subscriber = undefined;
        {
            self.mutex.lock();
            defer self.mutex.unlock();
            const list = self.channels.get(channel) orelse return 0;
            if (list.items.len == 0) return 0;
            if (list.items.len <= stack_buf.len) {
                @memcpy(stack_buf[0..list.items.len], list.items);
                snapshot = stack_buf[0..list.items.len];
            } else {
                heap_buf = allocator.dupe(Subscriber, list.items) catch return 0;
                snapshot = heap_buf.?;
            }
            for (snapshot) |sub| sub.retain();
        }
        var queued: usize = 0;
        for (snapshot) |sub| {
            if (sub.deliver_fn(sub.ctx, channel, msg)) queued += 1;
            sub.release();
        }
        return queued;
    }

    pub fn subscriberCount(self: *Broker, channel: []const u8) usize {
        self.mutex.lock();
        defer self.mutex.unlock();
        const list = self.channels.get(channel) orelse return 0;
        return list.items.len;
    }
};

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
