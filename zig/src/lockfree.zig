//! Lock-free queues (hand-built).
//!
//! * `MpmcQueue(T)` — bounded multi-producer / multi-consumer ring in the
//!   style of Dmitry Vyukov's bounded MPMC queue: each slot carries a
//!   sequence number, producers claim slots with an atomic fetch-add on
//!   `enqueue_pos`, consumers claim with `dequeue_pos`. No locks anywhere.
//! * `SpscRing(T)` — bounded single-producer / single-consumer ring with
//!   plain atomic head/tail indices.
//!
//! Both are used by the actor mailboxes (MPSC in practice) and the
//! scheduler's per-worker deques use them for cross-thread handoff.

const std = @import("std");
const testing = std.testing;

/// Bounded MPMC queue. Capacity must be a power of two.
pub fn MpmcQueue(comptime T: type) type {
    return struct {
        const Self = @This();

        const Cell = struct {
            sequence: std.atomic.Value(usize),
            data: T = undefined,
        };

        cells: []Cell,
        mask: usize,
        // Cache-line aligned: producers and consumers hammer these
        // from different cores; sharing a line would ping-pong it.
        enqueue_pos: std.atomic.Value(usize) align(64) = .init(0),
        dequeue_pos: std.atomic.Value(usize) align(64) = .init(0),
        allocator: std.mem.Allocator,

        pub fn init(allocator: std.mem.Allocator, cap: usize) !Self {
            // Runtime check, not a debug assert: in ReleaseFast a
            // cap of 0 underflowed `cap - 1` and a non-power-of-two
            // silently corrupted the ring indexing. Cap 1 is also
            // rejected: Vyukov sequence numbers cannot distinguish
            // full from empty in a single cell (a second push
            // overwrites the first, proven by the cap-1 test).
            if (cap < 2 or (cap & (cap - 1)) != 0) return error.InvalidCapacity;
            const cells = try allocator.alloc(Cell, cap);
            for (cells, 0..) |*cell, i| {
                cell.sequence = std.atomic.Value(usize).init(i);
            }
            return .{
                .cells = cells,
                .mask = cap - 1,
                .allocator = allocator,
            };
        }

        pub fn deinit(self: *Self) void {
            self.allocator.free(self.cells);
        }

        pub fn capacity(self: *const Self) usize {
            return self.cells.len;
        }

        /// Non-blocking push. Returns false when the queue is full.
        /// Position arithmetic is wrapping: after 2^64 operations the
        /// counters wrap, and checked subtraction/casts would panic
        /// in safe build modes. The signed difference of two wrapped
        /// sequence numbers is still correct because live positions
        /// are always within `capacity` of each other.
        pub fn tryPush(self: *Self, value: T) bool {
            var pos = self.enqueue_pos.load(.monotonic);
            while (true) {
                const cell = &self.cells[pos & self.mask];
                const seq = cell.sequence.load(.acquire);
                const diff: isize = @bitCast(seq -% pos);
                if (diff == 0) {
                    if (self.enqueue_pos.cmpxchgWeak(pos, pos +% 1, .monotonic, .monotonic)) |actual| {
                        pos = actual;
                        continue;
                    }
                    cell.data = value;
                    cell.sequence.store(pos +% 1, .release);
                    return true;
                }
                if (diff < 0) return false; // full
                pos = self.enqueue_pos.load(.monotonic);
            }
        }

        /// Non-blocking pop. Returns null when the queue is empty.
        pub fn tryPop(self: *Self) ?T {
            var pos = self.dequeue_pos.load(.monotonic);
            while (true) {
                const cell = &self.cells[pos & self.mask];
                const seq = cell.sequence.load(.acquire);
                const diff: isize = @bitCast(seq -% (pos +% 1));
                if (diff == 0) {
                    if (self.dequeue_pos.cmpxchgWeak(pos, pos +% 1, .monotonic, .monotonic)) |actual| {
                        pos = actual;
                        continue;
                    }
                    const value = cell.data;
                    cell.sequence.store(pos +% self.mask +% 1, .release);
                    return value;
                }
                if (diff < 0) return null; // empty
                pos = self.dequeue_pos.load(.monotonic);
            }
        }

        pub fn approxLen(self: *const Self) usize {
            const e = self.enqueue_pos.load(.monotonic);
            const d = self.dequeue_pos.load(.monotonic);
            return e -% d;
        }
    };
}

/// Bounded SPSC ring. Capacity must be a power of two.
pub fn SpscRing(comptime T: type) type {
    return struct {
        const Self = @This();

        slots: []T,
        mask: usize,
        // Producer-owned cache line: tail plus the producer's cached
        // view of head, so tryPush only touches the consumer's line
        // when the ring actually looks full.
        tail: std.atomic.Value(usize) align(64) = .init(0),
        cached_head: usize = 0,
        // Consumer-owned cache line: head plus cached tail.
        head: std.atomic.Value(usize) align(64) = .init(0),
        cached_tail: usize = 0,
        allocator: std.mem.Allocator,

        pub fn init(allocator: std.mem.Allocator, cap: usize) !Self {
            if (cap == 0 or (cap & (cap - 1)) != 0) return error.InvalidCapacity;
            return .{
                .slots = try allocator.alloc(T, cap),
                .mask = cap - 1,
                .allocator = allocator,
            };
        }

        pub fn deinit(self: *Self) void {
            self.allocator.free(self.slots);
        }

        /// Wrapping arithmetic throughout: head/tail wrap after
        /// 2^64 operations and checked subtraction would panic in
        /// safe build modes; tail -% head stays the true length
        /// because it is always <= capacity.
        pub fn tryPush(self: *Self, value: T) bool {
            const tail = self.tail.load(.monotonic);
            if (tail -% self.cached_head >= self.slots.len) {
                self.cached_head = self.head.load(.acquire);
                if (tail -% self.cached_head >= self.slots.len) return false; // full
            }
            self.slots[tail & self.mask] = value;
            self.tail.store(tail +% 1, .release);
            return true;
        }

        pub fn tryPop(self: *Self) ?T {
            const head = self.head.load(.monotonic);
            if (head == self.cached_tail) {
                self.cached_tail = self.tail.load(.acquire);
                if (head == self.cached_tail) return null; // empty
            }
            const value = self.slots[head & self.mask];
            self.head.store(head +% 1, .release);
            return value;
        }

        pub fn len(self: *const Self) usize {
            return self.tail.load(.monotonic) -% self.head.load(.monotonic);
        }
    };
}

test "mpmc queue: single producer/consumer round trip" {
    var q = try MpmcQueue(u32).init(testing.allocator, 64);
    defer q.deinit();
    try testing.expect(q.tryPop() == null);
    try testing.expect(q.tryPush(1));
    try testing.expect(q.tryPush(2));
    try testing.expectEqual(@as(?u32, 1), q.tryPop());
    try testing.expectEqual(@as(?u32, 2), q.tryPop());
    try testing.expect(q.tryPop() == null);
}

test "mpmc queue: full then drains" {
    var q = try MpmcQueue(u32).init(testing.allocator, 4);
    defer q.deinit();
    try testing.expect(q.tryPush(10));
    try testing.expect(q.tryPush(11));
    try testing.expect(q.tryPush(12));
    try testing.expect(q.tryPush(13));
    try testing.expect(!q.tryPush(14)); // full
    try testing.expectEqual(@as(?u32, 10), q.tryPop());
    try testing.expect(q.tryPush(14));
}

test "mpmc queue: multi-producer push, single-consumer drain" {
    const producers = 4;
    const per_producer = 1000;
    var q = try MpmcQueue(u32).init(testing.allocator, 1024);
    defer q.deinit();

    const Ctx = struct {
        queue: *MpmcQueue(u32),
        base: u32,
        fn run(ctx: *@This()) void {
            var i: u32 = 0;
            while (i < per_producer) : (i += 1) {
                // spin until there is room; the queue is bounded
                while (!ctx.queue.tryPush(ctx.base + i)) {
                    std.Thread.yield() catch {};
                }
            }
        }
    };

    var ctxs: [producers]Ctx = undefined;
    var threads: [producers]std.Thread = undefined;
    for (0..producers) |i| {
        ctxs[i] = .{ .queue = &q, .base = @as(u32, @intCast(i * per_producer)) };
        threads[i] = try std.Thread.spawn(.{}, Ctx.run, .{&ctxs[i]});
    }
    var seen = std.AutoHashMap(u32, void).init(testing.allocator);
    defer seen.deinit();
    var drained: usize = 0;
    while (drained < producers * per_producer) {
        if (q.tryPop()) |v| {
            try seen.put(v, {});
            drained += 1;
        } else {
            std.Thread.yield() catch {};
        }
    }
    for (threads) |t| t.join();
    try testing.expectEqual(producers * per_producer, seen.count());
}

test "spsc ring: round trip and wraparound" {
    var r = try SpscRing(u64).init(testing.allocator, 8);
    defer r.deinit();
    for (0..100) |i| {
        try testing.expect(r.tryPush(@as(u64, @intCast(i))));
        try testing.expectEqual(@as(?u64, @intCast(i)), r.tryPop());
    }
    try testing.expect(r.tryPop() == null);
    // fill to capacity
    for (0..8) |i| try testing.expect(r.tryPush(@as(u64, @intCast(i))));
    try testing.expect(!r.tryPush(99));
    try testing.expectEqual(@as(usize, 8), r.len());
}

test "queues: cap 0/1 and non-power-of-two rejected (mpmc), spsc cap 1 works" {
    // Helium audit: capacity was only debug-asserted, so ReleaseFast
    // accepted cap 0 (mask underflow) and non-powers of two (ring
    // index corruption). Both must be a clean error in every mode.
    try testing.expectError(error.InvalidCapacity, MpmcQueue(u32).init(testing.allocator, 0));
    try testing.expectError(error.InvalidCapacity, MpmcQueue(u32).init(testing.allocator, 3));
    try testing.expectError(error.InvalidCapacity, MpmcQueue(u32).init(testing.allocator, 6));
    try testing.expectError(error.InvalidCapacity, SpscRing(u32).init(testing.allocator, 0));
    try testing.expectError(error.InvalidCapacity, SpscRing(u32).init(testing.allocator, 5));

    try testing.expectError(error.InvalidCapacity, MpmcQueue(u32).init(testing.allocator, 1));
    var q = try MpmcQueue(u32).init(testing.allocator, 2);
    defer q.deinit();
    try testing.expect(q.tryPush(7));
    try testing.expect(q.tryPush(8));
    try testing.expect(!q.tryPush(9)); // full at capacity 2
    try testing.expectEqual(@as(?u32, 7), q.tryPop());
    try testing.expectEqual(@as(?u32, 8), q.tryPop());
    try testing.expect(q.tryPop() == null);

    var r = try SpscRing(u32).init(testing.allocator, 1);
    defer r.deinit();
    try testing.expect(r.tryPush(9));
    try testing.expect(!r.tryPush(10));
    try testing.expectEqual(@as(?u32, 9), r.tryPop());
    try testing.expect(r.tryPop() == null);
}
