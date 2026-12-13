//! Work-stealing scheduler (hand-built).
//!
//! N worker threads, each with its own deque (mutex-guarded ArrayList
//! used as a stack for the owner, queue for thieves). Owners pop from
//! the back (LIFO, cache-friendly); thieves steal half of a victim's
//! deque from the front. A worker with an empty deque tries every other
//! worker in turn before sleeping briefly. `steals` counts real steals
//! so tests can prove stealing happened instead of trusting a comment.

const std = @import("std");
const sys = @import("sys.zig");
const testing = std.testing;

pub const Task = struct {
    run: *const fn (ctx: *anyopaque) void,
    ctx: *anyopaque,
};

const Worker = struct {
    deque: std.ArrayList(Task),
    allocator: std.mem.Allocator,
    mutex: sys.Mutex = .{},

    fn popBack(self: *Worker) ?Task {
        self.mutex.lock();
        defer self.mutex.unlock();
        return self.deque.pop();
    }

    fn pushBack(self: *Worker, task: Task) !void {
        self.mutex.lock();
        defer self.mutex.unlock();
        try self.deque.append(self.allocator, task);
    }

    /// Steal up to half of this worker's deque from the front.
    /// Capacity in `out` is reserved up front so the appends below
    /// cannot fail mid-steal (a failed append after removing a task
    /// from the deque would lose that task).
    fn stealHalf(self: *Worker, out: *std.ArrayList(Task)) usize {
        self.mutex.lock();
        defer self.mutex.unlock();
        const n = self.deque.items.len / 2;
        if (n == 0) return 0;
        out.ensureTotalCapacity(self.allocator, out.items.len + n) catch return 0;
        // Copy the stolen prefix in one slice append, then shift the
        // remainder once. orderedRemove(0) in a loop was O(n^2).
        out.appendSliceAssumeCapacity(self.deque.items[0..n]);
        const rest = self.deque.items[n..];
        std.mem.copyForwards(Task, self.deque.items[0..rest.len], rest);
        self.deque.shrinkRetainingCapacity(rest.len);
        return n;
    }

    fn len(self: *Worker) usize {
        self.mutex.lock();
        defer self.mutex.unlock();
        return self.deque.items.len;
    }
};

/// Work-stealing pool: owners pop LIFO, thieves steal from the front.
pub const Scheduler = struct {
    allocator: std.mem.Allocator,
    workers: []Worker,
    threads: []std.Thread,
    running: std.atomic.Value(bool) = .init(false),
    steals: std.atomic.Value(u64) = .init(0),
    completed: std.atomic.Value(u64) = .init(0),

    pub fn init(allocator: std.mem.Allocator, worker_count: usize) !Scheduler {
        const workers = try allocator.alloc(Worker, worker_count);
        for (workers) |*w| w.* = .{ .deque = .empty, .allocator = allocator };
        return .{
            .allocator = allocator,
            .workers = workers,
            .threads = &.{},
        };
    }

    pub fn deinit(self: *Scheduler) void {
        for (self.workers) |*w| w.deque.deinit(self.allocator);
        self.allocator.free(self.workers);
        if (self.threads.len > 0) self.allocator.free(self.threads);
    }

    pub fn start(self: *Scheduler) !void {
        self.threads = try self.allocator.alloc(std.Thread, self.workers.len);
        errdefer {
            self.allocator.free(self.threads);
            self.threads = &.{};
        }
        self.running.store(true, .release);
        var spawned: usize = 0;
        errdefer {
            // A later spawn failed: stop and join the workers that
            // did start (each frees its own Ctx) instead of leaking
            // threads/contexts and leaving `running` set.
            self.running.store(false, .release);
            for (self.threads[0..spawned]) |t| t.join();
        }
        for (self.workers, 0..) |*w, i| {
            const Ctx = struct {
                sched: *Scheduler,
                index: usize,
            };
            const ctx = try self.allocator.create(Ctx);
            ctx.* = .{ .sched = self, .index = i };
            _ = w;
            self.threads[i] = std.Thread.spawn(.{}, workerLoop, .{ctx}) catch |err| {
                self.allocator.destroy(ctx);
                return err;
            };
            spawned += 1;
        }
    }

    pub fn stop(self: *Scheduler) void {
        self.running.store(false, .release);
        for (self.threads) |t| t.join();
    }

    fn workerLoop(ctx: *anyopaque) void {
        const Ctx = struct { sched: *Scheduler, index: usize };
        const c: *Ctx = @ptrCast(@alignCast(ctx));
        const self = c.sched;
        const mine = c.index;
        defer self.allocator.destroy(c);
        var local: std.ArrayList(Task) = .empty;
        defer local.deinit(self.allocator);
        while (self.running.load(.acquire)) {
            if (self.workers[mine].popBack()) |task| {
                task.run(task.ctx);
                _ = self.completed.fetchAdd(1, .monotonic);
                continue;
            }
            if (local.pop()) |task| {
                task.run(task.ctx);
                _ = self.completed.fetchAdd(1, .monotonic);
                continue;
            }
            // Steal from another worker.
            var stole = false;
            for (self.workers, 0..) |*victim, vi| {
                if (vi == mine) continue;
                const n = victim.stealHalf(&local);
                if (n > 0) {
                    _ = self.steals.fetchAdd(@as(u64, @intCast(n)), .monotonic);
                    stole = true;
                    break;
                }
            }
            if (!stole) sys.sleepNs(1 * std.time.ns_per_ms);
        }
        // Drain remaining local tasks AND our own deque on shutdown,
        // so stop() never silently drops queued work.
        while (self.workers[mine].popBack()) |task| {
            task.run(task.ctx);
            _ = self.completed.fetchAdd(1, .monotonic);
        }
        while (local.pop()) |task| {
            task.run(task.ctx);
            _ = self.completed.fetchAdd(1, .monotonic);
        }
    }

    /// Submit to the least-loaded worker.
    pub fn submit(self: *Scheduler, task: Task) !void {
        var best: usize = 0;
        var best_len: usize = std.math.maxInt(usize);
        for (self.workers, 0..) |*w, i| {
            const n = w.len();
            if (n < best_len) {
                best_len = n;
                best = i;
            }
        }
        try self.workers[best].pushBack(task);
    }

    /// Submit to one specific worker (used by the test to force stealing).
    pub fn submitTo(self: *Scheduler, worker: usize, task: Task) !void {
        try self.workers[worker % self.workers.len].pushBack(task);
    }

    pub fn totalSteals(self: *Scheduler) u64 {
        return self.steals.load(.monotonic);
    }

    pub fn totalCompleted(self: *Scheduler) u64 {
        return self.completed.load(.monotonic);
    }
};

test "scheduler: all tasks run and stealing happens" {
    const alloc = testing.allocator;
    var sched = try Scheduler.init(alloc, 4);
    defer sched.deinit();
    try sched.start();
    defer sched.stop();

    const Counter = struct {
        value: std.atomic.Value(u64) = .init(0),
        fn run(ctx: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            _ = self.value.fetchAdd(1, .monotonic);
            // Small amount of work so thieves have time to steal.
            sys.sleepNs(100 * std.time.ns_per_us);
        }
    };
    var counter = Counter{};
    const total_tasks = 400;
    // Dump everything onto worker 0 so the other three MUST steal.
    for (0..total_tasks) |_| {
        try sched.submitTo(0, .{ .run = Counter.run, .ctx = &counter });
    }
    // Wait for completion (bounded).
    var waited: usize = 0;
    while (sched.totalCompleted() < total_tasks and waited < 5000) : (waited += 1) {
        sys.sleepNs(1 * std.time.ns_per_ms);
    }
    try testing.expectEqual(@as(u64, total_tasks), sched.totalCompleted());
    try testing.expectEqual(@as(u64, total_tasks), counter.value.load(.monotonic));
    // Stealing is the only way workers 1-3 could have run tasks.
    try testing.expect(sched.totalSteals() > 0);
}
