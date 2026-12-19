//! Supervision trees (hand-built).
//!
//! A supervisor watches actors. When one exits it:
//! * delivers an `exit` message to every actor linked to the dead one
//!   (priority control lane, generation-checked so a reused id does
//!   not receive a stale incarnation's exit),
//! * and, when the dead actor was registered as restartable with a
//!   factory, spawns a replacement and counts a restart — bounded by
//!   a restart intensity cap (default 10 restarts / 10 s, monotonic
//!   clock): a factory whose replacement crashes immediately used to
//!   restart forever, a thread-spawn bomb. Past the cap the actor
//!   stays dead and `restartsDropped()` counts the refusals.
//! Strategy is one-for-one only; there is no one-for-all/rest-for-one
//! and no separate monitor API (links are the notification path).
//!
//! This is what makes protocol `CRASH` survivable: the connection actor
//! dies, the supervisor notes it (and restarts the restartable service
//! actors), and the server keeps serving every other connection.

const std = @import("std");
const sys = @import("sys.zig");
const actor_mod = @import("actor.zig");

pub const Actor = actor_mod.Actor;
pub const ExitReason = actor_mod.ExitReason;

/// Factory that rebuilds a restartable actor after a crash.
pub const Factory = *const fn (sup: *Supervisor, allocator: std.mem.Allocator) anyerror!*Actor;

/// Watches actors; notifies linked actors and restarts restartable ones.
pub const Supervisor = struct {
    allocator: std.mem.Allocator,
    mutex: sys.Mutex = .{},
    /// id -> live actor (not owned; actors are owned by their creators).
    registry: std.AutoHashMap(u64, *Actor),
    /// id -> factory for restartable actors.
    restartable: std.AutoHashMap(u64, Factory),
    restarts: std.atomic.Value(u64) = .init(0),
    exits_seen: std.atomic.Value(u64) = .init(0),
    restarts_dropped: std.atomic.Value(u64) = .init(0),
    /// Restart intensity cap (OTP-style): at most
    /// `max_restarts_per_period` restarts inside any
    /// `restart_period_ms` window (monotonic clock, so wall
    /// clock jumps cannot extend or reset the window).
    max_restarts_per_period: u32 = 10,
    restart_period_ms: i64 = 10_000,
    /// Window state, guarded by `mutex`.
    restart_window_start_ms: i64 = 0,
    restart_window_count: u32 = 0,
    /// Next incarnation number handed out by register().
    next_generation: u64 = 1,
    /// Exited reap_on_exit actors awaiting join+deinit by
    /// reapDead() (guarded by `mutex`).
    dead: std.ArrayList(*Actor) = .empty,

    pub fn init(allocator: std.mem.Allocator) Supervisor {
        return .{
            .allocator = allocator,
            .registry = std.AutoHashMap(u64, *Actor).init(allocator),
            .restartable = std.AutoHashMap(u64, Factory).init(allocator),
        };
    }

    pub fn deinit(self: *Supervisor) void {
        // Reap anything still queued so deinit never leaks actors
        // the supervisor accepted responsibility for.
        _ = self.reapDead();
        self.dead.deinit(self.allocator);
        self.registry.deinit();
        self.restartable.deinit();
    }

    /// Join + deinit every exited reap_on_exit actor. Called by
    /// accept loops / owners periodically; returns how many were
    /// reaped. Joining is safe here: onActorExit is the actor
    /// thread's last act, so the thread is already exiting.
    pub fn reapDead(self: *Supervisor) usize {
        var batch: std.ArrayList(*Actor) = .empty;
        defer batch.deinit(self.allocator);
        self.mutex.lock();
        batch.appendSlice(self.allocator, self.dead.items) catch {
            self.mutex.unlock();
            return 0;
        };
        self.dead.clearRetainingCapacity();
        self.mutex.unlock();
        for (batch.items) |actor| {
            actor.join();
            actor.deinit();
        }
        return batch.items.len;
    }

    pub fn register(self: *Supervisor, actor: *Actor) !void {
        self.mutex.lock();
        defer self.mutex.unlock();
        // A live id is never silently overwritten: the old put()
        // orphaned the previous actor (its exit then removed the
        // replacement's registry entry, and link notifications
        // went to whichever incarnation happened to be mapped).
        if (self.registry.get(actor.id)) |existing| {
            if (existing != actor) return error.DuplicateActorId;
            return;
        }
        actor.generation = self.next_generation;
        self.next_generation += 1;
        try self.registry.put(actor.id, actor);
    }

    /// Undo `register` (actor spawn failure after registering).
    /// Only removes the entry if it still points at this actor, so
    /// a same-id replacement registered in the meantime survives.
    pub fn unregister(self: *Supervisor, actor: *Actor) void {
        self.mutex.lock();
        defer self.mutex.unlock();
        if (self.registry.get(actor.id) == actor) {
            _ = self.registry.remove(actor.id);
        }
    }

    /// Mark an actor restartable: after it exits abnormally, `factory`
    /// is called to build its replacement.
    pub fn setRestartable(self: *Supervisor, actor_id: u64, factory: Factory) !void {
        self.mutex.lock();
        defer self.mutex.unlock();
        try self.restartable.put(actor_id, factory);
    }

    pub fn totalRestarts(self: *Supervisor) u64 {
        return self.restarts.load(.monotonic);
    }

    pub fn totalExitsSeen(self: *Supervisor) u64 {
        return self.exits_seen.load(.monotonic);
    }

    pub fn restartsDropped(self: *Supervisor) u64 {
        return self.restarts_dropped.load(.monotonic);
    }

    /// Restart-intensity gate; call with the decision to restart
    /// already made. True = restart allowed (and counted in the
    /// current window), false = cap hit, stay dead.
    fn admitRestart(self: *Supervisor) bool {
        const now = sys.milliNow(); // monotonic
        self.mutex.lock();
        defer self.mutex.unlock();
        if (now - self.restart_window_start_ms >= self.restart_period_ms) {
            self.restart_window_start_ms = now;
            self.restart_window_count = 0;
        }
        if (self.restart_window_count >= self.max_restarts_per_period) return false;
        self.restart_window_count += 1;
        return true;
    }

    /// Called by an actor's run loop as its last act.
    pub fn onActorExit(self: *Supervisor, actor: *Actor, reason: ExitReason) void {
        _ = self.exits_seen.fetchAdd(1, .monotonic);

        // Notify linked actors (copy the link list under lock first).
        var linked_ids: std.ArrayList(actor_mod.Link) = .empty;
        defer linked_ids.deinit(self.allocator);
        actor.links_mutex.lock();
        linked_ids.appendSlice(self.allocator, actor.links.items) catch {};
        actor.links_mutex.unlock();
        for (linked_ids.items) |link| {
            self.mutex.lock();
            const linked = self.registry.get(link.id);
            self.mutex.unlock();
            if (linked) |other| {
                // Generation check: id reused by a replacement
                // must not receive the old incarnation's exit.
                // Generation 0 = linked before registration
                // (no supervisor incarnation to compare).
                if (link.generation != 0 and other.generation != link.generation) continue;
                other.sendControl(.{ .exit = .{ .actor_id = actor.id, .reason = reason } }) catch {};
            }
        }

        // Forget the dead actor, then restart it if it was restartable.
        // Remove only our own entry: a same-id replacement
        // registered meanwhile keeps its registry slot.
        var factory: ?Factory = null;
        self.mutex.lock();
        if (self.registry.get(actor.id) == actor) {
            _ = self.registry.remove(actor.id);
        }
        factory = self.restartable.get(actor.id);
        if (actor.reap_on_exit) {
            self.dead.append(self.allocator, actor) catch {};
        }
        self.mutex.unlock();

        if (factory) |f| {
            if (reason != .normal) {
                if (!self.admitRestart()) {
                    _ = self.restarts_dropped.fetchAdd(1, .monotonic);
                    std.debug.print(
                        "supervisor: restart intensity cap hit ({d}/{d}ms); actor {d} ({s}) stays dead\n",
                        .{ self.max_restarts_per_period, self.restart_period_ms, actor.id, actor.name },
                    );
                } else if (f(self, self.allocator)) |_| {
                    _ = self.restarts.fetchAdd(1, .monotonic);
                    std.debug.print("supervisor: restarted actor {d} ({s})\n", .{ actor.id, actor.name });
                } else |err| {
                    std.debug.print("supervisor: restart of actor {d} failed: {}\n", .{ actor.id, err });
                }
            }
        }
    }
};

test "supervisor: crash is observed" {
    const alloc = std.testing.allocator;
    var sup = Supervisor.init(alloc);
    defer sup.deinit();

    var counter = actor_mod.CounterActor{ .crash_on = "boom" };
    const actor = try Actor.spawn(alloc, &sup, 10, try alloc.dupe(u8, "watched"), actor_mod.CounterActor.handler, &counter, .{});
    defer actor.deinit();
    try actor.send(.{ .text = try alloc.dupe(u8, "boom") });
    var waited: usize = 0;
    while (sup.totalExitsSeen() < 1 and waited < 5000) : (waited += 1) {
        sys.sleepNs(1 * std.time.ns_per_ms);
    }
    try std.testing.expectEqual(@as(u64, 1), sup.totalExitsSeen());
    try std.testing.expect(actor.exited.load(.monotonic));
    actor.join();
}

test "supervisor: restart factory is invoked on crash" {
    const alloc = std.testing.allocator;
    var sup = Supervisor.init(alloc);
    defer sup.deinit();

    // Factory state: the replacement actor counts into a shared counter.
    const FactoryState = struct {
        var counter: actor_mod.CounterActor = .{};
        var spawned: std.atomic.Value(u64) = .init(0);
        fn factory(s: *Supervisor, a: std.mem.Allocator) anyerror!*Actor {
            const id = spawned.fetchAdd(1, .monotonic) + 100;
            const name = try std.fmt.allocPrint(a, "replacement-{d}", .{id});
            return Actor.spawn(a, s, id, name, actor_mod.CounterActor.handler, &counter, .{});
        }
    };

    // Crashy actor registered as restartable under id 77.
    var crashy = actor_mod.CounterActor{ .crash_on = "boom" };
    const victim = try Actor.spawn(
        alloc,
        &sup,
        77,
        try alloc.dupe(u8, "victim"),
        actor_mod.CounterActor.handler,
        &crashy,
        .{},
    );
    defer victim.deinit();
    try sup.setRestartable(77, FactoryState.factory);
    try victim.send(.{ .text = try alloc.dupe(u8, "boom") });
    var waited: usize = 0;
    while (sup.totalRestarts() < 1 and waited < 5000) : (waited += 1) {
        sys.sleepNs(1 * std.time.ns_per_ms);
    }
    try std.testing.expectEqual(@as(u64, 1), sup.totalRestarts());
    victim.join();

    // The replacement actor is alive and handles messages.
    const replacement = sup.registry.get(100) orelse return error.TestExpectedEqual;
    defer {
        replacement.stop();
        replacement.join();
        replacement.deinit();
    }
    try replacement.send(.{ .text = try alloc.dupe(u8, "hello") });
    waited = 0;
    while (FactoryState.counter.count.load(.monotonic) < 1 and waited < 5000) : (waited += 1) {
        sys.sleepNs(1 * std.time.ns_per_ms);
    }
    try std.testing.expectEqual(@as(u64, 1), FactoryState.counter.count.load(.monotonic));
}

test "supervisor: restart storm is capped by intensity limit" {
    // Helium audit regression: a replacement that crashes
    // immediately restarted forever (thread-spawn bomb).
    const alloc = std.testing.allocator;
    var sup = Supervisor.init(alloc);
    defer sup.deinit();
    sup.max_restarts_per_period = 3;
    sup.restart_period_ms = 60_000;

    const Storm = struct {
        var counter: actor_mod.CounterActor = .{ .crash_on = "boom" };
        var spawned: std.atomic.Value(u64) = .init(0);
        fn factory(s: *Supervisor, a: std.mem.Allocator) anyerror!*Actor {
            const id = spawned.fetchAdd(1, .monotonic) + 200;
            const name = try std.fmt.allocPrint(a, "storm-{d}", .{id});
            const actor = try Actor.spawn(a, s, id, name, actor_mod.CounterActor.handler, &counter, .{ .reap_on_exit = true });
            // Each replacement is restartable under its own id and
            // crashes at once: the classic restart storm.
            try s.setRestartable(id, factory);
            try actor.send(.{ .text = try a.dupe(u8, "boom") });
            return actor;
        }
    };
    var crashy = actor_mod.CounterActor{ .crash_on = "boom" };
    const victim = try Actor.spawn(alloc, &sup, 199, try alloc.dupe(u8, "storm-seed"), actor_mod.CounterActor.handler, &crashy, .{});
    defer victim.deinit();
    try sup.setRestartable(199, Storm.factory);
    try victim.send(.{ .text = try alloc.dupe(u8, "boom") });
    var waited: usize = 0;
    while (sup.restartsDropped() < 1 and waited < 5000) : (waited += 1) {
        _ = sup.reapDead();
        sys.sleepNs(1 * std.time.ns_per_ms);
    }
    try std.testing.expectEqual(@as(u64, 3), sup.totalRestarts());
    try std.testing.expect(sup.restartsDropped() >= 1);
    victim.join();
    // Replacements were reap_on_exit: supervisor frees them all,
    // testing.allocator proves nothing leaked.
    waited = 0;
    while (sup.reapDead() > 0 and waited < 100) : (waited += 1) sys.sleepNs(1 * std.time.ns_per_ms);
}

test "supervisor: duplicate live id rejected, reap_on_exit frees actor" {
    const alloc = std.testing.allocator;
    var sup = Supervisor.init(alloc);
    defer sup.deinit();
    var counter = actor_mod.CounterActor{ .crash_on = "boom" };
    const actor = try Actor.spawn(alloc, &sup, 55, try alloc.dupe(u8, "dup"), actor_mod.CounterActor.handler, &counter, .{ .reap_on_exit = true });
    // Same id while live: clean error, first actor untouched.
    const name2 = try alloc.dupe(u8, "dup2");
    try std.testing.expectError(error.DuplicateActorId, Actor.spawn(alloc, &sup, 55, name2, actor_mod.CounterActor.handler, &counter, .{}));
    alloc.free(name2);
    try std.testing.expect(sup.registry.get(55) == actor);
    try std.testing.expect(actor.generation != 0);
    try actor.send(.{ .text = try alloc.dupe(u8, "boom") });
    var waited: usize = 0;
    var reaped: usize = 0;
    while (reaped == 0 and waited < 5000) : (waited += 1) {
        reaped = sup.reapDead();
        if (reaped == 0) sys.sleepNs(1 * std.time.ns_per_ms);
    }
    try std.testing.expectEqual(@as(usize, 1), reaped);
    // actor memory is freed by the reap; do not touch it here.
    try std.testing.expect(sup.registry.get(55) == null);
}
