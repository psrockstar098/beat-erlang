//! Supervision trees (hand-built).
//!
//! A supervisor watches actors. When one exits it:
//! * delivers an `exit` message to every actor linked to the dead one,
//! * and, when the dead actor was registered as restartable with a
//!   factory, spawns a replacement and counts a restart.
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

    pub fn init(allocator: std.mem.Allocator) Supervisor {
        return .{
            .allocator = allocator,
            .registry = std.AutoHashMap(u64, *Actor).init(allocator),
            .restartable = std.AutoHashMap(u64, Factory).init(allocator),
        };
    }

    pub fn deinit(self: *Supervisor) void {
        self.registry.deinit();
        self.restartable.deinit();
    }

    pub fn register(self: *Supervisor, actor: *Actor) !void {
        self.mutex.lock();
        defer self.mutex.unlock();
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

    /// Called by an actor's run loop as its last act.
    pub fn onActorExit(self: *Supervisor, actor: *Actor, reason: ExitReason) void {
        _ = self.exits_seen.fetchAdd(1, .monotonic);

        // Notify linked actors (copy the link list under lock first).
        var linked_ids: std.ArrayList(u64) = .empty;
        defer linked_ids.deinit(self.allocator);
        actor.links_mutex.lock();
        linked_ids.appendSlice(self.allocator, actor.links.items) catch {};
        actor.links_mutex.unlock();
        for (linked_ids.items) |linked_id| {
            self.mutex.lock();
            const linked = self.registry.get(linked_id);
            self.mutex.unlock();
            if (linked) |other| {
                other.send(.{ .exit = .{ .actor_id = actor.id, .reason = reason } }) catch {};
            }
        }

        // Forget the dead actor, then restart it if it was restartable.
        var factory: ?Factory = null;
        self.mutex.lock();
        _ = self.registry.remove(actor.id);
        factory = self.restartable.get(actor.id);
        self.mutex.unlock();

        if (factory) |f| {
            if (reason != .normal) {
                if (f(self, self.allocator)) |_| {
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
