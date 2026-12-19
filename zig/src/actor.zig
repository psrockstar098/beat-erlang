//! Actor runtime (hand-built), Erlang-style in miniature.
//!
//! An actor is a thread with:
//! * its own state (the handler context),
//! * a bounded mailbox (`MpmcQueue(Message)`, capacity 256 by
//!   default — a full mailbox makes `send` fail with
//!   `error.MailboxFull` instead of growing without bound or
//!   blocking the sender, so cyclic sends cannot deadlock), plus
//!   a priority control lane so supervisor exit/shutdown messages
//!   are never starved or dropped behind flooded data,
//! * `spawn` / `send` / link / monitor.
//!
//! Links and monitors are tracked by the supervisor: when an actor
//! exits — normally, or by crashing — every linked actor gets an
//! `exit` message in its mailbox and the supervisor is told, so it can
//! restart a restartable actor (see supervisor.zig).
//!
//! A connection actor is one actor per TCP connection: its handler
//! owns the socket and processes protocol lines; `CRASH` makes the
//! handler return `error.ActorCrashed`, which kills only that actor.

const std = @import("std");
const sys = @import("sys.zig");
const lockfree = @import("lockfree.zig");
const supervisor_mod = @import("supervisor.zig");

pub const Supervisor = supervisor_mod.Supervisor;

pub const Control = enum { ping, shutdown };

pub const ExitReason = enum(u8) { normal, crashed, killed };

pub const Message = union(enum) {
    /// Owned bytes; the handler frees them with the actor's allocator.
    text: []u8,
    control: Control,
    exit: struct { actor_id: u64, reason: ExitReason },
};

/// Returning an error from a handler kills the actor. `error.ActorCrashed`
/// is the "this process crashed" case (protocol CRASH).
/// `error.ConnectionClosed` is a *normal* exit (peer hung up / QUIT).
pub const Handler = *const fn (actor: *Actor, msg: Message) anyerror!void;

/// Called when the mailbox is empty. Connection actors do their socket
/// work here, so one thread per connection is still one actor.
pub const IdleFn = *const fn (actor: *Actor) anyerror!void;

/// Called once when the actor's thread exits, for resource cleanup
/// (e.g. closing the connection socket).
pub const CleanupFn = *const fn (actor: *Actor) void;

/// Spawn-time knobs; copied at spawn.
pub const SpawnOptions = struct {
    on_idle: ?IdleFn = null,
    cleanup: ?CleanupFn = null,
    /// Bounded mailbox capacity; power of two, at least 2
    /// (error.InvalidCapacity otherwise). A full mailbox makes
    /// `send` fail with error.MailboxFull, never block.
    mailbox_capacity: usize = 256,
    /// Supervisor reaps (join + deinit) this actor after exit.
    /// For fire-and-forget actors whose creator keeps no handle
    /// (net.zig connection actors): without it every exited
    /// actor leaked its struct, mailbox and name forever.
    /// Requires a supervisor; the creator must not touch the
    /// actor after spawn.
    reap_on_exit: bool = false,
};

/// A link target: id plus the generation the supervisor assigned
/// at registration. If the id is later reused by a replacement
/// actor, the generation differs and a stale exit notification
/// is not delivered to the new incarnation (ABA guard).
pub const Link = struct { id: u64, generation: u64 };

/// One actor: own thread, bounded mailbox, handler-owned state.
/// `send` fails with error.MailboxFull instead of blocking.
pub const Actor = struct {
    id: u64,
    name: []const u8,
    allocator: std.mem.Allocator,
    mailbox: lockfree.MpmcQueue(Message),
    /// Priority lane for supervisor control/exit messages,
    /// drained before the data mailbox every iteration. Before
    /// this, a flooded data mailbox (256 queued texts) silently
    /// dropped exit notifications and `stop()`'s shutdown, so a
    /// busy actor could neither be told a linked peer died nor
    /// be shut down (join hung). Only the supervisor and stop()
    /// write here, so 64 slots cannot be flooded by data senders.
    control_mailbox: lockfree.MpmcQueue(Message),
    /// Set by stop(); checked before every mailbox pop, so
    /// shutdown is never lost to a full mailbox. Does not
    /// interrupt a handler or on_idle call already running
    /// (connection actors bound that with socket timeouts).
    shutdown_requested: std.atomic.Value(bool) = .init(false),
    /// Supervisor-assigned incarnation number (0 = unregistered).
    generation: u64 = 0,
    reap_on_exit: bool = false,
    /// Written by spawn() after the thread starts, before
    /// `started` is release-stored; read by join() only after an
    /// acquire-load of `started`, so the handle read never races
    /// the write.
    thread: ?std.Thread = null,
    /// False from registration until spawn() has stored the
    /// thread handle. The actor is visible in the supervisor
    /// registry during that window; runLoop waits for this flag
    /// (so it cannot exit — and notify links / restart — before
    /// spawn() returns) and join() waits for it (so it cannot
    /// observe thread == null, return early, and let a caller
    /// deinit under the running thread).
    started: std.atomic.Value(bool) = .init(false),
    handler: Handler,
    handler_ctx: *anyopaque,
    on_idle: ?IdleFn = null,
    cleanup: ?CleanupFn = null,
    supervisor: ?*Supervisor,
    /// Set when the actor's thread has exited.
    exited: std.atomic.Value(bool) = .init(false),
    exit_reason: std.atomic.Value(ExitReason) = .init(.normal),
    /// Links: actors to notify on exit (id + generation).
    links: std.ArrayList(Link),
    links_mutex: sys.Mutex = .{},

    /// Spawn an actor. On success the actor owns `name` (freed by
    /// `deinit`); on error the caller still owns it and must free
    /// it (net.zig's accept loop relies on this).
    pub fn spawn(
        allocator: std.mem.Allocator,
        supervisor: ?*Supervisor,
        id: u64,
        name: []const u8,
        handler: Handler,
        handler_ctx: *anyopaque,
        options: SpawnOptions,
    ) !*Actor {
        const actor = try allocator.create(Actor);
        errdefer allocator.destroy(actor);
        var mailbox = try lockfree.MpmcQueue(Message).init(allocator, options.mailbox_capacity);
        errdefer mailbox.deinit();
        var control_mailbox = try lockfree.MpmcQueue(Message).init(allocator, 64);
        errdefer control_mailbox.deinit();
        actor.* = .{
            .id = id,
            .name = name,
            .allocator = allocator,
            .mailbox = mailbox,
            .control_mailbox = control_mailbox,
            .reap_on_exit = options.reap_on_exit,
            .handler = handler,
            .handler_ctx = handler_ctx,
            .on_idle = options.on_idle,
            .cleanup = options.cleanup,
            .supervisor = supervisor,
            .links = .empty,
        };
        // Register BEFORE starting the thread. The old order
        // (spawn thread, then `try register`) was a use-after-free
        // on OOM: a failed registry put ran the errdefer destroy
        // under the already-running runLoop. It also raced exit:
        // a fast-crashing actor called onActorExit (registry
        // remove: no-op) before register inserted it, leaving a
        // dead actor in the registry for later link notifications
        // to send to. Registering first is safe for senders too:
        // the mailbox already exists, messages queue until the
        // thread starts.
        if (supervisor) |sup| try sup.register(actor);
        errdefer if (supervisor) |sup| sup.unregister(actor);
        actor.thread = try std.Thread.spawn(.{}, runLoop, .{actor});
        // Release-store after the handle write: join()'s
        // acquire-load of `started` orders its handle read after
        // this, and runLoop's gate opens only now.
        actor.started.store(true, .release);
        return actor;
    }

    fn runLoop(self: *Actor) void {
        // Gate on spawn() finishing (see `started`): exiting
        // before the handle is stored would let onActorExit /
        // restart race the spawner. The window is one store, so
        // a short sleep-poll is fine and cannot deadlock — spawn
        // stores the flag unconditionally after Thread.spawn
        // succeeds, and on spawn failure this thread never ran.
        while (!self.started.load(.acquire)) {
            sys.sleepNs(100 * std.time.ns_per_us);
        }
        var reason: ExitReason = .normal;
        loop: while (true) {
            if (self.shutdown_requested.load(.acquire)) break :loop;
            // Control lane first: exit/shutdown never queue
            // behind a flooded data mailbox.
            const msg = self.control_mailbox.tryPop() orelse self.mailbox.tryPop() orelse {
                if (self.on_idle) |idle| {
                    idle(self) catch |err| {
                        if (err == error.ConnectionClosed) {
                            reason = .normal;
                        } else {
                            reason = .crashed;
                            if (err != error.ActorCrashed) {
                                std.debug.print("actor {s} idle error: {}\n", .{ self.name, err });
                            }
                        }
                        break :loop;
                    };
                    continue :loop;
                }
                sys.sleepNs(1 * std.time.ns_per_ms);
                continue;
            };
            switch (msg) {
                .control => |c| {
                    if (c == .shutdown) break :loop;
                    if (c == .ping) continue :loop;
                },
                else => {},
            }
            // The handler owns any text payload: it frees it (even on
            // the error path, via defer), so this loop never frees msg.
            self.handler(self, msg) catch |err| {
                reason = if (err == error.ConnectionClosed) .normal else .crashed;
                if (err != error.ActorCrashed and err != error.ConnectionClosed) {
                    std.debug.print("actor {s} handler error: {}\n", .{ self.name, err });
                }
                break :loop;
            };
        }
        if (self.cleanup) |clean| clean(self);
        self.exit_reason.store(reason, .release);
        self.exited.store(true, .release);
        if (self.supervisor) |sup| sup.onActorExit(self, reason);
    }

    /// Non-blocking send. Fails when the mailbox is full; the
    /// caller keeps ownership of any text payload on failure
    /// and must free it (no leak, no blocking, no growth).
    pub fn send(self: *Actor, msg: Message) !void {
        if (!self.mailbox.tryPush(msg)) return error.MailboxFull;
    }

    /// Priority send for supervisor control/exit messages.
    pub fn sendControl(self: *Actor, msg: Message) !void {
        if (!self.control_mailbox.tryPush(msg)) return error.MailboxFull;
    }

    /// Link `other` to this actor: when this actor exits, `other` gets an
    /// exit message. (Bidirectional links are two `link` calls.)
    pub fn link(self: *Actor, other: *Actor) !void {
        self.links_mutex.lock();
        defer self.links_mutex.unlock();
        try self.links.append(self.allocator, .{ .id = other.id, .generation = other.generation });
    }

    pub fn stop(self: *Actor) void {
        // Flag, not a mailbox message: a full mailbox used to
        // drop the shutdown and join() hung forever.
        self.shutdown_requested.store(true, .release);
    }

    pub fn join(self: *Actor) void {
        // Wait out the registration window (see `started`): a
        // join() from another thread that found this actor in the
        // registry before spawn() stored the handle must not
        // return early. After the acquire-load succeeds, the
        // handle write happens-before the read below.
        while (!self.started.load(.acquire)) {
            sys.sleepNs(100 * std.time.ns_per_us);
        }
        if (self.thread) |t| t.join();
    }

    pub fn deinit(self: *Actor) void {
        // Drain any undelivered text messages.
        while (self.mailbox.tryPop()) |msg| {
            if (msg == .text) self.allocator.free(msg.text);
        }
        while (self.control_mailbox.tryPop()) |msg| {
            if (msg == .text) self.allocator.free(msg.text);
        }
        self.mailbox.deinit();
        self.control_mailbox.deinit();
        self.links.deinit(self.allocator);
        self.allocator.free(self.name);
        self.allocator.destroy(self);
    }
};

/// A tiny actor whose handler just counts text messages. Used by tests
/// and by the supervisor's restart proof.
pub const CounterActor = struct {
    count: std.atomic.Value(u64) = .init(0),
    crash_on: ?[]const u8 = null,

    pub fn handler(actor: *Actor, msg: Message) anyerror!void {
        const self: *CounterActor = @ptrCast(@alignCast(actor.handler_ctx));
        switch (msg) {
            .text => |text| {
                defer actor.allocator.free(text);
                if (self.crash_on) |needle| {
                    if (std.mem.eql(u8, text, needle)) return error.ActorCrashed;
                }
                _ = self.count.fetchAdd(1, .monotonic);
            },
            else => {},
        }
    }
};

test "actor: send, handle, mailbox full" {
    const alloc = std.testing.allocator;
    var counter = CounterActor{};
    const actor = try Actor.spawn(alloc, null, 1, try alloc.dupe(u8, "counter"), CounterActor.handler, &counter, .{});
    defer {
        actor.stop();
        actor.join();
        actor.deinit();
    }
    for (0..10) |i| {
        const text = try std.fmt.allocPrint(alloc, "msg-{d}", .{i});
        try actor.send(.{ .text = text });
    }
    var waited: usize = 0;
    while (counter.count.load(.monotonic) < 10 and waited < 5000) : (waited += 1) {
        sys.sleepNs(1 * std.time.ns_per_ms);
    }
    try std.testing.expectEqual(@as(u64, 10), counter.count.load(.monotonic));
}

test "actor: crash kills only that actor" {
    const alloc = std.testing.allocator;
    var counter = CounterActor{ .crash_on = "boom" };
    const actor = try Actor.spawn(alloc, null, 2, try alloc.dupe(u8, "crashy"), CounterActor.handler, &counter, .{});
    defer actor.deinit();
    try actor.send(.{ .text = try alloc.dupe(u8, "ok") });
    try actor.send(.{ .text = try alloc.dupe(u8, "boom") });
    var waited: usize = 0;
    while (!actor.exited.load(.monotonic) and waited < 5000) : (waited += 1) {
        sys.sleepNs(1 * std.time.ns_per_ms);
    }
    try std.testing.expect(actor.exited.load(.monotonic));
    try std.testing.expectEqual(ExitReason.crashed, actor.exit_reason.load(.monotonic));
    try std.testing.expectEqual(@as(u64, 1), counter.count.load(.monotonic));
    actor.join();
}

test "actor: spawn OOM at every allocation point is clean" {
    // Regression: register-after-thread-spawn meant a registry OOM
    // destroyed the actor under its running thread (UAF), and a
    // thread-spawn failure leaked the mailbox. Sweep the failure
    // point across every allocation spawn makes (actor, mailbox
    // cells, supervisor registry) with a supervisor attached:
    // each failure must return OutOfMemory, leave the registry
    // empty, and leak nothing (testing.allocator checks). The
    // caller keeps owning `name` on error, per the spawn contract.
    const alloc = std.testing.allocator;
    var counter = CounterActor{};
    var fail_index: usize = 0;
    while (fail_index < 8) : (fail_index += 1) {
        var failing = std.testing.FailingAllocator.init(alloc, .{ .fail_index = fail_index });
        const falloc = failing.allocator();
        var sup = Supervisor.init(falloc);
        defer sup.deinit();
        const name = falloc.dupe(u8, "oom-actor") catch continue;
        if (Actor.spawn(falloc, &sup, 42, name, CounterActor.handler, &counter, .{})) |actor| {
            // Past the last allocation point: spawn succeeds.
            actor.stop();
            actor.join();
            actor.deinit(); // frees name
            break;
        } else |err| {
            try std.testing.expectEqual(error.OutOfMemory, err);
            try std.testing.expectEqual(@as(u32, 0), sup.registry.count());
            falloc.free(name);
        }
    }
}

test "actor: stop works with a full mailbox, control lane has priority" {
    // Helium audit regression: shutdown and exit messages shared
    // the bounded data mailbox, so flooding it dropped stop()
    // (join hung) and starved supervisor notifications.
    const alloc = std.testing.allocator;
    const Gate = struct {
        release: std.atomic.Value(bool) = .init(false),
        entered: std.atomic.Value(bool) = .init(false),
        order: [8]u8 = .{ 0, 0, 0, 0, 0, 0, 0, 0 },
        order_len: std.atomic.Value(usize) = .init(0),
        fn handler(actor: *Actor, msg: Message) anyerror!void {
            const self: *@This() = @ptrCast(@alignCast(actor.handler_ctx));
            switch (msg) {
                .text => |text| {
                    defer actor.allocator.free(text);
                    if (!self.entered.swap(true, .acq_rel)) {
                        while (!self.release.load(.acquire)) sys.sleepNs(100 * std.time.ns_per_us);
                    }
                    const i = self.order_len.fetchAdd(1, .monotonic);
                    if (i < self.order.len) self.order[i] = 't';
                },
                .exit => {
                    const i = self.order_len.fetchAdd(1, .monotonic);
                    if (i < self.order.len) self.order[i] = 'x';
                },
                .control => {},
            }
        }
    };
    var gate = Gate{};
    const actor = try Actor.spawn(alloc, null, 3, try alloc.dupe(u8, "gated"), Gate.handler, &gate, .{ .mailbox_capacity = 4 });
    defer actor.deinit();
    try actor.send(.{ .text = try alloc.dupe(u8, "first") });
    var waited: usize = 0;
    while (!gate.entered.load(.acquire) and waited < 5000) : (waited += 1) sys.sleepNs(1 * std.time.ns_per_ms);
    try std.testing.expect(gate.entered.load(.acquire));
    // Fill the data mailbox completely; the next send is rejected
    // (caller keeps the payload) instead of blocking or growing.
    for (0..4) |_| try actor.send(.{ .text = try alloc.dupe(u8, "queued") });
    const extra = try alloc.dupe(u8, "extra");
    try std.testing.expectError(error.MailboxFull, actor.send(.{ .text = extra }));
    alloc.free(extra);
    // Exit notification still lands, ahead of the queued texts.
    try actor.sendControl(.{ .exit = .{ .actor_id = 99, .reason = .crashed } });
    gate.release.store(true, .release);
    waited = 0;
    while (gate.order_len.load(.monotonic) < 6 and waited < 5000) : (waited += 1) sys.sleepNs(1 * std.time.ns_per_ms);
    try std.testing.expectEqual(@as(usize, 6), gate.order_len.load(.monotonic));
    // first text, then exit (priority), then the 4 queued texts.
    try std.testing.expectEqualSlices(u8, "txtttt", gate.order[0..6]);
    actor.stop();
    actor.join();
    try std.testing.expect(actor.exited.load(.acquire));
}
