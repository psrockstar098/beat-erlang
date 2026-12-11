//! VM Zig: the second beat-erlang variant. Actors are WebAssembly
//! instances running on zwasm (github.com/zwasm/zwasm, Apache-2.0,
//! pinned in build.zig.zon); the host keeps epoll, the store, WAL,
//! gossip and supervision. Raw Zig wins on raw speed; VM Zig buys
//! what raw cannot: per-actor isolation (a trapping actor cannot
//! corrupt the host or another actor), preemptive fairness (a fuel
//! budget per message traps a runaway actor instead of starving
//! the loop), and hot-swap (restart actors onto a new module
//! version without dropping the host).
//!
//! Honest constraints, measured/documented in docs/vm.md:
//! * zwasm's Linker path (host imports) runs the INTERPRETER; the
//!   JIT is only reachable for import-free modules. Actors need
//!   host imports, so VM Zig is interpreter-backed today.
//! * zwasm is single-threaded per process, so VM mode is a single
//!   host thread regardless of --workers.
//! * One instance per connection does not scale to 50k+ held
//!   connections (each instance carries at least a 64 KiB linear
//!   memory), so connections are pinned round-robin onto a bounded
//!   actor pool (--vm-actors, default 128). Per-connection FIFO
//!   holds because dispatch is synchronous in the epoll loop.
//!   Spawned actors beyond the pool are real extra instances.

const std = @import("std");
const zwasm = @import("zwasm");
const kv_mod = @import("kv.zig");
const sys_mod = @import("sys.zig");
const event_loop_mod = @import("event_loop.zig");

const Store = kv_mod.Store;
const Caller = zwasm.Caller;

pub const guest_v1 = @embedFile("vm_guest_v1");
pub const guest_v2 = @embedFile("vm_guest_v2");

pub const default_actors = 128;
pub const default_fuel: u64 = 1_000_000;
pub const max_actors = 4096;
const mailbox_cap = 1024;
const msg_cap = 16 * 1024;

pub const Options = struct {
    actors: usize = default_actors,
    fuel: u64 = default_fuel,
    /// External guest module bytes; null = embedded v1.
    module_bytes: ?[]const u8 = null,
    /// Path HOTSWAP reloads from; null = toggle embedded v1/v2.
    module_path: ?[]const u8 = null,
};

pub const Outcome = event_loop_mod.LineOutcome;

const Actor = struct {
    id: u32,
    inst: zwasm.Instance,
    mailbox: std.ArrayList([]u8) = .empty,
    restarts: u64 = 0,
    msg_ptr: u32 = 0,
    out_ptr: u32 = 0,
};

pub const Vm = struct {
    allocator: std.mem.Allocator,
    store: *Store,
    engine: zwasm.Engine,
    linker: zwasm.Linker,
    module: zwasm.Module,
    actors: std.ArrayList(*Actor) = .empty,
    pool_len: usize,
    fuel: u64,
    generation: u64 = 1,
    embedded_v2: bool = false,
    module_path: ?[]const u8,
    current: ?*Actor = null,
    restarts_total: u64 = 0,
    fuel_traps: u64 = 0,
    hotswaps: u64 = 0,

    /// Heap-allocated: host-import context points back at the Vm,
    /// and the Linker holds a pointer to the Engine inside it, so
    /// the Vm must never move after init.
    pub fn init(allocator: std.mem.Allocator, store: *Store, opts: Options) !*Vm {
        const self = try allocator.create(Vm);
        errdefer allocator.destroy(self);
        self.* = .{
            .allocator = allocator,
            .store = store,
            .engine = try zwasm.Engine.init(allocator, .{}),
            .linker = undefined,
            .module = undefined,
            .pool_len = @max(1, @min(opts.actors, max_actors)),
            .fuel = opts.fuel,
            .module_path = opts.module_path,
        };
        errdefer self.engine.deinit();
        self.module = try self.engine.compile(opts.module_bytes orelse guest_v1);
        errdefer self.module.deinit();
        self.linker = zwasm.Linker.init(&self.engine);
        errdefer self.linker.deinit();
        try self.defineImports();
        for (0..self.pool_len) |_| {
            _ = try self.spawnActor();
        }
        return self;
    }

    pub fn deinit(self: *Vm) void {
        for (self.actors.items) |actor| {
            actor.inst.deinit();
            for (actor.mailbox.items) |m| self.allocator.free(m);
            actor.mailbox.deinit(self.allocator);
            self.allocator.destroy(actor);
        }
        self.actors.deinit(self.allocator);
        self.linker.deinit();
        self.module.deinit();
        self.engine.deinit();
        self.allocator.destroy(self);
    }

    fn defineImports(self: *Vm) !void {
        const lk = &self.linker;
        const ctx: *anyopaque = self;
        try lk.defineFuncCtx("env", "self_id", ctx, fn (*Caller) i32, hostSelfId);
        try lk.defineFuncCtx("env", "log", ctx, fn (*Caller, i32, i32) void, hostLog);
        try lk.defineFuncCtx("env", "send", ctx, fn (*Caller, i32, i32, i32) i32, hostSend);
        try lk.defineFuncCtx("env", "spawn", ctx, fn (*Caller, i32) i32, hostSpawn);
        try lk.defineFuncCtx("env", "kv_get", ctx, fn (*Caller, i32, i32, i32, i32) i32, hostKvGet);
        try lk.defineFuncCtx("env", "kv_set", ctx, fn (*Caller, i32, i32, i32, i32) i32, hostKvSet);
        try lk.defineFuncCtx("env", "kv_del", ctx, fn (*Caller, i32, i32) i32, hostKvDel);
        try lk.defineFuncCtx("env", "kv_incr", ctx, fn (*Caller, i32, i32) i64, hostKvIncr);
        try lk.defineFuncCtx("env", "kv_addset", ctx, fn (*Caller, i32, i32, i32, i32) i32, hostKvAddSet);
        try lk.defineFuncCtx("env", "kv_hasset", ctx, fn (*Caller, i32, i32, i32, i32) i32, hostKvHasSet);
    }

    fn instantiate(self: *Vm, actor: *Actor) !void {
        actor.inst = try self.linker.instantiate(&self.module, .{
            .fuel = .{ .limited = self.fuel },
            .max_memory_pages = .{ .limited = 32 },
        });
        actor.msg_ptr = @intCast(try actor.inst.typedFunc(fn () i32, "msg_buf").call(.{}));
        actor.out_ptr = @intCast(try actor.inst.typedFunc(fn () i32, "out_buf").call(.{}));
        self.current = actor;
        defer self.current = null;
        actor.inst.setFuel(self.fuel);
        try actor.inst.typedFunc(fn () void, "init").call(.{});
    }

    pub fn spawnActor(self: *Vm) !*Actor {
        if (self.actors.items.len >= max_actors) return error.TooManyActors;
        const actor = try self.allocator.create(Actor);
        errdefer self.allocator.destroy(actor);
        actor.* = .{
            .id = @intCast(self.actors.items.len),
            .inst = undefined,
        };
        try self.instantiate(actor);
        try self.actors.append(self.allocator, actor);
        return actor;
    }

    /// One-for-one supervision: a trapped/fuel-exhausted actor is
    /// replaced with a fresh instance of the current module; its
    /// state resets, its mailbox is dropped, nobody else notices.
    fn restart(self: *Vm, actor: *Actor) void {
        actor.inst.deinit();
        for (actor.mailbox.items) |m| self.allocator.free(m);
        actor.mailbox.clearRetainingCapacity();
        actor.restarts += 1;
        self.restarts_total += 1;
        self.instantiate(actor) catch |err| {
            std.debug.print("vm: actor {d} restart failed: {}\n", .{ actor.id, err });
        };
    }

    /// Hot-swap: compile a new module version and restart every
    /// actor onto it. The host, connections, store and WAL never
    /// drop; only actor state resets (Erlang code-change semantics
    /// without state migration — documented limit).
    pub fn hotSwap(self: *Vm, module_bytes: []const u8) !void {
        var new_module = try self.engine.compile(module_bytes);
        // Restart actors onto the new module first; only retire
        // the old module once no instance references it.
        const old = self.module;
        self.module = new_module;
        for (self.actors.items) |actor| self.restart(actor);
        var old_mut = old;
        old_mut.deinit();
        _ = &new_module;
        self.generation += 1;
        self.hotswaps += 1;
    }

    fn hotSwapCommand(self: *Vm, out: *std.ArrayList(u8)) !void {
        if (self.module_path) |path| {
            const bytes = sys_mod.readFile(self.allocator, path, 64 * 1024 * 1024) catch |err| {
                try out.print(self.allocator, "-ERR hotswap read failed: {}\n", .{err});
                return;
            };
            defer self.allocator.free(bytes);
            self.hotSwap(bytes) catch |err| {
                try out.print(self.allocator, "-ERR hotswap compile failed: {}\n", .{err});
                return;
            };
        } else {
            self.embedded_v2 = !self.embedded_v2;
            try self.hotSwap(if (self.embedded_v2) guest_v2 else guest_v1);
        }
        try out.print(self.allocator, "+OK hot-swapped generation {d}\n", .{self.generation});
    }

    const DeliverResult = enum { replied, quit, crashed, out_of_fuel };

    /// Deliver one message to one actor under its fuel budget.
    /// Reply (if any) is appended to `out`.
    fn deliver(self: *Vm, actor: *Actor, line: []const u8, out: *std.ArrayList(u8)) !DeliverResult {
        if (line.len > msg_cap) {
            try out.appendSlice(self.allocator, "-ERR line too long\n");
            return .replied;
        }
        const mem = actor.inst.memory() orelse return error.NoGuestMemory;
        const slice = mem.slice();
        if (actor.msg_ptr + line.len > slice.len or actor.out_ptr + msg_cap > slice.len)
            return error.GuestBufferOutOfRange;
        @memcpy(slice[actor.msg_ptr..][0..line.len], line);
        self.current = actor;
        defer self.current = null;
        actor.inst.setFuel(self.fuel);
        const rc = actor.inst.typedFunc(fn (i32, i32, i32, i32) i32, "handle").call(.{
            @as(i32, @intCast(actor.msg_ptr)),
            @as(i32, @intCast(line.len)),
            @as(i32, @intCast(actor.out_ptr)),
            @as(i32, msg_cap),
        }) catch |err| {
            if (err == error.OutOfFuel) {
                self.fuel_traps += 1;
                self.restart(actor);
                return .out_of_fuel;
            }
            std.debug.print("vm: actor {d} trapped ({s}); restarting\n", .{ actor.id, @errorName(err) });
            self.restart(actor);
            return .crashed;
        };
        // Refresh the slice: a host import may have grown memory.
        const mem2 = actor.inst.memory() orelse return error.NoGuestMemory;
        const slice2 = mem2.slice();
        if (rc >= 0) {
            const n: usize = @intCast(rc);
            try out.appendSlice(self.allocator, slice2[actor.out_ptr..][0..@min(n, msg_cap)]);
            return .replied;
        }
        // Guest encodes quit as -(reply_len) - 2 (+BYE still sent).
        const n: usize = @intCast(-rc - 2);
        try out.appendSlice(self.allocator, slice2[actor.out_ptr..][0..@min(n, msg_cap)]);
        return .quit;
    }

    /// Drain actor mailboxes (send/spawn traffic) with a bounded
    /// number of deliveries so a message storm cannot monopolize
    /// the loop — the mailbox-level fairness guard.
    fn drainMailboxes(self: *Vm) void {
        var budget: usize = 1024;
        var sink: std.ArrayList(u8) = .empty;
        defer sink.deinit(self.allocator);
        while (budget > 0) {
            var progressed = false;
            for (self.actors.items) |actor| {
                if (budget == 0) break;
                if (actor.mailbox.items.len == 0) continue;
                const msg = actor.mailbox.orderedRemove(0);
                defer self.allocator.free(msg);
                sink.clearRetainingCapacity();
                _ = self.deliver(actor, msg, &sink) catch {};
                budget -= 1;
                progressed = true;
            }
            if (!progressed) break;
        }
    }

    /// Execute one protocol line from connection `conn_id`.
    /// HOTSWAP is host-intercepted (VM mode only); everything else
    /// runs inside the pinned WASM actor.
    pub fn execute(self: *Vm, conn_id: u32, line: []const u8, out: *std.ArrayList(u8)) !Outcome {
        const trimmed = std.mem.trim(u8, line, " \t\r");
        if (std.mem.eql(u8, trimmed, "HOTSWAP")) {
            try self.hotSwapCommand(out);
            return .replied;
        }
        const actor = self.actors.items[conn_id % self.pool_len];
        const result = try self.deliver(actor, line, out);
        self.drainMailboxes();
        return switch (result) {
            .replied => .replied,
            .quit => .quit,
            .crashed => .crashed,
            .out_of_fuel => blk: {
                try out.appendSlice(self.allocator, "-ERR actor out of fuel (restarted)\n");
                break :blk .replied;
            },
        };
    }

    pub fn engineKind(self: *Vm) []const u8 {
        return @tagName(self.actors.items[0].inst.engine());
    }

    /// Plug into the raw event loop through its generic executor
    /// hook — event_loop.zig never imports this file.
    pub fn executor(self: *Vm) event_loop_mod.LineExecutor {
        return .{ .ctx = self, .exec_fn = execThunk };
    }

    fn execThunk(ctx: *anyopaque, conn_id: u32, line: []const u8, out: *std.ArrayList(u8)) anyerror!Outcome {
        const self: *Vm = @ptrCast(@alignCast(ctx));
        return self.execute(conn_id, line, out);
    }
};

/// VM serving entry: single epoll loop (zwasm is single-threaded
/// per process), every line executed inside a WASM actor.
pub fn serveVm(
    allocator: std.mem.Allocator,
    store: *Store,
    port: u16,
    vm: *Vm,
) !void {
    std.debug.print(
        "net: epoll vm path active (zwasm {s}, {d} actors, fuel {d}/msg)\n",
        .{ vm.engineKind(), vm.pool_len, vm.fuel },
    );
    try event_loop_mod.serveWithExecutor(allocator, store, port, vm.executor());
}

// -- host imports ----------------------------------------------------------

fn guestSlice(caller: *Caller, ptr: i32, len: i32) []const u8 {
    if (ptr < 0 or len < 0) return &.{};
    const mem = caller.memory() orelse return &.{};
    const slice = mem.slice();
    const p: usize = @intCast(ptr);
    const n: usize = @intCast(len);
    if (p + n > slice.len) return &.{};
    return slice[p..][0..n];
}

fn hostSelfId(caller: *Caller) i32 {
    const vm = caller.data(Vm);
    return if (vm.current) |a| @intCast(a.id) else -1;
}

fn hostLog(caller: *Caller, ptr: i32, len: i32) void {
    const vm = caller.data(Vm);
    const msg = guestSlice(caller, ptr, len);
    const id: i64 = if (vm.current) |a| a.id else -1;
    std.debug.print("vm: actor {d} log: {s}\n", .{ id, msg });
}

fn hostSend(caller: *Caller, to: i32, ptr: i32, len: i32) i32 {
    const vm = caller.data(Vm);
    if (to < 0 or @as(usize, @intCast(to)) >= vm.actors.items.len) return -1;
    const target = vm.actors.items[@intCast(to)];
    if (target.mailbox.items.len >= mailbox_cap) return -1;
    const msg = vm.allocator.dupe(u8, guestSlice(caller, ptr, len)) catch return -1;
    target.mailbox.append(vm.allocator, msg) catch {
        vm.allocator.free(msg);
        return -1;
    };
    return 0;
}

fn hostSpawn(caller: *Caller, module_id: i32) i32 {
    const vm = caller.data(Vm);
    if (module_id != 0) return -1;
    // Spawning instantiates a new instance; the caller's instance
    // is mid-invoke on the same engine (single-threaded). Restore
    // `current` afterwards — instantiate() sets it to the child.
    const parent = vm.current;
    const actor = vm.spawnActor() catch return -1;
    vm.current = parent;
    return @intCast(actor.id);
}

fn hostKvGet(caller: *Caller, kp: i32, kl: i32, op: i32, oc: i32) i32 {
    const vm = caller.data(Vm);
    const key = guestSlice(caller, kp, kl);
    const value = vm.store.get(key, vm.allocator) catch return -1;
    const v = value orelse return -1;
    defer vm.allocator.free(v);
    if (op < 0 or oc < 0) return -1;
    const mem = caller.memory() orelse return -1;
    const slice = mem.slice();
    const p: usize = @intCast(op);
    const cap: usize = @intCast(oc);
    if (p + cap > slice.len) return -1;
    const n = @min(v.len, cap);
    @memcpy(slice[p..][0..n], v[0..n]);
    return @intCast(n);
}

fn hostKvSet(caller: *Caller, kp: i32, kl: i32, vp: i32, vl: i32) i32 {
    const vm = caller.data(Vm);
    // Copy out of guest memory before touching the store: the
    // slices alias the guest's linear memory.
    const key = vm.allocator.dupe(u8, guestSlice(caller, kp, kl)) catch return -1;
    defer vm.allocator.free(key);
    const value = vm.allocator.dupe(u8, guestSlice(caller, vp, vl)) catch return -1;
    defer vm.allocator.free(value);
    vm.store.set(key, value) catch return -1;
    return 0;
}

fn hostKvDel(caller: *Caller, kp: i32, kl: i32) i32 {
    const vm = caller.data(Vm);
    const key = vm.allocator.dupe(u8, guestSlice(caller, kp, kl)) catch return -1;
    defer vm.allocator.free(key);
    const deleted = vm.store.del(key) catch return -1;
    return if (deleted) 1 else 0;
}

fn hostKvIncr(caller: *Caller, kp: i32, kl: i32) i64 {
    const vm = caller.data(Vm);
    const key = vm.allocator.dupe(u8, guestSlice(caller, kp, kl)) catch return -1;
    defer vm.allocator.free(key);
    return vm.store.incr(key) catch -1;
}

fn hostKvAddSet(caller: *Caller, kp: i32, kl: i32, mp: i32, ml: i32) i32 {
    const vm = caller.data(Vm);
    const key = vm.allocator.dupe(u8, guestSlice(caller, kp, kl)) catch return -1;
    defer vm.allocator.free(key);
    const member = vm.allocator.dupe(u8, guestSlice(caller, mp, ml)) catch return -1;
    defer vm.allocator.free(member);
    const tag = vm.store.addSet(key, member) catch return -1;
    vm.allocator.free(tag);
    return 0;
}

fn hostKvHasSet(caller: *Caller, kp: i32, kl: i32, mp: i32, ml: i32) i32 {
    const vm = caller.data(Vm);
    const key = guestSlice(caller, kp, kl);
    const member = guestSlice(caller, mp, ml);
    return if (vm.store.hasSet(key, member)) 1 else 0;
}

// -- tests -----------------------------------------------------------------

const testing = std.testing;

fn execLine(vm: *Vm, conn: u32, line: []const u8) ![]u8 {
    var out: std.ArrayList(u8) = .empty;
    errdefer out.deinit(testing.allocator);
    _ = try vm.execute(conn, line, &out);
    return out.toOwnedSlice(testing.allocator);
}

test "vm: protocol round trip inside wasm actors" {
    var store = Store.init(testing.allocator, "node-a", null, null);
    defer store.deinit();
    var vm = try Vm.init(testing.allocator, &store, .{ .actors = 4 });
    defer vm.deinit();

    const cases = [_][2][]const u8{
        .{ "PING", "+PONG\n" },
        .{ "SET k1 hello", "+OK\n" },
        .{ "GET k1", "$hello\n" },
        .{ "GET missing", "$-1\n" },
        .{ "INCR ctr", ":1\n" },
        .{ "INCR ctr", ":2\n" },
        .{ "ADDSET s m1", "+OK\n" },
        .{ "HASSET s m1", ":1\n" },
        .{ "HASSET s m2", ":0\n" },
        .{ "DEL k1", ":1\n" },
        .{ "GET k1", "$-1\n" },
        .{ "VERSION", "+VM1\n" },
        .{ "BOGUS x", "-ERR unknown command 'BOGUS'\n" },
    };
    for (cases) |c| {
        const reply = try execLine(vm, 0, c[0]);
        defer testing.allocator.free(reply);
        try testing.expectEqualStrings(c[1], reply);
    }
}

test "vm: trap isolation and restart resets actor state" {
    var store = Store.init(testing.allocator, "node-a", null, null);
    defer store.deinit();
    var vm = try Vm.init(testing.allocator, &store, .{ .actors = 2 });
    defer vm.deinit();

    // Warm actor 0 so its handled counter is non-zero.
    for (0..3) |_| {
        const r = try execLine(vm, 0, "PING");
        testing.allocator.free(r);
    }
    var out: std.ArrayList(u8) = .empty;
    defer out.deinit(testing.allocator);
    const outcome = try vm.execute(0, "CRASH", &out);
    try testing.expectEqual(Outcome.crashed, outcome);
    // Other actor unaffected; crashed actor restarted with fresh state.
    const r1 = try execLine(vm, 1, "PING");
    defer testing.allocator.free(r1);
    try testing.expectEqualStrings("+PONG\n", r1);
    const r2 = try execLine(vm, 0, "STATE");
    defer testing.allocator.free(r2);
    try testing.expectEqualStrings(":1\n", r2);
    try testing.expect(vm.restarts_total >= 1);
}

test "vm: fuel budget preempts a spinning actor" {
    var store = Store.init(testing.allocator, "node-a", null, null);
    defer store.deinit();
    var vm = try Vm.init(testing.allocator, &store, .{ .actors = 2, .fuel = 100_000 });
    defer vm.deinit();

    const r = try execLine(vm, 0, "SPIN");
    defer testing.allocator.free(r);
    try testing.expectEqualStrings("-ERR actor out of fuel (restarted)\n", r);
    try testing.expectEqual(@as(u64, 1), vm.fuel_traps);
    // Fairness: the other actor answers immediately after.
    const r2 = try execLine(vm, 1, "PING");
    defer testing.allocator.free(r2);
    try testing.expectEqualStrings("+PONG\n", r2);
}

test "vm: hot-swap restarts actors onto the new module" {
    var store = Store.init(testing.allocator, "node-a", null, null);
    defer store.deinit();
    var vm = try Vm.init(testing.allocator, &store, .{ .actors = 2 });
    defer vm.deinit();

    const before = try execLine(vm, 0, "VERSION");
    defer testing.allocator.free(before);
    try testing.expectEqualStrings("+VM1\n", before);
    const set = try execLine(vm, 0, "SET keep alive");
    defer testing.allocator.free(set);

    const swap = try execLine(vm, 0, "HOTSWAP");
    defer testing.allocator.free(swap);
    try testing.expectEqualStrings("+OK hot-swapped generation 2\n", swap);

    const after = try execLine(vm, 0, "VERSION");
    defer testing.allocator.free(after);
    try testing.expectEqualStrings("+VM2\n", after);
    // Host state (store) survives the swap.
    const got = try execLine(vm, 0, "GET keep");
    defer testing.allocator.free(got);
    try testing.expectEqualStrings("$alive\n", got);
}

test "vm: spawn and send between actors" {
    var store = Store.init(testing.allocator, "node-a", null, null);
    defer store.deinit();
    var vm = try Vm.init(testing.allocator, &store, .{ .actors = 2 });
    defer vm.deinit();

    const spawned = try execLine(vm, 0, "SPAWN");
    defer testing.allocator.free(spawned);
    try testing.expectEqualStrings(":2\n", spawned);
    const sent = try execLine(vm, 0, "SEND 2 PING");
    defer testing.allocator.free(sent);
    try testing.expectEqualStrings(":0\n", sent);
    // Mailbox drained after execute: actor 2 handled the PING.
    try testing.expectEqual(@as(usize, 0), vm.actors.items[2].mailbox.items.len);
    const self_reply = try execLine(vm, 1, "SELF");
    defer testing.allocator.free(self_reply);
    try testing.expectEqualStrings(":1\n", self_reply);
}
