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
//! * zwasm is single-threaded per PROCESS, not merely per Engine
//!   (its include/zwasm.h "Threads" section: stores share
//!   process-global state, e.g. the exception-unwinder table and
//!   the interpreter dispatch table, which is lazily initialized
//!   behind a plain bool). Per-worker Vm instances on separate
//!   threads are therefore NOT safe with this zwasm version; VM
//!   mode is a single host thread regardless of --workers.
//! * One instance per connection does not scale to 50k+ held
//!   connections (each instance carries at least a 64 KiB linear
//!   memory), so connections are pinned round-robin onto a bounded
//!   actor pool (--vm-actors, default 16). Per-connection FIFO
//!   holds because dispatch is synchronous in the epoll loop.
//!   Spawned actors beyond the pool are real extra instances.
//!
//! Guest ABI (vm_guest.zig is the reference guest; external
//! modules must match exactly — signatures are validated at
//! instantiate time, see validateGuestAbi):
//!   imports env.self_id() i32
//!           env.log(ptr, len) void
//!           env.send(to, ptr, len) i32        (0 ok, -1 no actor/full)
//!           env.spawn(module_id) i32         (new actor id, -1 failed)
//!           env.kv_get(kp,kl,op,oc) i32      (full value len, -1 missing;
//!                                              copies min(len, oc) bytes)
//!           env.kv_set(kp,kl,vp,vl) i32      (0 ok, -1 error)
//!           env.kv_del(kp,kl) i32            (1 deleted, 0 absent, -1 error)
//!           env.kv_incr(kp,kl,out) i32       (0 ok + i64 LE at out, -1 error;
//!                                              out-param so a legit -1 value
//!                                              cannot collide with the error)
//!           env.kv_addset(kp,kl,mp,ml) i32   (0 ok, -1 error)
//!           env.kv_hasset(kp,kl,mp,ml) i32   (1 present, 0 absent)
//!   exports memory, init() void,
//!           handle(ptr, len, out, out_cap) i64
//!             bits 0..31: reply length (<= out_cap)
//!             bit 32:     quit after sending the reply
//!             bits 33..63: must be zero (else protocol violation,
//!                          actor is restarted, connection crashed)
//!           msg_buf() i32, out_buf() i32       (host scratch buffers,
//!                                              msg_cap / out_cap bytes)

const std = @import("std");
const zwasm = @import("zwasm");
const kv_mod = @import("kv.zig");
const sys_mod = @import("sys.zig");
const event_loop_mod = @import("event_loop.zig");

const Store = kv_mod.Store;
const Caller = zwasm.Caller;

pub const guest_v1 = @embedFile("vm_guest_v1");
pub const guest_v2 = @embedFile("vm_guest_v2");

/// Pool of 16: dispatch is synchronous on one host thread, so the
/// pool bounds distinct actor state, not throughput. Measured
/// per-instance RSS is ~0.30 MiB (64 KiB guest memory plus zwasm
/// instance/decoded-code state; idle RSS 10.9/15.7/25.2 MiB at
/// 16/32/64 actors), while local throughput was flat across
/// 16/32/64 in interleaved sweeps — so the smaller pool is pure
/// memory saving (~14 MiB vs 64, at any connection count) and a
/// hotter interpreter working set. 16 is still far more state
/// isolation than one thread can execute concurrently.
/// --vm-actors overrides.
pub const default_actors = 16;
pub const default_fuel: u64 = 1_000_000;
pub const max_actors = 4096;
const mailbox_cap = 1024;
/// Guest scratch buffers, sized so msg (8 KiB) + out (4 KiB) +
/// 16 KiB stack + globals fit one 64 KiB linear-memory page.
const msg_cap = 8 * 1024;
const out_cap = 4 * 1024;

pub const Options = struct {
    actors: usize = default_actors,
    fuel: u64 = default_fuel,
    /// Admin commands: client HOTSWAP, client SPAWN, and the
    /// guest spawn import. Default OFF (--vm-admin enables):
    /// without it any client reaching the port could hot-swap
    /// the guest module for every connection or spawn actors up
    /// to max_actors. Pool actors are host-spawned either way.
    admin: bool = false,
    /// External guest module bytes; null = embedded v1.
    module_bytes: ?[]const u8 = null,
    /// Path HOTSWAP reloads from; null = toggle embedded v1/v2.
    module_path: ?[]const u8 = null,
};

pub const Outcome = event_loop_mod.LineOutcome;

const HandleFn = zwasm.TypedFunc(fn (i32, i32, i32, i32) i64);

const Actor = struct {
    id: u32,
    /// Valid only while `alive`. A failed (re)instantiate leaves
    /// alive=false and inst untouched (stale/undefined) — every
    /// use is gated on alive, so there is no double-deinit and no
    /// use of a half-initialized instance.
    inst: zwasm.Instance,
    alive: bool = false,
    /// Cached handle export. Note: zwasm's TypedFunc still passes
    /// the export name to Instance.invoke, which linear-scans the
    /// export table per call — there is no index-based invoke in
    /// the facade, so this only saves rebuilding the wrapper.
    /// Points at &actor.inst; Actor is heap-allocated and never
    /// moves, and the cache is refreshed on every instantiate.
    handle_fn: ?HandleFn = null,
    /// Cached memory view. zwasm.Memory wraps the instance's
    /// *Runtime and slice() reloads rt.memory on every call, so
    /// the cached view stays correct across memory.grow reallocs
    /// — only the slice must be refreshed, never held across a
    /// guest call. Saves inst.memory() (a len check + wrap) twice
    /// per deliver; refreshed on every instantiate, cleared with
    /// handle_fn on restart.
    mem: ?zwasm.Memory = null,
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
    admin: bool = false,
    generation: u64 = 1,
    embedded_v2: bool = false,
    module_path: ?[]const u8,
    current: ?*Actor = null,
    restarts_total: u64 = 0,
    fuel_traps: u64 = 0,
    hotswaps: u64 = 0,
    /// Total queued mailbox messages + which actors hold them.
    /// drainMailboxes is called after every command; with these
    /// the common no-mail case is one compare instead of scanning
    /// every actor, and a drain visits only actors with mail.
    pending_msgs: usize = 0,
    pending_bits: [max_actors / 64]u64 = @splat(0),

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
            .admin = opts.admin,
            .module_path = opts.module_path,
        };
        errdefer self.engine.deinit();
        self.module = try self.engine.compile(opts.module_bytes orelse guest_v1);
        errdefer self.module.deinit();
        self.linker = zwasm.Linker.init(&self.engine);
        errdefer self.linker.deinit();
        // Registered last so it runs first: instances must be
        // deinited before linker/module/engine on pool-spawn
        // failure (previously they leaked and outlived the engine).
        errdefer self.deinitActors();
        try self.defineImports();
        for (0..self.pool_len) |_| {
            _ = try self.spawnActor();
        }
        return self;
    }

    pub fn deinit(self: *Vm) void {
        self.deinitActors();
        self.linker.deinit();
        self.module.deinit();
        self.engine.deinit();
        self.allocator.destroy(self);
    }

    fn deinitActors(self: *Vm) void {
        // Index loop: never hold the actors slice across a call
        // that can run guest code and SPAWN (append may realloc).
        var i: usize = 0;
        while (i < self.actors.items.len) : (i += 1) {
            const actor = self.actors.items[i];
            if (actor.alive) actor.inst.deinit();
            for (actor.mailbox.items) |m| self.allocator.free(m);
            actor.mailbox.deinit(self.allocator);
            self.allocator.destroy(actor);
        }
        self.actors.deinit(self.allocator);
        self.pending_msgs = 0;
        self.pending_bits = @splat(0);
    }

    fn setPendingBit(self: *Vm, id: u32) void {
        self.pending_bits[id / 64] |= @as(u64, 1) << @intCast(id % 64);
    }

    fn clearPendingBit(self: *Vm, id: u32) void {
        self.pending_bits[id / 64] &= ~(@as(u64, 1) << @intCast(id % 64));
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
        try lk.defineFuncCtx("env", "kv_incr", ctx, fn (*Caller, i32, i32, i32) i32, hostKvIncr);
        try lk.defineFuncCtx("env", "kv_addset", ctx, fn (*Caller, i32, i32, i32, i32) i32, hostKvAddSet);
        try lk.defineFuncCtx("env", "kv_hasset", ctx, fn (*Caller, i32, i32, i32, i32) i32, hostKvHasSet);
    }

    /// Instantiate into a dead actor. On any failure the new
    /// instance is deinited here and the actor stays dead
    /// (alive=false) — callers never see a half-live instance.
    fn instantiate(self: *Vm, actor: *Actor) !void {
        std.debug.assert(!actor.alive);
        var inst = try self.linker.instantiate(&self.module, .{
            .fuel = .{ .limited = self.fuel },
            .max_memory_pages = .{ .limited = 32 },
        });
        errdefer inst.deinit();
        try validateGuestAbi(&inst);
        const msg_ptr = try inst.typedFunc(fn () i32, "msg_buf").call(.{});
        const out_ptr = try inst.typedFunc(fn () i32, "out_buf").call(.{});
        if (msg_ptr < 0 or out_ptr < 0) return error.BadGuestBuffer;
        const mem = inst.memory() orelse return error.NoGuestMemory;
        const mem_len = mem.slice().len;
        if (@as(usize, @intCast(msg_ptr)) + msg_cap > mem_len or
            @as(usize, @intCast(out_ptr)) + out_cap > mem_len)
            return error.GuestBufferOutOfRange;
        // init() may call self_id/send/spawn; restore the caller's
        // `current` afterwards (nested spawn from a running actor).
        const prev = self.current;
        self.current = actor;
        defer self.current = prev;
        inst.setFuel(self.fuel);
        try inst.typedFunc(fn () void, "init").call(.{});
        actor.inst = inst;
        actor.alive = true;
        actor.mem = mem;
        actor.msg_ptr = @intCast(msg_ptr);
        actor.out_ptr = @intCast(out_ptr);
        actor.handle_fn = actor.inst.typedFunc(fn (i32, i32, i32, i32) i64, "handle");
    }

    pub fn spawnActor(self: *Vm) !*Actor {
        if (self.actors.items.len >= max_actors) return error.TooManyActors;
        const actor = try self.allocator.create(Actor);
        actor.* = .{
            .id = @intCast(self.actors.items.len),
            .inst = undefined,
        };
        // Append BEFORE instantiate: id == index is the invariant
        // hostSend/execute rely on, and init() may spawn further
        // actors, which must get later ids. If instantiate fails
        // the slot stays as a dead actor (alive=false); deliver()
        // retries it through restart(), so the id is never reused
        // and no instance leaks.
        self.actors.append(self.allocator, actor) catch |err| {
            self.allocator.destroy(actor);
            return err;
        };
        try self.instantiate(actor);
        return actor;
    }

    /// One-for-one supervision: a trapped/fuel-exhausted actor is
    /// replaced with a fresh instance of the current module; its
    /// state resets, its mailbox is dropped, nobody else notices.
    /// If re-instantiate fails the actor stays dead and deliver()
    /// retries on the next message.
    fn restart(self: *Vm, actor: *Actor) void {
        if (actor.alive) {
            actor.inst.deinit();
            actor.alive = false;
            actor.handle_fn = null;
            actor.mem = null;
        }
        self.pending_msgs -= actor.mailbox.items.len;
        self.clearPendingBit(actor.id);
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
    /// without state migration — documented limit). Compile is the
    /// only fallible step and happens before anything changes.
    pub fn hotSwap(self: *Vm, module_bytes: []const u8) !void {
        const new_module = try self.engine.compile(module_bytes);
        // Restart actors onto the new module first; only retire
        // the old module once no instance references it. Actors
        // spawned by init() during the restart are already on the
        // new module, so only the pre-swap count is restarted.
        // Index loop: restart runs guest init(), which may SPAWN
        // and realloc the actors slice.
        const old = self.module;
        self.module = new_module;
        const count = self.actors.items.len;
        var i: usize = 0;
        while (i < count) : (i += 1) self.restart(self.actors.items[i]);
        var old_mut = old;
        old_mut.deinit();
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
            // Flip the flag only after the swap succeeds, or a
            // failed compile desyncs it from the running module
            // and the next HOTSWAP reloads the same version.
            const target = !self.embedded_v2;
            self.hotSwap(if (target) guest_v2 else guest_v1) catch |err| {
                try out.print(self.allocator, "-ERR hotswap compile failed: {}\n", .{err});
                return;
            };
            self.embedded_v2 = target;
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
        if (!actor.alive) {
            // Dead slot (failed spawn/restart): supervision retry.
            self.restart(actor);
            if (!actor.alive) return .crashed;
        }
        const mem = actor.mem orelse return error.NoGuestMemory;
        const slice = mem.slice();
        if (actor.msg_ptr + line.len > slice.len or actor.out_ptr + out_cap > slice.len)
            return error.GuestBufferOutOfRange;
        @memcpy(slice[actor.msg_ptr..][0..line.len], line);
        const prev = self.current;
        self.current = actor;
        defer self.current = prev;
        actor.inst.setFuel(self.fuel);
        const handle_fn = actor.handle_fn orelse return .crashed;
        const rc = handle_fn.call(.{
            @as(i32, @intCast(actor.msg_ptr)),
            @as(i32, @intCast(line.len)),
            @as(i32, @intCast(actor.out_ptr)),
            @as(i32, out_cap),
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
        // Decode the ABI word (see header). Anything outside the
        // defined bits/length is a guest protocol violation, not
        // a host panic: restart the actor, crash the connection.
        const bits: u64 = @bitCast(rc);
        const reply_len: usize = @intCast(bits & 0xffff_ffff);
        const quit = (bits >> 32) & 1 == 1;
        if (bits >> 33 != 0 or reply_len > out_cap) {
            std.debug.print("vm: actor {d} bad handle return 0x{x}; restarting\n", .{ actor.id, bits });
            self.restart(actor);
            return .crashed;
        }
        // Refresh the slice (not the cached view): the guest may
        // have grown memory during handle, reallocating rt.memory.
        const slice2 = mem.slice();
        if (actor.out_ptr + reply_len > slice2.len) {
            self.restart(actor);
            return .crashed;
        }
        try out.appendSlice(self.allocator, slice2[actor.out_ptr..][0..reply_len]);
        return if (quit) .quit else .replied;
    }

    /// Drain actor mailboxes (send/spawn traffic) with a bounded
    /// number of deliveries so a message storm cannot monopolize
    /// the loop — the mailbox-level fairness guard. Round-robin:
    /// one message per pending actor per round. Index/bitset
    /// iteration only: deliver() runs guest code, which may SPAWN
    /// and realloc the actors slice (the old slice-capturing loop
    /// was a use-after-free) or queue more mail (picked up next
    /// round via pending_bits).
    fn drainMailboxes(self: *Vm) void {
        if (self.pending_msgs == 0) return;
        var budget: usize = 1024;
        var sink: std.ArrayList(u8) = .empty;
        defer sink.deinit(self.allocator);
        while (budget > 0 and self.pending_msgs > 0) {
            var progressed = false;
            for (&self.pending_bits, 0..) |*word_ptr, wi| {
                var word = word_ptr.*;
                while (word != 0 and budget > 0) {
                    const bit: usize = @ctz(word);
                    word &= word - 1;
                    const idx = wi * 64 + bit;
                    if (idx >= self.actors.items.len) {
                        self.clearPendingBit(@intCast(idx));
                        continue;
                    }
                    const actor = self.actors.items[idx];
                    if (actor.mailbox.items.len == 0) {
                        self.clearPendingBit(actor.id);
                        continue;
                    }
                    const msg = actor.mailbox.orderedRemove(0);
                    self.pending_msgs -= 1;
                    if (actor.mailbox.items.len == 0) self.clearPendingBit(actor.id);
                    sink.clearRetainingCapacity();
                    _ = self.deliver(actor, msg, &sink) catch {};
                    self.allocator.free(msg);
                    budget -= 1;
                    progressed = true;
                }
                if (budget == 0) break;
            }
            if (!progressed) break;
        }
    }

    /// Execute one protocol line from connection `conn_id`.
    /// HOTSWAP is host-intercepted (VM mode only); everything else
    /// runs inside the pinned WASM actor.
    pub fn execute(self: *Vm, conn_id: u32, line: []const u8, out: *std.ArrayList(u8)) !Outcome {
        // HOTSWAP short-circuit: only a line whose first
        // non-blank byte is 'H' can trim to "HOTSWAP", so the
        // trim+eql runs for HASSET/HOTSWAP-shaped lines only,
        // not every command. Semantics unchanged (exact match
        // after the same trim).
        var start: usize = 0;
        while (start < line.len and
            (line[start] == ' ' or line[start] == '\t' or line[start] == '\r')) : (start += 1)
        {}
        if (start < line.len and line[start] == 'H' and
            std.mem.eql(u8, std.mem.trim(u8, line, " \t\r"), "HOTSWAP"))
        {
            if (!self.admin) {
                try out.appendSlice(self.allocator, "-ERR admin disabled\n");
                return .replied;
            }
            try self.hotSwapCommand(out);
            return .replied;
        }
        // Client SPAWN is an admin command too (the guest would
        // call the spawn import, also gated in hostSpawn for
        // guests that spawn on other commands). Intercept by
        // first token so "SPAWN <anything>" cannot slip past —
        // the guest ignores SPAWN's arguments.
        if (!self.admin and start < line.len and line[start] == 'S') {
            var end = start;
            while (end < line.len and
                line[end] != ' ' and line[end] != '\t' and line[end] != '\r') : (end += 1)
            {}
            if (std.mem.eql(u8, line[start..end], "SPAWN")) {
                try out.appendSlice(self.allocator, "-ERR admin disabled\n");
                return .replied;
            }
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
        if (self.actors.items.len == 0 or !self.actors.items[0].alive) return "none";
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

/// Reject modules whose exports don't match the ABI exactly.
/// zwasm's invoke checks arity only and marshals results by the
/// export's actual type, so an old-ABI module (handle -> i32)
/// would otherwise hand the host a mis-typed result word.
fn validateGuestAbi(inst: *zwasm.Instance) !void {
    const handle = inst.exportFuncSig("handle") orelse return error.BadGuestAbi;
    if (handle.params.len != 4 or handle.results.len != 1) return error.BadGuestAbi;
    for (handle.params) |p| {
        if (std.meta.activeTag(p) != .i32) return error.BadGuestAbi;
    }
    if (std.meta.activeTag(handle.results[0]) != .i64) return error.BadGuestAbi;
    for ([_][]const u8{ "msg_buf", "out_buf" }) |name| {
        const sig = inst.exportFuncSig(name) orelse return error.BadGuestAbi;
        if (sig.params.len != 0 or sig.results.len != 1) return error.BadGuestAbi;
        if (std.meta.activeTag(sig.results[0]) != .i32) return error.BadGuestAbi;
    }
    const init_sig = inst.exportFuncSig("init") orelse return error.BadGuestAbi;
    if (init_sig.params.len != 0 or init_sig.results.len != 0) return error.BadGuestAbi;
}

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
//
// Zero heap allocation in the KV imports: guest slices are passed
// straight to the store, which copies key/value/member
// synchronously before returning (putValueLocked and
// getOrPutOwned dupe key+value, OrSet dupes member+tag, WAL
// appendParts copies into its pending buffer, replication
// payloads are formatted into stack buffers). The guest is not
// running while a host import executes, so the slices cannot
// move under the store.

/// The caller's live linear memory, or null. Fetched once per
/// host import and shared by its slice checks below: the guest
/// is not running during a host import, so the slice cannot move
/// or grow between the checks. Bounds semantics are unchanged —
/// every guest pointer/length is still validated against it.
fn guestMem(caller: *Caller) ?[]u8 {
    const mem = caller.memory() orelse return null;
    return mem.slice();
}

/// Guest slice or null when ptr/len are negative or out of
/// bounds. Null is an ERROR for every caller: the old empty-
/// slice fallback turned an out-of-bounds kv_set into a real
/// write of the empty key/value, and an OOB kv_del into a
/// delete of the empty key.
fn sliceFrom(slice: []const u8, ptr: i32, len: i32) ?[]const u8 {
    if (ptr < 0 or len < 0) return null;
    const p: usize = @intCast(ptr);
    const n: usize = @intCast(len);
    if (p > slice.len or n > slice.len - p) return null;
    return slice[p..][0..n];
}

/// A guest key/value/member slice: in-bounds AND a valid wire
/// token (printable ASCII, 1..256 bytes). The reference guest
/// validates before calling; a custom/hostile guest must not be
/// able to store control bytes, newlines (WAL/replication
/// injection), or oversized tokens through the imports.
fn tokenFrom(slice: []const u8, ptr: i32, len: i32) ?[]const u8 {
    const tok = sliceFrom(slice, ptr, len) orelse return null;
    if (!Store.validToken(tok)) return null;
    return tok;
}

fn outFrom(slice: []u8, ptr: i32, len: i32) ?[]u8 {
    if (ptr < 0 or len < 0) return null;
    const p: usize = @intCast(ptr);
    const n: usize = @intCast(len);
    if (p > slice.len or n > slice.len - p) return null;
    return slice[p..][0..n];
}

fn guestOutSlice(caller: *Caller, ptr: i32, len: i32) ?[]u8 {
    const slice = guestMem(caller) orelse return null;
    return outFrom(slice, ptr, len);
}

fn hostSelfId(caller: *Caller) i32 {
    const vm = caller.data(Vm);
    return if (vm.current) |a| @intCast(a.id) else -1;
}

fn hostLog(caller: *Caller, ptr: i32, len: i32) void {
    const vm = caller.data(Vm);
    const mem = guestMem(caller) orelse return;
    const msg = sliceFrom(mem, ptr, len) orelse return;
    const id: i64 = if (vm.current) |a| a.id else -1;
    // Cap and sanitize: guest bytes must not forge log lines
    // (embedded newlines) or flood the log with one call.
    const capped = msg[0..@min(msg.len, 256)];
    for (capped) |ch| {
        if (ch < 0x20 or ch > 0x7e) {
            std.debug.print("vm: actor {d} log: (binary, {d} bytes)\n", .{ id, msg.len });
            return;
        }
    }
    std.debug.print("vm: actor {d} log: {s}\n", .{ id, capped });
}

fn hostSend(caller: *Caller, to: i32, ptr: i32, len: i32) i32 {
    const vm = caller.data(Vm);
    if (to < 0 or @as(usize, @intCast(to)) >= vm.actors.items.len) return -1;
    const target = vm.actors.items[@intCast(to)];
    if (target.mailbox.items.len >= mailbox_cap) return -1;
    const mem = guestMem(caller) orelse return -1;
    const raw = sliceFrom(mem, ptr, len) orelse return -1;
    // Mailbox messages are delivered as protocol lines: bound
    // the size to the message buffer and reject control bytes.
    if (raw.len > msg_cap) return -1;
    for (raw) |ch| {
        if ((ch < 0x20 and ch != '\t') or ch > 0x7e) return -1;
    }
    const msg = vm.allocator.dupe(u8, raw) catch return -1;
    target.mailbox.append(vm.allocator, msg) catch {
        vm.allocator.free(msg);
        return -1;
    };
    vm.pending_msgs += 1;
    vm.setPendingBit(target.id);
    return 0;
}

fn hostSpawn(caller: *Caller, module_id: i32) i32 {
    const vm = caller.data(Vm);
    // Admin-gated like client SPAWN/HOTSWAP: a guest module must
    // not spawn actors (up to max_actors, each a full instance)
    // unless the operator opted in with --vm-admin.
    if (!vm.admin) return -1;
    if (module_id != 0) return -1;
    // Spawning instantiates a new instance mid-invoke on the same
    // engine (single-threaded); instantiate() restores `current`
    // to the parent actor afterwards.
    const actor = vm.spawnActor() catch return -1;
    return @intCast(actor.id);
}

fn hostKvGet(caller: *Caller, kp: i32, kl: i32, op: i32, oc: i32) i32 {
    const vm = caller.data(Vm);
    const mem = guestMem(caller) orelse return -1;
    const key = tokenFrom(mem, kp, kl) orelse return -1;
    const out = outFrom(mem, op, oc) orelse return -1;
    // Returns the full value length; > out.len means truncated.
    const n = vm.store.getIntoSlice(key, out) orelse return -1;
    return @intCast(@min(n, std.math.maxInt(i32)));
}

fn hostKvSet(caller: *Caller, kp: i32, kl: i32, vp: i32, vl: i32) i32 {
    const vm = caller.data(Vm);
    const mem = guestMem(caller) orelse return -1;
    const key = tokenFrom(mem, kp, kl) orelse return -1;
    const value = tokenFrom(mem, vp, vl) orelse return -1;
    vm.store.set(key, value) catch return -1;
    return 0;
}

fn hostKvDel(caller: *Caller, kp: i32, kl: i32) i32 {
    const vm = caller.data(Vm);
    const mem = guestMem(caller) orelse return -1;
    const key = tokenFrom(mem, kp, kl) orelse return -1;
    const deleted = vm.store.del(key) catch return -1;
    return if (deleted) 1 else 0;
}

fn hostKvIncr(caller: *Caller, kp: i32, kl: i32, out_ptr: i32) i32 {
    const vm = caller.data(Vm);
    const out = guestOutSlice(caller, out_ptr, 8) orelse return -1;
    const mem = guestMem(caller) orelse return -1;
    const key = tokenFrom(mem, kp, kl) orelse return -1;
    const value = vm.store.incr(key) catch return -1;
    std.mem.writeInt(i64, out[0..8], value, .little);
    return 0;
}

fn hostKvAddSet(caller: *Caller, kp: i32, kl: i32, mp: i32, ml: i32) i32 {
    const vm = caller.data(Vm);
    const mem = guestMem(caller) orelse return -1;
    const key = tokenFrom(mem, kp, kl) orelse return -1;
    const member = tokenFrom(mem, mp, ml) orelse return -1;
    var tag_buf: [128]u8 = undefined;
    _ = vm.store.addSetFast(key, member, &tag_buf) catch return -1;
    return 0;
}

fn hostKvHasSet(caller: *Caller, kp: i32, kl: i32, mp: i32, ml: i32) i32 {
    const vm = caller.data(Vm);
    const mem = guestMem(caller) orelse return 0;
    const key = tokenFrom(mem, kp, kl) orelse return 0;
    const member = tokenFrom(mem, mp, ml) orelse return 0;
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
    var vm = try Vm.init(testing.allocator, &store, .{ .actors = 2, .admin = true });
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
    var vm = try Vm.init(testing.allocator, &store, .{ .actors = 2, .admin = true });
    defer vm.deinit();

    const spawned = try execLine(vm, 0, "SPAWN");
    defer testing.allocator.free(spawned);
    try testing.expectEqualStrings(":2\n", spawned);
    const sent = try execLine(vm, 0, "SEND 2 PING");
    defer testing.allocator.free(sent);
    try testing.expectEqualStrings(":0\n", sent);
    // Mailbox drained after execute: actor 2 handled the PING.
    try testing.expectEqual(@as(usize, 0), vm.actors.items[2].mailbox.items.len);
    try testing.expectEqual(@as(usize, 0), vm.pending_msgs);
    const self_reply = try execLine(vm, 1, "SELF");
    defer testing.allocator.free(self_reply);
    try testing.expectEqualStrings(":1\n", self_reply);
}

test "vm: HOTSWAP and SPAWN are admin-disabled by default" {
    var store = Store.init(testing.allocator, "node-a", null, null);
    defer store.deinit();
    var vm = try Vm.init(testing.allocator, &store, .{ .actors = 2 });
    defer vm.deinit();
    try testing.expect(!vm.admin);

    const swap = try execLine(vm, 0, "HOTSWAP");
    defer testing.allocator.free(swap);
    try testing.expectEqualStrings("-ERR admin disabled\n", swap);
    const spawn = try execLine(vm, 0, "SPAWN");
    defer testing.allocator.free(spawn);
    try testing.expectEqualStrings("-ERR admin disabled\n", spawn);
    // Args do not slip SPAWN past the gate.
    const spawn_args = try execLine(vm, 0, "SPAWN please");
    defer testing.allocator.free(spawn_args);
    try testing.expectEqualStrings("-ERR admin disabled\n", spawn_args);

    // Nothing swapped, nothing spawned, normal commands unaffected.
    try testing.expectEqual(@as(usize, 2), vm.actors.items.len);
    try testing.expectEqual(@as(u64, 0), vm.hotswaps);
    const version = try execLine(vm, 0, "VERSION");
    defer testing.allocator.free(version);
    try testing.expectEqualStrings("+VM1\n", version);
    const ping = try execLine(vm, 0, "PING");
    defer testing.allocator.free(ping);
    try testing.expectEqualStrings("+PONG\n", ping);
}
