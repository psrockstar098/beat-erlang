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
//! * Multi-worker: serveVm runs one reactor thread per worker,
//!   each with its OWN Vm (Engine/Linker/actor pool) on
//!   SO_REUSEPORT — Erlang-scheduler shape. Upstream zwasm
//!   documents single-threaded-per-process (include/zwasm.h
//!   "Threads"); the audit in docs/vm.md shows every
//!   process-global on the interpreter+Linker path is either
//!   read-only after a main-thread pre-warm (dispatch table),
//!   comptime-off in ReleaseFast (dbg/trace/call-profile), or
//!   test-only counters, and the JIT-only globals (trap/EH
//!   registries, signal handlers) are never touched by the
//!   Linker path. That is evidence, not an upstream guarantee:
//!   BEAT_VM_WORKERS=1 restores the single-thread shape, and a
//!   zwasm upgrade must re-run the audit + the multi-thread
//!   hammer test below.
//! * One instance per connection does not scale to 50k+ held
//!   connections (each instance carries at least a 64 KiB linear
//!   memory), so connections are pinned round-robin onto a bounded
//!   actor pool (--vm-actors, default 4). Per-connection FIFO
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
//!           env.kv_get(kp,kl,op,oc) i32      (full value len, -1 missing,
//!                                              -2 bad key; copies
//!                                              min(len, oc) bytes)
//!           env.kv_set(kp,kl,vp,vl) i32      (0 ok, -1 error, -2 bad token)
//!           env.kv_del(kp,kl) i32            (1 deleted, 0 absent, -1 error,
//!                                              -2 bad key)
//!           env.kv_incr(kp,kl,out) i32       (0 ok + i64 LE at out, -1 error,
//!                                              -2 bad key; out-param so a
//!                                              legit -1 value cannot collide
//!                                              with the error)
//!           env.kv_addset(kp,kl,mp,ml) i32   (0 ok, -1 error, -2 bad token)
//!           env.kv_hasset(kp,kl,mp,ml) i32   (1 present, 0 absent,
//!                                              -2 bad token)
//!           env.kv_delset(kp,kl,mp,ml) i32   (1 removed, 0 absent,
//!                                              -1 error, -2 bad token)
//!           env.kv_card(kp,kl) i32           (count, -2 bad key)
//!           env.kv_members(kp,kl,op,oc) i32  (reply len, -2 bad key,
//!                                              -3 reply > out buffer)
//!           env.kv_incrby(kp,kl,delta,out) i32 (0 + i64 at out,
//!                                              -2 bad key, -3 overflow)
//!           env.kv_expire(kp,kl,secs) i32    (1 exists, 0 absent,
//!                                              -2 bad key)
//!           env.kv_ttl(kp,kl,out) i32        (0 + i64 at out, -2 bad key)
//!           env.kv_publish(cp,cl,mp,ml) i32  (queued count, -2 bad
//!                                              channel, -3 bad message)
//!           env.kv_hset(kp,kl,fp,fl,vp,vl) i32 (1 new, 0 existing,
//!                                              -2 bad token, -3 bad value)
//!           env.kv_hget(kp,kl,fp,fl,op,oc) i32 (full len, -1 missing,
//!                                              -2 bad token, -4 HELLO 2)
//!           env.kv_hdel(kp,kl,fp,fl) i32    (1 removed, 0 absent, -2)
//!           env.kv_hlen(kp,kl) i32          (count, -2 bad key)
//!           env.kv_hincrby(kp,kl,fp,fl,delta,out) i32
//!                                             (0 + i64, -2, -3 overflow,
//!                                              -4 not an integer)
//!           env.kv_hgetall(kp,kl,op,oc) i32 (reply len, -2, -3 > buf,
//!                                              -4 HELLO 2)
//!           env.kv_channels(pp,pl,op,oc) i32 (reply len; pl 0 = no
//!                                              pattern, -2 bad pattern,
//!                                              -3 > buf)
//!   kv_get also returns -4 when the value needs HELLO 2 (the
//!   guest speaks v1 lines only; HELLO 2 is host-rejected).
//!   SUBSCRIBE is host-intercepted in the epoll layer (both
//!   raw and VM): subscriptions are connection state, and
//!   deliveries bypass the guest entirely.
//!   Bad token (-2) is distinct from missing/error so the guest
//!   does not re-validate tokens in interpreted code: the host
//!   validates once, natively, before touching the store, and
//!   the guest maps -2 to the same wire error it used to
//!   produce from its own check. Out-of-bounds guest pointers
//!   stay -1 (0 for kv_hasset), as before.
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

/// Pool of 4 per worker: dispatch is synchronous on one host
/// thread, so the pool bounds distinct actor state, not
/// throughput. Measured per-instance RSS is ~0.31 MiB (64 KiB
/// guest memory plus zwasm instance/decoded-code state), and
/// memory scales workers x actors: idle RSS at 4 workers was
/// 27.5/17.3/12.4/9.9 MiB for 16/8/4/2 actors per worker
/// (2026-12-12). Local A/B, interleaved: 4 beat 16 on ops/s
/// at 2000 conns pipeline-1 (28.3-29.6k vs 26.3-27.8k, same
/// server CPU, RSS 19.6 vs 35.3 MiB) and matched it at
/// pipeline-64 — the smaller pool is a hotter interpreter
/// working set, not a throughput cap. 4 is still more state
/// isolation than one thread can execute concurrently;
/// --vm-actors overrides for state-heavy guests.
pub const default_actors = 4;
pub const default_fuel: u64 = 1_000_000;
pub const max_actors = 4096;
pub const max_workers = 32;
const mailbox_cap = 1024;
/// Guest scratch buffers, sized so msg (8 KiB) + out (4 KiB) +
/// 16 KiB stack + globals fit one 64 KiB linear-memory page.
const msg_cap = 8 * 1024;
const out_cap = 16 * 1024;

pub const Options = struct {
    actors: usize = default_actors,
    fuel: u64 = default_fuel,
    /// Reactor workers for serveVm: 0 = one per CPU (cap
    /// max_workers), 1 = single host thread. Each worker owns a
    /// full Vm (Engine + actor pool); BEAT_VM_WORKERS overrides
    /// at serve time. Actor ids are per-worker (SELF/SPAWN/SEND
    /// are worker-local, like node-local pids); the store, WAL
    /// and hot-swap generation are shared.
    workers: usize = 0,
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

/// Hot-swap coordination across worker Vms. The worker that
/// receives HOTSWAP swaps itself, then publishes the new
/// generation here; every other worker swaps itself lazily at
/// its next execute(), before handling the line — so VERSION
/// never reports a stale module once a worker has served a
/// post-swap command, and no worker thread ever touches
/// another worker's Engine/actors.
pub const SharedState = struct {
    mutex: sys_mod.Mutex = .{},
    generation: std.atomic.Value(u64) = .init(1),
    embedded_v2: std.atomic.Value(bool) = .init(false),
};

/// WASM-actor variant host; isolation/fuel/hot-swap, slower than raw.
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
    workers_opt: usize = 0,
    generation: u64 = 1,
    embedded_v2: bool = false,
    module_path: ?[]const u8,
    /// Borrowed external module bytes (Options.module_bytes),
    /// retained so serveVm can clone worker Vms onto the same
    /// module. The caller keeps the bytes alive while serving.
    module_bytes: ?[]const u8 = null,
    /// Non-null only in multi-worker serving (serveVm wires it).
    shared: ?*SharedState = null,
    /// Last shared generation this worker failed to swap to;
    /// not retried until a newer generation is published, so a
    /// bad module file cannot spin a compile per message.
    swap_failed_gen: u64 = 0,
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
            .workers_opt = opts.workers,
            .module_path = opts.module_path,
            .module_bytes = opts.module_bytes,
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
        try lk.defineFuncCtx("env", "kv_delset", ctx, fn (*Caller, i32, i32, i32, i32) i32, hostKvDelSet);
        try lk.defineFuncCtx("env", "kv_card", ctx, fn (*Caller, i32, i32) i32, hostKvCard);
        try lk.defineFuncCtx("env", "kv_members", ctx, fn (*Caller, i32, i32, i32, i32) i32, hostKvMembers);
        try lk.defineFuncCtx("env", "kv_incrby", ctx, fn (*Caller, i32, i32, i64, i32) i32, hostKvIncrBy);
        try lk.defineFuncCtx("env", "kv_expire", ctx, fn (*Caller, i32, i32, i64) i32, hostKvExpire);
        try lk.defineFuncCtx("env", "kv_ttl", ctx, fn (*Caller, i32, i32, i32) i32, hostKvTtl);
        try lk.defineFuncCtx("env", "kv_publish", ctx, fn (*Caller, i32, i32, i32, i32) i32, hostKvPublish);
        try lk.defineFuncCtx("env", "kv_hset", ctx, fn (*Caller, i32, i32, i32, i32, i32, i32) i32, hostKvHSet);
        try lk.defineFuncCtx("env", "kv_hget", ctx, fn (*Caller, i32, i32, i32, i32, i32, i32) i32, hostKvHGet);
        try lk.defineFuncCtx("env", "kv_hdel", ctx, fn (*Caller, i32, i32, i32, i32) i32, hostKvHDel);
        try lk.defineFuncCtx("env", "kv_hlen", ctx, fn (*Caller, i32, i32) i32, hostKvHLen);
        try lk.defineFuncCtx("env", "kv_hincrby", ctx, fn (*Caller, i32, i32, i32, i32, i64, i32) i32, hostKvHIncrBy);
        try lk.defineFuncCtx("env", "kv_hgetall", ctx, fn (*Caller, i32, i32, i32, i32) i32, hostKvHGetAll);
        try lk.defineFuncCtx("env", "kv_channels", ctx, fn (*Caller, i32, i32, i32, i32) i32, hostKvChannels);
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

    /// Swap this worker onto `target_v2` (embedded) or a fresh
    /// read of module_path. Caller owns generation bookkeeping;
    /// on failure nothing changes (hotSwap compiles first).
    fn swapTo(self: *Vm, target_v2: bool) !void {
        if (self.module_path) |path| {
            const bytes = try sys_mod.readFile(self.allocator, path, 64 * 1024 * 1024);
            defer self.allocator.free(bytes);
            try self.hotSwap(bytes);
        } else {
            try self.hotSwap(if (target_v2) guest_v2 else guest_v1);
            self.embedded_v2 = target_v2;
        }
    }

    fn hotSwapCommand(self: *Vm, out: *std.ArrayList(u8)) !void {
        if (self.shared) |shared| {
            // Serialize concurrent HOTSWAPs on different workers:
            // each toggles exactly once. Swap self first, publish
            // only on success — a failed compile bumps nothing,
            // so other workers never chase a broken generation.
            shared.mutex.lock();
            defer shared.mutex.unlock();
            const target = !shared.embedded_v2.load(.acquire);
            self.swapTo(target) catch |err| {
                try out.print(self.allocator, "-ERR hotswap failed: {}\n", .{err});
                return;
            };
            const gen = shared.generation.load(.acquire) + 1;
            shared.embedded_v2.store(target, .release);
            shared.generation.store(gen, .release);
            self.generation = gen;
            self.swap_failed_gen = 0;
            try out.print(self.allocator, "+OK hot-swapped generation {d}\n", .{gen});
            return;
        }
        // Flip the flag only after the swap succeeds, or a
        // failed compile desyncs it from the running module
        // and the next HOTSWAP reloads the same version.
        self.swapTo(!self.embedded_v2) catch |err| {
            try out.print(self.allocator, "-ERR hotswap failed: {}\n", .{err});
            return;
        };
        try out.print(self.allocator, "+OK hot-swapped generation {d}\n", .{self.generation});
    }

    /// Multi-worker lazy hot-swap: if another worker published a
    /// newer generation, swap this worker onto it before serving
    /// the next line. Direct to the current target even when
    /// several generations behind (embedded parity / file
    /// contents are the target state, not a delta chain).
    fn syncShared(self: *Vm) void {
        const shared = self.shared orelse return;
        const gen = shared.generation.load(.acquire);
        if (gen == self.generation or gen == self.swap_failed_gen) return;
        self.swapTo(shared.embedded_v2.load(.acquire)) catch |err| {
            std.debug.print("vm: worker hot-swap to generation {d} failed: {}\n", .{ gen, err });
            self.swap_failed_gen = gen;
            return;
        };
        self.generation = gen;
        self.swap_failed_gen = 0;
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
        // One atomic load in multi-worker mode; null-shared
        // (single worker / unit tests) skips entirely.
        self.syncShared();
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

fn resolveWorkers(vm: *Vm) usize {
    // BEAT_VM_WORKERS overrides Options.workers: the operational
    // escape hatch back to single-thread (and the A/B knob).
    if (std.c.getenv("BEAT_VM_WORKERS")) |raw| {
        const text = std.mem.span(raw);
        if (std.fmt.parseInt(usize, text, 10)) |n| {
            return @max(1, @min(n, max_workers));
        } else |_| {}
    }
    if (vm.workers_opt != 0) return @max(1, @min(vm.workers_opt, max_workers));
    const cpus = std.Thread.getCpuCount() catch 1;
    return @max(1, @min(cpus, max_workers));
}

/// VM serving entry. One reactor thread per worker on
/// SO_REUSEPORT, each worker owning a full Vm (own zwasm
/// Engine/Linker/actor pool) — the Erlang scheduler shape.
/// The passed `vm` is worker 0; clones are built here from its
/// options so main.zig wiring is unchanged. Store/WAL are the
/// shared, mutex-guarded host state raw multi already uses;
/// actor ids and mailboxes are worker-local; hot-swap
/// generation is shared (see SharedState). workers == 1 is
/// exactly the old single-loop path.
pub fn serveVm(
    allocator: std.mem.Allocator,
    store: *Store,
    port: u16,
    vm: *Vm,
) !void {
    const workers = resolveWorkers(vm);
    std.debug.print(
        "net: epoll vm path active (zwasm {s}, {d} worker(s), {d} actors/worker, fuel {d}/msg)\n",
        .{ vm.engineKind(), workers, vm.pool_len, vm.fuel },
    );
    if (workers == 1) {
        try event_loop_mod.serveWithExecutor(allocator, store, port, vm.executor());
        return;
    }

    // Pre-warm: worker 0 was fully initialized on this thread
    // (compile + instantiate + init() invoke), so zwasm's lazily
    // initialized process-global dispatch table is populated and
    // read-only before any worker thread starts. That is the
    // one global the interpreter path reads per instruction;
    // the rest of the audit is in docs/vm.md.
    const shared = try allocator.create(SharedState);
    shared.* = .{
        .generation = .init(vm.generation),
        .embedded_v2 = .init(vm.embedded_v2),
    };
    vm.shared = shared;

    // Clone module bytes: external module if given, else the
    // embedded version worker 0 currently runs. Kept alive for
    // the whole serve (worker threads read it at init).
    var file_bytes: ?[]u8 = null;
    defer if (file_bytes) |b| allocator.free(b);
    const clone_bytes: ?[]const u8 = if (vm.module_bytes) |b|
        b
    else if (vm.module_path) |path| blk: {
        file_bytes = try sys_mod.readFile(allocator, path, 64 * 1024 * 1024);
        break :blk file_bytes.?;
    } else if (vm.embedded_v2)
        guest_v2
    else
        guest_v1;

    // Each extra worker builds its Vm ON ITS OWN THREAD.
    // Load-bearing: zwasm caches the native-stack limit per
    // Runtime from the first calling thread
    // (runtime.zig native_stack_limit, #695) — instances
    // instantiated on the main thread trap CallStackExhausted
    // when first called from a worker thread whose stack sits
    // below the main thread's limit. Measured: exactly that
    // trap storm before this shape. Same rule for restarts,
    // spawns and hot-swaps: they already run on the owning
    // worker thread, so their fresh instances cache correctly.
    const cfgs = try allocator.alloc(WorkerCfg, workers - 1);
    for (cfgs, 1..) |*cfg, i| {
        cfg.* = .{
            .allocator = allocator,
            .store = store,
            .port = port,
            .worker_id = @intCast(i),
            .shared = shared,
            .actors = vm.pool_len,
            .fuel = vm.fuel,
            .admin = vm.admin,
            .module_bytes = clone_bytes,
            .module_path = vm.module_path,
            .generation = vm.generation,
            .embedded_v2 = vm.embedded_v2,
        };
    }
    const threads = try allocator.alloc(std.Thread, workers - 1);
    var spawned: usize = 0;
    for (threads, cfgs) |*thread, *cfg| {
        thread.* = std.Thread.spawn(.{}, vmWorkerMain, .{cfg}) catch |err| {
            std.debug.print("vm: cannot spawn worker {d}: {}; exiting\n", .{ cfg.worker_id, err });
            std.process.exit(1);
        };
        spawned += 1;
    }

    var server0 = try event_loop_mod.EpollServer.initOptions(allocator, store, port, .{
        .reuse_port = true,
        .executor = vm.executor(),
        .worker_id = 0,
        // Same round budgets as serveWithExecutor: an
        // interpreter command costs ~10-25 us, so rounds
        // stay short enough to keep accepts flowing.
        .round_visit_budget = 1024,
        .round_command_budget = 1024,
        .round_time_budget_ms = 2,
        .accept_budget = 512,
    });
    std.debug.print("listening on 0.0.0.0:{d}\n", .{port});
    vmReactorMain(&server0, port);
    for (threads[0..spawned]) |thread| thread.join();
}

const WorkerCfg = struct {
    allocator: std.mem.Allocator,
    store: *Store,
    port: u16,
    worker_id: u16,
    shared: *SharedState,
    actors: usize,
    fuel: u64,
    admin: bool,
    module_bytes: ?[]const u8,
    module_path: ?[]const u8,
    generation: u64,
    embedded_v2: bool,
};

fn vmWorkerMain(cfg: *WorkerCfg) void {
    const vm = Vm.init(cfg.allocator, cfg.store, .{
        .actors = cfg.actors,
        .fuel = cfg.fuel,
        .admin = cfg.admin,
        .module_bytes = cfg.module_bytes,
        .module_path = cfg.module_path,
    }) catch |err| {
        std.debug.print("vm: worker {d} init failed: {}; exiting\n", .{ cfg.worker_id, err });
        std.process.exit(1);
    };
    vm.generation = cfg.generation;
    vm.embedded_v2 = cfg.embedded_v2;
    vm.shared = cfg.shared;
    // If a HOTSWAP landed while this worker was initializing,
    // converge before serving (execute() also checks).
    vm.syncShared();
    var server = event_loop_mod.EpollServer.initOptions(cfg.allocator, cfg.store, cfg.port, .{
        .reuse_port = true,
        .executor = vm.executor(),
        .worker_id = cfg.worker_id,
        .round_visit_budget = 1024,
        .round_command_budget = 1024,
        .round_time_budget_ms = 2,
        .accept_budget = 512,
    }) catch |err| {
        std.debug.print("vm: worker {d} server init failed: {}; exiting\n", .{ cfg.worker_id, err });
        std.process.exit(1);
    };
    vmReactorMain(&server, cfg.port);
}

fn vmReactorMain(server: *event_loop_mod.EpollServer, port: u16) void {
    server.run(port) catch |err| {
        std.debug.print(
            "vm: worker {d} failed: {}; exiting\n",
            .{ server.worker_id, err },
        );
        std.process.exit(1);
    };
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
/// token (printable ASCII, 1..256 bytes). The host is the only
/// validator (the guest used to duplicate this in interpreted
/// code, ~90 fuel per token); a custom/hostile guest still
/// cannot store control bytes, newlines (WAL/replication
/// injection), or oversized tokens through the imports.
/// `bad` (in-bounds but not a wire token) is reported to the
/// guest as -2 so it can emit its bad-token wire error;
/// `oob` (negative/out-of-bounds ptr/len) stays the generic
/// error it always was.
const TokenResult = union(enum) { ok: []const u8, oob, bad };

fn tokenFrom(slice: []const u8, ptr: i32, len: i32) TokenResult {
    const tok = sliceFrom(slice, ptr, len) orelse return .oob;
    if (!Store.validToken(tok)) return .bad;
    return .{ .ok = tok };
}

/// A guest value/message slice: printable ASCII, 1..4096.
fn valueFrom(slice: []const u8, ptr: i32, len: i32) TokenResult {
    const tok = sliceFrom(slice, ptr, len) orelse return .oob;
    if (!Store.validValueToken(tok)) return .bad;
    return .{ .ok = tok };
}

fn outFrom(slice: []u8, ptr: i32, len: i32) ?[]u8 {
    if (ptr < 0 or len < 0) return null;
    const p: usize = @intCast(ptr);
    const n: usize = @intCast(len);
    if (p > slice.len or n > slice.len - p) return null;
    return slice[p..][0..n];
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
    const key = switch (tokenFrom(mem, kp, kl)) {
        .ok => |t| t,
        .bad => return -2,
        .oob => return -1,
    };
    const out = outFrom(mem, op, oc) orelse return -1;
    // Via getInto (v1): a binary/large/empty value is -4
    // (value requires HELLO 2), never raw bytes into the
    // guest's line reply. Returns the full value length;
    // > out.len means truncated.
    var buf: std.ArrayList(u8) = .empty;
    defer buf.deinit(vm.allocator);
    vm.store.getInto(key, &buf) catch |err| {
        return if (err == error.ValueRequiresHello2) -4 else -1;
    };
    if (std.mem.eql(u8, buf.items, "$-1")) return -1;
    const value = buf.items[1..]; // strip '$'
    const n = @min(value.len, out.len);
    @memcpy(out[0..n], value[0..n]);
    return @intCast(@min(value.len, std.math.maxInt(i32)));
}

fn hostKvSet(caller: *Caller, kp: i32, kl: i32, vp: i32, vl: i32) i32 {
    const vm = caller.data(Vm);
    const mem = guestMem(caller) orelse return -1;
    const key = switch (tokenFrom(mem, kp, kl)) {
        .ok => |t| t,
        .bad => return -2,
        .oob => return -1,
    };
    const value = switch (valueFrom(mem, vp, vl)) {
        .ok => |t| t,
        .bad => return -3,
        .oob => return -1,
    };
    vm.store.set(key, value) catch return -1;
    return 0;
}

fn hostKvDel(caller: *Caller, kp: i32, kl: i32) i32 {
    const vm = caller.data(Vm);
    const mem = guestMem(caller) orelse return -1;
    const key = switch (tokenFrom(mem, kp, kl)) {
        .ok => |t| t,
        .bad => return -2,
        .oob => return -1,
    };
    const deleted = vm.store.del(key) catch return -1;
    return if (deleted) 1 else 0;
}

fn hostKvIncr(caller: *Caller, kp: i32, kl: i32, out_ptr: i32) i32 {
    const vm = caller.data(Vm);
    const mem = guestMem(caller) orelse return -1;
    const key = switch (tokenFrom(mem, kp, kl)) {
        .ok => |t| t,
        .bad => return -2,
        .oob => return -1,
    };
    const out = outFrom(mem, out_ptr, 8) orelse return -1;
    const value = vm.store.incr(key) catch return -1;
    std.mem.writeInt(i64, out[0..8], value, .little);
    return 0;
}

fn hostKvAddSet(caller: *Caller, kp: i32, kl: i32, mp: i32, ml: i32) i32 {
    const vm = caller.data(Vm);
    const mem = guestMem(caller) orelse return -1;
    const key = switch (tokenFrom(mem, kp, kl)) {
        .ok => |t| t,
        .bad => return -2,
        .oob => return -1,
    };
    const member = switch (tokenFrom(mem, mp, ml)) {
        .ok => |t| t,
        .bad => return -2,
        .oob => return -1,
    };
    var tag_buf: [128]u8 = undefined;
    _ = vm.store.addSetFast(key, member, &tag_buf) catch return -1;
    return 0;
}

fn hostKvHasSet(caller: *Caller, kp: i32, kl: i32, mp: i32, ml: i32) i32 {
    const vm = caller.data(Vm);
    const mem = guestMem(caller) orelse return 0;
    const key = switch (tokenFrom(mem, kp, kl)) {
        .ok => |t| t,
        .bad => return -2,
        .oob => return 0,
    };
    const member = switch (tokenFrom(mem, mp, ml)) {
        .ok => |t| t,
        .bad => return -2,
        .oob => return 0,
    };
    return if (vm.store.hasSet(key, member)) 1 else 0;
}

fn hostKvDelSet(caller: *Caller, kp: i32, kl: i32, mp: i32, ml: i32) i32 {
    const vm = caller.data(Vm);
    const mem = guestMem(caller) orelse return -1;
    const key = switch (tokenFrom(mem, kp, kl)) {
        .ok => |t| t,
        .bad => return -2,
        .oob => return -1,
    };
    const member = switch (tokenFrom(mem, mp, ml)) {
        .ok => |t| t,
        .bad => return -2,
        .oob => return -1,
    };
    const removed = vm.store.delSet(key, member) catch return -1;
    return if (removed) 1 else 0;
}

fn hostKvCard(caller: *Caller, kp: i32, kl: i32) i32 {
    const vm = caller.data(Vm);
    const mem = guestMem(caller) orelse return -1;
    const key = switch (tokenFrom(mem, kp, kl)) {
        .ok => |t| t,
        .bad => return -2,
        .oob => return -1,
    };
    return @intCast(@min(vm.store.card(key), std.math.maxInt(i32)));
}

/// Writes the MEMBERS reply body (`*n\n$m\n...`) into guest
/// memory. Returns its length, -2 bad key, -3 reply larger
/// than the guest out buffer or the store array cap, -4 a
/// member requires HELLO 2, -1 error.
fn hostKvMembers(caller: *Caller, kp: i32, kl: i32, op: i32, oc: i32) i32 {
    const vm = caller.data(Vm);
    const mem = guestMem(caller) orelse return -1;
    const key = switch (tokenFrom(mem, kp, kl)) {
        .ok => |t| t,
        .bad => return -2,
        .oob => return -1,
    };
    const out = outFrom(mem, op, oc) orelse return -1;
    var buf: std.ArrayList(u8) = .empty;
    defer buf.deinit(vm.allocator);
    vm.store.membersInto(key, &buf) catch |err| {
        return switch (err) {
            error.ValueRequiresHello2 => -4,
            error.ReplyTooLarge => -3,
            else => -1,
        };
    };
    if (buf.items.len > out.len) return -3;
    @memcpy(out[0..buf.items.len], buf.items);
    return @intCast(buf.items.len);
}

fn hostKvIncrBy(caller: *Caller, kp: i32, kl: i32, delta: i64, out_ptr: i32) i32 {
    const vm = caller.data(Vm);
    const mem = guestMem(caller) orelse return -1;
    const key = switch (tokenFrom(mem, kp, kl)) {
        .ok => |t| t,
        .bad => return -2,
        .oob => return -1,
    };
    const out = outFrom(mem, out_ptr, 8) orelse return -1;
    const value = vm.store.incrBy(key, vm.store.node_id, delta) catch |err| {
        return if (err == error.Overflow) -3 else -1;
    };
    std.mem.writeInt(i64, out[0..8], value, .little);
    return 0;
}

fn hostKvExpire(caller: *Caller, kp: i32, kl: i32, seconds: i64) i32 {
    const vm = caller.data(Vm);
    const mem = guestMem(caller) orelse return -1;
    const key = switch (tokenFrom(mem, kp, kl)) {
        .ok => |t| t,
        .bad => return -2,
        .oob => return -1,
    };
    const existed = vm.store.expire(key, seconds) catch return -1;
    return if (existed) 1 else 0;
}

fn hostKvTtl(caller: *Caller, kp: i32, kl: i32, out_ptr: i32) i32 {
    const vm = caller.data(Vm);
    const mem = guestMem(caller) orelse return -1;
    const key = switch (tokenFrom(mem, kp, kl)) {
        .ok => |t| t,
        .bad => return -2,
        .oob => return -1,
    };
    const out = outFrom(mem, out_ptr, 8) orelse return -1;
    std.mem.writeInt(i64, out[0..8], vm.store.ttl(key), .little);
    return 0;
}

fn hostKvPublish(caller: *Caller, cp: i32, cl: i32, mp: i32, ml: i32) i32 {
    const vm = caller.data(Vm);
    const mem = guestMem(caller) orelse return -1;
    const channel = switch (tokenFrom(mem, cp, cl)) {
        .ok => |t| t,
        .bad => return -2,
        .oob => return -1,
    };
    const msg = switch (valueFrom(mem, mp, ml)) {
        .ok => |t| t,
        .bad => return -3,
        .oob => return -1,
    };
    return @intCast(@min(vm.store.publish(channel, msg), std.math.maxInt(i32)));
}

fn hostKvHSet(caller: *Caller, kp: i32, kl: i32, fp: i32, fl: i32, vp: i32, vl: i32) i32 {
    const vm = caller.data(Vm);
    const mem = guestMem(caller) orelse return -1;
    const key = switch (tokenFrom(mem, kp, kl)) {
        .ok => |t| t,
        .bad => return -2,
        .oob => return -1,
    };
    const field = switch (tokenFrom(mem, fp, fl)) {
        .ok => |t| t,
        .bad => return -2,
        .oob => return -1,
    };
    const value = switch (valueFrom(mem, vp, vl)) {
        .ok => |t| t,
        .bad => return -3,
        .oob => return -1,
    };
    const is_new = vm.store.hset(key, field, value) catch return -1;
    return if (is_new) 1 else 0;
}

/// Like kv_get for a hash field: full value len, -1 missing,
/// -2 bad token, -4 value requires HELLO 2.
fn hostKvHGet(caller: *Caller, kp: i32, kl: i32, fp: i32, fl: i32, op: i32, oc: i32) i32 {
    const vm = caller.data(Vm);
    const mem = guestMem(caller) orelse return -1;
    const key = switch (tokenFrom(mem, kp, kl)) {
        .ok => |t| t,
        .bad => return -2,
        .oob => return -1,
    };
    const field = switch (tokenFrom(mem, fp, fl)) {
        .ok => |t| t,
        .bad => return -2,
        .oob => return -1,
    };
    const out = outFrom(mem, op, oc) orelse return -1;
    var buf: std.ArrayList(u8) = .empty;
    defer buf.deinit(vm.allocator);
    vm.store.hgetInto(key, field, false, &buf) catch |err| {
        return if (err == error.ValueRequiresHello2) -4 else -1;
    };
    if (std.mem.eql(u8, buf.items, "$-1")) return -1;
    const value = buf.items[1..]; // strip '$'
    const n = @min(value.len, out.len);
    @memcpy(out[0..n], value[0..n]);
    return @intCast(@min(value.len, std.math.maxInt(i32)));
}

fn hostKvHDel(caller: *Caller, kp: i32, kl: i32, fp: i32, fl: i32) i32 {
    const vm = caller.data(Vm);
    const mem = guestMem(caller) orelse return -1;
    const key = switch (tokenFrom(mem, kp, kl)) {
        .ok => |t| t,
        .bad => return -2,
        .oob => return -1,
    };
    const field = switch (tokenFrom(mem, fp, fl)) {
        .ok => |t| t,
        .bad => return -2,
        .oob => return -1,
    };
    const removed = vm.store.hdel(key, field) catch return -1;
    return if (removed) 1 else 0;
}

fn hostKvHLen(caller: *Caller, kp: i32, kl: i32) i32 {
    const vm = caller.data(Vm);
    const mem = guestMem(caller) orelse return -1;
    const key = switch (tokenFrom(mem, kp, kl)) {
        .ok => |t| t,
        .bad => return -2,
        .oob => return -1,
    };
    return @intCast(@min(vm.store.hlen(key), std.math.maxInt(i32)));
}

/// 0 + i64 at out; -2 bad token, -3 overflow, -4 field not
/// an integer, -1 error.
fn hostKvHIncrBy(caller: *Caller, kp: i32, kl: i32, fp: i32, fl: i32, delta: i64, out_ptr: i32) i32 {
    const vm = caller.data(Vm);
    const mem = guestMem(caller) orelse return -1;
    const key = switch (tokenFrom(mem, kp, kl)) {
        .ok => |t| t,
        .bad => return -2,
        .oob => return -1,
    };
    const field = switch (tokenFrom(mem, fp, fl)) {
        .ok => |t| t,
        .bad => return -2,
        .oob => return -1,
    };
    const out = outFrom(mem, out_ptr, 8) orelse return -1;
    const value = vm.store.hincrby(key, field, delta) catch |err| {
        return switch (err) {
            error.Overflow => -3,
            error.NotInteger => -4,
            else => -1,
        };
    };
    std.mem.writeInt(i64, out[0..8], value, .little);
    return 0;
}

/// Writes the HGETALL reply body (`*<2n>\n$f\n$v\n...`) into
/// guest memory. Reply len, -2 bad key, -3 reply > buffer,
/// -4 a value requires HELLO 2, -1 error.
fn hostKvHGetAll(caller: *Caller, kp: i32, kl: i32, op: i32, oc: i32) i32 {
    const vm = caller.data(Vm);
    const mem = guestMem(caller) orelse return -1;
    const key = switch (tokenFrom(mem, kp, kl)) {
        .ok => |t| t,
        .bad => return -2,
        .oob => return -1,
    };
    const out = outFrom(mem, op, oc) orelse return -1;
    var buf: std.ArrayList(u8) = .empty;
    defer buf.deinit(vm.allocator);
    vm.store.hgetAllInto(key, false, &buf) catch |err| {
        return switch (err) {
            error.ValueRequiresHello2 => -4,
            error.ReplyTooLarge => -3,
            else => -1,
        };
    };
    if (buf.items.len > out.len) return -3;
    @memcpy(out[0..buf.items.len], buf.items);
    return @intCast(buf.items.len);
}

/// Writes the CHANNELS reply body (`*n\n$chan\n...`); pattern
/// length 0 means no pattern. Reply len, -2 bad pattern,
/// -3 reply > buffer, -1 error.
fn hostKvChannels(caller: *Caller, pp: i32, pl: i32, op: i32, oc: i32) i32 {
    const vm = caller.data(Vm);
    const mem = guestMem(caller) orelse return -1;
    var pattern: ?[]const u8 = null;
    if (pl != 0) {
        pattern = switch (tokenFrom(mem, pp, pl)) {
            .ok => |t| t,
            .bad => return -2,
            .oob => return -1,
        };
        if (!@import("pubsub.zig").validPattern(pattern.?)) return -2;
    }
    const out = outFrom(mem, op, oc) orelse return -1;
    var buf: std.ArrayList(u8) = .empty;
    defer buf.deinit(vm.allocator);
    vm.store.channelsInto(pattern, false, &buf) catch |err| {
        return if (err == error.ReplyTooLarge) -3 else -1;
    };
    if (buf.items.len > out.len) return -3;
    @memcpy(out[0..buf.items.len], buf.items);
    return @intCast(buf.items.len);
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
        .{ "BOGUS x", "-ERR unknown command\n" },
        .{ "INCRBY ctr 5", ":7\n" },
        .{ "DECR ctr 2", ":5\n" },
        .{ "DELSET s m1", ":1\n" },
        .{ "CARD s", ":0\n" },
        .{ "ADDSET s m2", "+OK\n" },
        .{ "MEMBERS s", "*1\n$m2\n" },
        .{ "TTL ctr", ":-1\n" },
        .{ "EXPIRE ctr 100", ":1\n" },
        .{ "PUBLISH news hello", ":0\n" },
        // Bad tokens: host validates (-2), guest maps to the
        // same wire errors its own check used to produce.
        .{ "GET k\x01", "-ERR key must be printable ASCII, 1-256 bytes\n" },
        .{ "SET k v\x7f", "-ERR value must be printable ASCII, 1-4096 bytes\n" },
        .{ "DEL k\x01", "-ERR key must be printable ASCII, 1-256 bytes\n" },
        .{ "INCR k\x01", "-ERR key must be printable ASCII, 1-256 bytes\n" },
        .{ "ADDSET s m\x01", "-ERR key must be printable ASCII, 1-256 bytes\n" },
        .{ "HASSET s m\x01", "-ERR key must be printable ASCII, 1-256 bytes\n" },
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

test "vm: multi-worker Vms hammer one store concurrently" {
    // The per-worker-engine bet, exercised: 4 independent Vms
    // (own Engine/Linker/actors) on 4 threads against one
    // 1-shard store, including traps, fuel exhaustion and a
    // shared-generation hot-swap mid-flight. Every reply is
    // checked; a zwasm global-state race would corrupt replies
    // or crash here. Re-run this on any zwasm upgrade.
    var store = Store.init(testing.allocator, "node-a", null, null);
    defer store.deinit();
    var shared = SharedState{};
    const n_workers = 4;
    // Pre-warm on this thread (dispatch table) exactly as
    // serveVm does with worker 0, then drop it: worker Vms are
    // built inside their threads (native-stack-limit caching,
    // see serveVm).
    {
        const warm = try Vm.init(testing.allocator, &store, .{ .actors = 1 });
        warm.deinit();
    }
    var vms: [n_workers]?*Vm = @splat(null);
    defer for (vms) |maybe| if (maybe) |vm| vm.deinit();

    const Ctx = struct {
        store: *Store,
        shared: *SharedState,
        slot: *?*Vm,
        vm: *Vm = undefined,
        id: usize,
        failures: std.atomic.Value(u64) = .init(0),

        fn check(self: *@This(), line: []const u8, want: []const u8) void {
            var out: std.ArrayList(u8) = .empty;
            defer out.deinit(testing.allocator);
            _ = self.vm.execute(@intCast(self.id), line, &out) catch {
                _ = self.failures.fetchAdd(1, .monotonic);
                return;
            };
            if (!std.mem.eql(u8, out.items, want))
                _ = self.failures.fetchAdd(1, .monotonic);
        }

        fn run(self: *@This()) void {
            self.vm = Vm.init(testing.allocator, self.store, .{
                .actors = 4,
                .fuel = 200_000,
                .admin = true,
            }) catch {
                _ = self.failures.fetchAdd(1, .monotonic);
                return;
            };
            self.vm.shared = self.shared;
            self.slot.* = self.vm;
            var buf: [128]u8 = undefined;
            for (0..300) |i| {
                self.check("PING", "+PONG\n");
                const set = std.fmt.bufPrint(&buf, "SET wk{d} v{d}", .{ self.id, i }) catch unreachable;
                self.check(set, "+OK\n");
                const get = std.fmt.bufPrint(&buf, "GET wk{d}", .{self.id}) catch unreachable;
                var want_buf: [32]u8 = undefined;
                const want = std.fmt.bufPrint(&want_buf, "$v{d}\n", .{i}) catch unreachable;
                self.check(get, want);
                if (i % 100 == 50) self.check("SPIN", "-ERR actor out of fuel (restarted)\n");
                if (i % 100 == 75) {
                    var out: std.ArrayList(u8) = .empty;
                    defer out.deinit(testing.allocator);
                    const outcome = self.vm.execute(@intCast(self.id), "CRASH", &out) catch .replied;
                    if (outcome != .crashed) _ = self.failures.fetchAdd(1, .monotonic);
                }
            }
            // Worker 0 hot-swaps mid-flight; every worker must
            // report v2 on its next command (lazy sync).
            if (self.id == 0) {
                var out: std.ArrayList(u8) = .empty;
                defer out.deinit(testing.allocator);
                _ = self.vm.execute(0, "HOTSWAP", &out) catch {};
                if (!std.mem.eql(u8, out.items, "+OK hot-swapped generation 2\n"))
                    _ = self.failures.fetchAdd(1, .monotonic);
            }
        }
    };
    var ctxs: [n_workers]Ctx = undefined;
    var threads: [n_workers]std.Thread = undefined;
    for (&ctxs, &threads, 0..) |*ctx, *thread, i| {
        ctx.* = .{ .store = &store, .shared = &shared, .slot = &vms[i], .id = i };
        thread.* = try std.Thread.spawn(.{}, Ctx.run, .{ctx});
    }
    for (threads) |thread| thread.join();
    for (&ctxs) |*ctx| try testing.expectEqual(@as(u64, 0), ctx.failures.load(.monotonic));
    // All workers converge on generation 2 / guest v2. NOTE:
    // execLine from this thread on a worker-built Vm is only
    // safe here because VERSION is a shallow call; the
    // native-stack limit cached on the worker thread can trap
    // deeper calls from another thread (see serveVm).
    for (vms) |maybe| {
        const vm = maybe.?;
        const version = try execLine(vm, 0, "VERSION");
        defer testing.allocator.free(version);
        try testing.expectEqualStrings("+VM2\n", version);
        try testing.expectEqual(@as(u64, 2), vm.generation);
    }
}

test "vm: guest fuel per command stays bounded" {
    // Deterministic interpreter-cost regression guard: fuel is
    // guest instructions executed, so this measures the guest
    // squeeze without wall-clock noise. Bench-shaped lines
    // (mixed rotation keys/values). Bound is the measured
    // rotation average plus headroom; tighten it when the
    // guest gets cheaper, never loosen it to pass.
    var store = Store.init(testing.allocator, "node-a", null, null);
    defer store.deinit();
    var vm = try Vm.init(testing.allocator, &store, .{ .actors = 1 });
    defer vm.deinit();
    // Warm: SET creates the key/counter/set the rotation reads.
    for ([_][]const u8{ "SET k12345:7 v12345", "INCR cnt12345", "ADDSET s12345 m7" }) |line| {
        const r = try execLine(vm, 0, line);
        testing.allocator.free(r);
    }
    const rotation = [_][]const u8{
        "PING",             "SET k12345:7 v12345",
        "GET k12345:7",     "INCR cnt12345",
        "ADDSET s12345 m7", "HASSET s12345 m7",
        "GET k12345:7",     "PING",
    };
    var total: u64 = 0;
    for (rotation) |line| {
        const r = try execLine(vm, 0, line);
        testing.allocator.free(r);
        const remaining = vm.actors.items[0].inst.fuelRemaining() orelse
            return error.FuelNotMetered;
        const used = vm.fuel - remaining;
        total += used;
        std.debug.print("fuel: {s} = {d}\n", .{ line, used });
    }
    const avg = total / rotation.len;
    std.debug.print("fuel: mixed rotation avg = {d}\n", .{avg});
    try testing.expect(avg <= 520);
}
