//! beat-zig: distributed key-value/echo TCP service (Zig side of the
//! beat-erlang benchmark).
//!
//! Wire protocol (TCP, line-delimited, one-line replies; default port 5555):
//!   PING                 -> +PONG
//!   SET <key> <value>    -> +OK   (value 1-4096 bytes)
//!   GET <key>            -> $<value> | $-1
//!   DEL <key>            -> :1 | :0
//!   INCR/INCRBY/DECR     -> :<total>  (PN-Counter CRDT)
//!   ADDSET/HASSET/DELSET -> +OK / :1|:0 / :1|:0  (OR-Set CRDT)
//!   CARD/MEMBERS         -> :<n> / *<n> + $<member> lines
//!   EXPIRE/TTL           -> :1|:0 / :<seconds>|-1|-2
//!   PUBLISH/SUBSCRIBE    -> :<queued> / +OK <n>, then ! deliveries
//!   CRASH                -> kills only this connection's actor
//!   QUIT                 -> close connection (no reply)
//!   anything else        -> -ERR <message>
//! Exact wire spec: docs/protocol.md (repo root docs/).
//!
//! CLI:
//!   beat-zig --port <n> --data-dir <path> [--peers host:port,...]
//!            [--node <name>] [--tls-cert <f> --tls-key <f> --tls-ca <f>]
//!            [--quic] [--uring] [--no-uring] [--epoll] [--threaded] [--snapshot-secs <n>] [--lsm] [--no-wal]
//!            [--workers <n|auto>] [--vm [--vm-admin]]
//!
//! Workers: --workers 1 is the single-core epoll path (the
//! documented, measured default). --workers N (2..16) runs N
//! SO_REUSEPORT reactors with a key-sharded store; every command
//! executes directly under its shard mutex on the connection's
//! reactor (no cross-core hop). --workers 0 or auto
//! (the default) uses the CPU count, capped at 16: Erlang/OTP
//! spreads across all BEAM schedulers, so all-cores is the fair
//! fight, and 1 stays available for the exact single-core numbers.
//! mTLS and --threaded keep their serving loops but execute
//! against the sharded store; explicit --uring runs one ring per
//! worker on SO_REUSEPORT (multi-reactor io_uring).
//!
//! Serving path selection (in order):
//!   1. mTLS (OpenSSL) when --tls-cert/--tls-key/--tls-ca are given.
//!   2. Hand-built io_uring, ONLY with explicit --uring: one ring
//!      per worker (SO_REUSEPORT when workers > 1), batched WAL
//!      barrier + single submit_and_wait per CQE batch. Setup
//!      failure falls back to epoll below. It was the silent
//!      default before pass 5:
//!      CI permitted io_uring while the sandbox did not, so the
//!      benchmark measured uring (~5 KiB/conn buffers) while the
//!      docs said epoll. epoll is now the default single path;
//!      uring stays available opt-in, unmeasured by the bench.
//!      (std.Io.Evented is the intended modern path, but in Zig
//!      0.17.1 its Uring implementation does not compile: it
//!      references Operation.net_accept, which does not exist in
//!      std.Io.Operation. Verified locally 2026-12-11. The std.Io
//!      async primitives that do work — Future, Group, Select,
//!      Batch/Operation on the Threaded implementation — are used
//!      for snapshots and gossip fan-out.)
//!   3. Multi-core epoll reactors when workers > 1 (default).
//!   4. epoll event loop (default single-core path; also the
//!      fallback when --uring's ring cannot be created).
//!   5. Threaded std.Io server only when --threaded is explicit.
//! QUIC (ngtcp2) is started best-effort in the background when --quic
//! is given; it never takes over from TCP (see quic.zig for why).

const std = @import("std");
const sys_mod = @import("sys.zig");
const kv_mod = @import("kv.zig");
const wal_mod = @import("wal.zig");
const snapshot_mod = @import("snapshot.zig");
const lsm_mod = @import("lsm.zig");
const gossip_mod = @import("gossip.zig");
const actor_mod = @import("actor.zig");
const supervisor_mod = @import("supervisor.zig");
const numa_mod = @import("numa.zig");
const net_mod = @import("net.zig");
const uring_mod = @import("uring.zig");
const event_loop_mod = @import("event_loop.zig");
const tls_mod = @import("tls.zig");
const quic_mod = @import("quic.zig");
const dpdk_mod = @import("dpdk.zig");
const ebpf_mod = @import("ebpf.zig");
const gpu_mod = @import("gpu.zig");
const vm_mod = @import("vm.zig");
const protocol_v2 = @import("protocol_v2.zig");

const Store = kv_mod.Store;

const Config = struct {
    port: u16 = 5555,
    data_dir: []const u8 = "./data",
    peers: []const []const u8 = &.{},
    node: []const u8 = "node1",
    tls_cert: ?[]const u8 = null,
    tls_key: ?[]const u8 = null,
    tls_ca: ?[]const u8 = null,
    quic: bool = false,
    uring: bool = false,
    no_uring: bool = false,
    threaded: bool = false,
    epoll: bool = false,
    /// Snapshot interval; 0 disables periodic snapshots.
    snapshot_secs: u64 = 300,
    /// 0 = auto (CPU count, capped); 1 = single-core; N = N reactors.
    workers: usize = 0,
    /// VM Zig mode: actors are WASM instances on zwasm.
    vm: bool = false,
    /// VM admin commands (HOTSWAP, client SPAWN, guest spawn
    /// import). Default off: any client that can reach the port
    /// could otherwise hot-swap the guest module or spawn actors
    /// up to the pool cap. Only meaningful with --vm.
    vm_admin: bool = false,
    vm_actors: usize = vm_mod.default_actors,
    vm_fuel: u64 = vm_mod.default_fuel,
    vm_module: ?[]const u8 = null,
    /// LSM (RocksDB) mirror is opt-in: opening it by default
    /// cost RSS on every node for a mirror the WAL already
    /// makes redundant. --lsm enables it when available.
    lsm: bool = false,
    /// Ephemeral mode: no WAL, no snapshot load/save, no
    /// data-dir writes. State dies with the process; for
    /// presence/counter sidecars that prefer RSS/latency
    /// over durability. Gossip replication still works.
    no_wal: bool = false,
    /// Allow protocol v2 AUTH tokens on plaintext connections.
    /// Default off (spec: token forbidden on plaintext); the
    /// token itself comes from BEAT_AUTH_TOKEN, never argv.
    allow_insecure_auth: bool = false,
    /// Per-connection queued+unsent push cap / global push
    /// budget (bytes). Defaults: 16 MiB / 256 MiB.
    push_queue_bytes: usize = protocol_v2.default_push_queue_bytes,
    push_total_bytes: usize = protocol_v2.default_push_total_bytes,
};

pub const max_workers = 16;

fn usage() void {
    std.debug.print(
        \\usage: beat-zig [--port <n>] [--data-dir <path>] [--peers host:port,...]
        \\               [--node <name>] [--tls-cert <f> --tls-key <f> --tls-ca <f>]
        \\               [--quic] [--uring] [--no-uring] [--epoll] [--threaded] [--snapshot-secs <n>] [--lsm] [--no-wal]
        \\               [--workers <n|auto>]  (1 = single-core, 0/auto = CPU count)
        \\               [--vm [--vm-admin] [--vm-actors <n>] [--vm-fuel <n>] [--vm-module <file.wasm>]]
        \\               [--lsm] [--no-wal]  (LSM mirror opt-in; --no-wal = ephemeral, no durability)
        \\               [--allow-insecure-auth]  (v2 AUTH token from BEAT_AUTH_TOKEN env; plaintext AUTH only with this flag)
        \\               [--push-queue-bytes <n>] [--push-total-bytes <n>]  (per-conn / global queued push caps, default 16MiB/256MiB; overflow = GAP push + close)
        \\
    , .{});
}

fn parseArgs(allocator: std.mem.Allocator, args: *std.process.Args.Iterator) !Config {
    var cfg = Config{};
    var peers: std.ArrayList([]const u8) = .empty;
    _ = args.next(); // argv[0]
    while (args.next()) |arg| {
        if (std.mem.eql(u8, arg, "--port")) {
            const v = args.next() orelse return error.MissingValue;
            cfg.port = std.fmt.parseInt(u16, v, 10) catch return error.BadPort;
        } else if (std.mem.eql(u8, arg, "--data-dir")) {
            cfg.data_dir = try allocator.dupe(u8, args.next() orelse return error.MissingValue);
        } else if (std.mem.eql(u8, arg, "--peers")) {
            const v = args.next() orelse return error.MissingValue;
            if (v.len > 0) {
                var it = std.mem.splitScalar(u8, v, ',');
                while (it.next()) |p| try peers.append(allocator, try allocator.dupe(u8, p));
            }
        } else if (std.mem.eql(u8, arg, "--node")) {
            cfg.node = try allocator.dupe(u8, args.next() orelse return error.MissingValue);
        } else if (std.mem.eql(u8, arg, "--tls-cert")) {
            cfg.tls_cert = try allocator.dupe(u8, args.next() orelse return error.MissingValue);
        } else if (std.mem.eql(u8, arg, "--tls-key")) {
            cfg.tls_key = try allocator.dupe(u8, args.next() orelse return error.MissingValue);
        } else if (std.mem.eql(u8, arg, "--tls-ca")) {
            cfg.tls_ca = try allocator.dupe(u8, args.next() orelse return error.MissingValue);
        } else if (std.mem.eql(u8, arg, "--quic")) {
            cfg.quic = true;
        } else if (std.mem.eql(u8, arg, "--uring")) {
            cfg.uring = true;
        } else if (std.mem.eql(u8, arg, "--no-uring")) {
            cfg.no_uring = true;
        } else if (std.mem.eql(u8, arg, "--threaded")) {
            cfg.threaded = true;
        } else if (std.mem.eql(u8, arg, "--epoll")) {
            cfg.epoll = true;
        } else if (std.mem.eql(u8, arg, "--workers")) {
            const v = args.next() orelse return error.MissingValue;
            if (std.mem.eql(u8, v, "auto")) {
                cfg.workers = 0;
            } else {
                cfg.workers = std.fmt.parseInt(usize, v, 10) catch
                    return error.BadWorkers;
                if (cfg.workers > max_workers) return error.BadWorkers;
            }
        } else if (std.mem.eql(u8, arg, "--lsm")) {
            cfg.lsm = true;
        } else if (std.mem.eql(u8, arg, "--no-wal")) {
            cfg.no_wal = true;
        } else if (std.mem.eql(u8, arg, "--allow-insecure-auth")) {
            cfg.allow_insecure_auth = true;
        } else if (std.mem.eql(u8, arg, "--push-queue-bytes")) {
            const v = args.next() orelse return error.MissingValue;
            cfg.push_queue_bytes = std.fmt.parseInt(usize, v, 10) catch
                return error.BadPushQueueBytes;
            // At least one max push frame must fit, or every
            // large push would GAP its subscriber.
            if (cfg.push_queue_bytes < protocol_v2.max_push_payload + 4096)
                return error.BadPushQueueBytes;
        } else if (std.mem.eql(u8, arg, "--push-total-bytes")) {
            const v = args.next() orelse return error.MissingValue;
            cfg.push_total_bytes = std.fmt.parseInt(usize, v, 10) catch
                return error.BadPushTotalBytes;
            if (cfg.push_total_bytes < cfg.push_queue_bytes)
                return error.BadPushTotalBytes;
        } else if (std.mem.eql(u8, arg, "--vm")) {
            cfg.vm = true;
        } else if (std.mem.eql(u8, arg, "--vm-admin")) {
            cfg.vm_admin = true;
        } else if (std.mem.eql(u8, arg, "--vm-actors")) {
            const v = args.next() orelse return error.MissingValue;
            cfg.vm_actors = std.fmt.parseInt(usize, v, 10) catch return error.BadVmActors;
            if (cfg.vm_actors == 0 or cfg.vm_actors > vm_mod.max_actors) return error.BadVmActors;
        } else if (std.mem.eql(u8, arg, "--vm-fuel")) {
            const v = args.next() orelse return error.MissingValue;
            cfg.vm_fuel = std.fmt.parseInt(u64, v, 10) catch return error.BadVmFuel;
            if (cfg.vm_fuel == 0) return error.BadVmFuel;
        } else if (std.mem.eql(u8, arg, "--vm-module")) {
            cfg.vm_module = try allocator.dupe(u8, args.next() orelse return error.MissingValue);
        } else if (std.mem.eql(u8, arg, "--snapshot-secs")) {
            const v = args.next() orelse return error.MissingValue;
            cfg.snapshot_secs = std.fmt.parseInt(u64, v, 10) catch return error.BadSnapshotSecs;
            // 0 = disabled (handled at loop spawn). Reject values
            // whose secs -> ns conversion would overflow u64: the
            // old unchecked multiply panicked in Debug and wrapped
            // to a near-zero interval in ReleaseFast, turning a
            // huge interval into a snapshot busy-loop.
            if (cfg.snapshot_secs > std.math.maxInt(u64) / std.time.ns_per_s)
                return error.BadSnapshotSecs;
        } else if (std.mem.eql(u8, arg, "--help") or std.mem.eql(u8, arg, "-h")) {
            usage();
            std.process.exit(0);
        } else {
            std.debug.print("unknown argument: {s}\n", .{arg});
            usage();
            return error.BadArg;
        }
    }
    cfg.peers = try peers.toOwnedSlice(allocator);
    // Fail closed on partial TLS flags: any --tls-* without all
    // three is an operator error, never a silent plaintext
    // fallback (the old selection logic served plaintext when
    // e.g. only --tls-cert was given).
    const tls_flags = @as(usize, @intFromBool(cfg.tls_cert != null)) +
        @as(usize, @intFromBool(cfg.tls_key != null)) +
        @as(usize, @intFromBool(cfg.tls_ca != null));
    if (tls_flags != 0 and tls_flags != 3) {
        std.debug.print(
            "beat-zig: --tls-cert, --tls-key and --tls-ca must be given together (got {d} of 3); refusing to serve plaintext\n",
            .{tls_flags},
        );
        return error.PartialTlsConfig;
    }
    return cfg;
}

const SnapshotJob = struct {
    store: *Store,
    path: []const u8,
    fn run(ctx: *anyopaque) void {
        const self: *@This() = @ptrCast(@alignCast(ctx));
        snapshot_mod.save(self.store, self.path) catch |err| {
            std.debug.print("snapshot: save failed: {}\n", .{err});
        };
    }
};

pub fn main(init: std.process.Init) !void {
    // Hundreds of thousands of connections need the fd ceiling
    // raised before accept starts failing with EMFILE.
    const fd_limit = sys_mod.raiseNoFileLimit();
    if (fd_limit > 0) {
        std.debug.print("beat-zig: RLIMIT_NOFILE soft limit {d}\n", .{fd_limit});
    }
    // Server hot paths use the SMP allocator. The previous GPA/debug
    // allocator was part of the old per-request overhead.
    const allocator = std.heap.smp_allocator;
    const io = init.io;

    var args_it = std.process.Args.Iterator.init(init.minimal.args);
    const cfg = parseArgs(allocator, &args_it) catch |err| {
        std.debug.print("beat-zig: bad arguments: {}\n", .{err});
        usage();
        std.process.exit(2);
    };

    // Node id rides inside WAL/gossip payloads, OR-Set tags
    // and snapshot counter text: an unvalidated id with a
    // space/newline injects payload fields, and ':' ',' ';'
    // make tags/counter text ambiguous. Reject up front.
    if (!Store.validNodeId(cfg.node)) {
        std.debug.print("beat-zig: --node must be 1..64 printable bytes without ':', ',' or ';'\n", .{});
        std.process.exit(2);
    }

    // NUMA report (honest: 1 node on this VM).
    const numa_text = numa_mod.report(allocator) catch "NUMA: report unavailable";
    defer allocator.free(numa_text);
    std.debug.print("{s}\n", .{numa_text});
    std.debug.print("lsm backend: {s} (available={})\n", .{ lsm_mod.backend, lsm_mod.available });
    std.debug.print("{s}\n", .{quic_mod.status()});
    std.debug.print("{s}\n", .{dpdk_mod.status()});
    std.debug.print("{s}\n", .{ebpf_mod.status()});
    std.debug.print("{s}\n", .{gpu_mod.status()});

    if (!cfg.no_wal or cfg.lsm) try sys_mod.makePath(allocator, cfg.data_dir);
    const wal_path = try std.fmt.allocPrint(allocator, "{s}/wal.log", .{cfg.data_dir});
    defer allocator.free(wal_path);
    const snap_path = try std.fmt.allocPrint(allocator, "{s}/snapshot.txt", .{cfg.data_dir});
    defer allocator.free(snap_path);
    const lsm_path = try std.fmt.allocPrint(allocator, "{s}/lsm", .{cfg.data_dir});
    defer allocator.free(lsm_path);

    var wal: ?wal_mod.Wal = null;
    if (cfg.no_wal) {
        std.debug.print("beat-zig: --no-wal ephemeral mode: no WAL, no snapshots, state dies with the process\n", .{});
    } else {
        wal = wal_mod.Wal.open(allocator, wal_path) catch |err| {
            std.debug.print("beat-zig: cannot open WAL {s}: {}\n", .{ wal_path, err });
            return err;
        };
    }
    defer if (wal) |*w| w.close();

    var lsm: ?lsm_mod.Lsm = null;
    var lsm_opened: ?*lsm_mod.Lsm = null;
    if (cfg.lsm and lsm_mod.available) {
        if (lsm_mod.Lsm.open(allocator, lsm_path)) |opened| {
            lsm = opened;
        } else |err| {
            std.debug.print("beat-zig: LSM backend unavailable ({}) — continuing on WAL + memory\n", .{err});
        }
        if (lsm != null) lsm_opened = &lsm.?;
    } else if (cfg.lsm) {
        std.debug.print("beat-zig: --lsm requested but no LSM backend available — continuing on WAL + memory\n", .{});
    }
    defer if (lsm_opened) |l| l.close();

    const cpu_count = std.Thread.getCpuCount() catch 1;
    const workers = if (cfg.workers == 0)
        @min(cpu_count, max_workers)
    else
        cfg.workers;
    // VM mode runs one reactor per worker too (serveVm resolves
    // --workers, else CPU count capped at vm max_workers, else
    // BEAT_VM_WORKERS), but the store used to get ONE shard for
    // it — every mixed VM write serialized on that shard's mutex
    // no matter how many VM workers ran. Give VM mode a fixed
    // 256 shards (power of two, far above the 32-worker cap, so
    // the env override is covered too). Non-VM shard count stays
    // == workers here; decoupling that is the perf lane's change,
    // reconcile shard_count in one place when it lands.
    const shard_count: usize = if (cfg.vm) 256 else workers;
    std.debug.print("beat-zig: workers {d} ({s}, {d} CPUs), store shards {d}\n", .{
        workers,
        if (cfg.vm) "vm" else if (workers == 1) "single-core" else "multi-core",
        cpu_count,
        shard_count,
    });

    var store = try Store.initShards(allocator, cfg.node, if (wal) |*w| w else null, lsm_opened, shard_count);
    defer store.deinit();

    // Protocol v2 server config (AUTH). Token from the
    // environment only — never argv (visible in ps), never
    // logged. Unset = no AUTH required (existing behavior).
    {
        const token: ?[]const u8 = if (std.c.getenv("BEAT_AUTH_TOKEN")) |raw|
            std.mem.span(raw)
        else
            null;
        _ = try protocol_v2.configure(&store, .{
            .auth_token = if (token != null and token.?.len > 0) token else null,
            .allow_insecure_auth = cfg.allow_insecure_auth,
            .push_queue_bytes = cfg.push_queue_bytes,
            .push_total_bytes = cfg.push_total_bytes,
        });
        std.debug.print("beat-zig: push queue cap {d} B/conn, global budget {d} B (overflow = GAP + close)\n", .{
            cfg.push_queue_bytes, cfg.push_total_bytes,
        });
        if (token != null and token.?.len > 0)
            std.debug.print("beat-zig: protocol v2 AUTH required (token from BEAT_AUTH_TOKEN{s})\n", .{
                if (cfg.allow_insecure_auth) ", plaintext AUTH allowed by --allow-insecure-auth" else "",
            });
    }

    // Recovery order: snapshot, then LSM warm-up, then WAL replay
    // (WAL is newest, so it wins on conflicts).
    if (cfg.no_wal) {
        // Ephemeral: no recovery at all.
    } else if (tls_mod.available) {
        const snap_n = snapshot_mod.load(&store, snap_path) catch |err| blk: {
            std.debug.print("beat-zig: snapshot load: {} — continuing with WAL replay\n", .{err});
            break :blk 0;
        };
        if (snap_n > 0) std.debug.print("beat-zig: loaded {d} snapshot records\n", .{snap_n});
    } else {
        // Snapshots need SHA-256 (OpenSSL); without it, skip the
        // snapshot and rely on WAL replay alone.
        std.debug.print("beat-zig: snapshot load skipped (no OpenSSL for digest); WAL replay only\n", .{});
    }
    if (lsm_opened) |l| {
        const Ctx = struct {
            store: *Store,
            fn visit(ctx: *anyopaque, key: []const u8, value: []const u8) !void {
                const self: *@This() = @ptrCast(@alignCast(ctx));
                // Direct put, not a re-serialized "SET k v"
                // payload: the fixed 520B buffer overflowed
                // (NoSpaceLeft) on any LSM entry whose key+value
                // exceeded it — reachable via unvalidated load
                // paths — and the error aborted the whole warm-up,
                // silently dropping every later entry. Direct
                // also skips applyPayload's redundant LSM re-put.
                try self.store.putValueDirect(key, value);
            }
        };
        var ctx = Ctx{ .store = &store };
        l.forEach(Ctx.visit, &ctx) catch |err| {
            std.debug.print("beat-zig: LSM warm-up failed: {}\n", .{err});
        };
    }
    if (!cfg.no_wal) {
        const Ctx = struct {
            store: *Store,
            fn apply(ctx: *anyopaque, payload: []const u8) !void {
                const self: *@This() = @ptrCast(@alignCast(ctx));
                try self.store.applyPayload(payload);
            }
        };
        var ctx = Ctx{ .store = &store };
        // Replay order: legacy wal.log first (pre-striping data
        // dirs; strictly older, new appends never touch it),
        // then the stripe files wal.log.0 .. wal.log.3.
        const res = try wal_mod.Wal.replay(allocator, wal_path, Ctx.apply, &ctx);
        std.debug.print("beat-zig: WAL replay: {d} records applied{s} (legacy {d}, {d} stripes)\n", .{
            res.applied,
            if (res.truncated_tail) " (torn tail truncated)" else "",
            res.files[0].applied,
            wal_mod.stripe_count,
        });
        // Repair every torn file BEFORE gossip/serving accept
        // writes: appending after a corrupt tail strands every
        // later record in that file behind it at the next replay
        // (acknowledged writes silently lost). Fail closed if
        // the repair fails rather than serve on an unreplayable
        // WAL.
        wal.?.repair(&res) catch |err| {
            std.debug.print("beat-zig: WAL torn-tail repair failed: {}\n", .{err});
            return err;
        };
    }

    // Supervision. The work-stealing scheduler stays in the library
    // (root.zig export + tests) but is not started here: no serving
    // path submits tasks to it, so its workers only sleep-polled
    // (~2,000 idle wakeups/s). Background timers use std.Io Future.
    var sup = supervisor_mod.Supervisor.init(allocator);
    defer sup.deinit();

    // Gossip replication.
    var gossip: ?*gossip_mod.Gossip = null;
    if (cfg.peers.len > 0) {
        if (gossip_mod.Gossip.start(allocator, cfg.node, &store, cfg.port, cfg.peers, io)) |g| {
            gossip = g;
        } else |err| {
            std.debug.print("beat-zig: gossip failed to start ({}); continuing without replication\n", .{err});
        }
        if (gossip) |g| {
            store.setReplicator(gossip_mod.replicateCallback, g);
            store.setPublisher(gossip_mod.publishCallback, g);
            std.debug.print("beat-zig: gossip on UDP {d} with {d} peer(s)\n", .{ g.gossip_port, cfg.peers.len });
        }
    }
    defer if (gossip) |g| g.stop();

    // Periodic snapshots as a std.Io Future: one async task sleeping
    // between saves, canceled at shutdown. (The work-stealing
    // scheduler remains in the library and its tests; background
    // timers are what Io.async/Future is for.)
    // Skipped entirely when disabled (--snapshot-secs 0: the old
    // loop slept 0ns and snapshotted in a busy-loop) or when the
    // SHA-256 digest is unavailable (no OpenSSL: every save would
    // fail after serializing the whole store, matching the load
    // skip above). WAL replay covers recovery either way.
    const snapshots_enabled = !cfg.no_wal and cfg.snapshot_secs > 0 and tls_mod.available;
    if (cfg.snapshot_secs == 0) {
        std.debug.print("beat-zig: periodic snapshots disabled (--snapshot-secs 0)\n", .{});
    } else if (!tls_mod.available) {
        std.debug.print("beat-zig: periodic snapshots skipped (no OpenSSL for digest); WAL replay only\n", .{});
    }
    const snap_job = try allocator.create(SnapshotJob);
    defer allocator.destroy(snap_job);
    snap_job.* = .{ .store = &store, .path = snap_path };
    var snap_future: ?std.Io.Future(void) = if (!snapshots_enabled) null else std.Io.async(io, struct {
        fn run(job: *SnapshotJob, secs: u64, task_io: std.Io) void {
            while (true) {
                // secs was range-checked in parseArgs, so this
                // multiply cannot overflow u64.
                std.Io.sleep(
                    task_io,
                    .fromNanoseconds(@intCast(secs * std.time.ns_per_s)),
                    .awake,
                ) catch return;
                // Race the save against a 30 s watchdog with
                // Io.Select: a snapshot that stalls (disk hang)
                // is logged instead of silently blocking every
                // later snapshot. The save itself is not canceled
                // mid-write; cancelDiscard waits for it, but the
                // stall is now visible in the log.
                const SnapEvent = union(enum) { saved: void, slow: void };
                var select_buffer: [2]SnapEvent = undefined;
                var select = std.Io.Select(SnapEvent).init(task_io, &select_buffer);
                select.async(.saved, SnapshotJob.run, .{job});
                select.async(.slow, struct {
                    fn run(sleep_io: std.Io) void {
                        std.Io.sleep(sleep_io, .fromNanoseconds(30 * std.time.ns_per_s), .awake) catch {};
                    }
                }.run, .{task_io});
                const event = select.await() catch {
                    select.cancelDiscard();
                    return;
                };
                if (event == .slow) {
                    std.debug.print("snapshot: save taking over 30s (disk stall?)\n", .{});
                }
                select.cancelDiscard();
            }
        }
    }.run, .{ snap_job, cfg.snapshot_secs, io });
    defer if (snap_future) |*f| {
        _ = f.cancel(io);
    };

    // QUIC: best effort, never fatal, never takes over from TCP.
    if (cfg.quic) {
        const qres = quic_mod.QuicServer.init(allocator, &store, cfg.port);
        if (qres) |server| {
            var s = server;
            defer s.deinit();
            std.debug.print("beat-zig: QUIC listener bound (experimental)\n", .{});
            s.serve() catch |err| std.debug.print("beat-zig: QUIC serve failed ({}) — TCP fallback in use\n", .{err});
        } else |err| {
            std.debug.print("beat-zig: QUIC not started ({}) — TCP fallback in use\n", .{err});
        }
    }

    // Serving path selection.
    if (cfg.vm) {
        if (cfg.tls_cert != null or cfg.threaded) {
            std.debug.print("beat-zig: --vm does not combine with mTLS/--threaded yet\n", .{});
            return error.VmIncompatible;
        }
        var module_bytes: ?[]u8 = null;
        defer if (module_bytes) |b| allocator.free(b);
        if (cfg.vm_module) |path| {
            module_bytes = sys_mod.readFile(allocator, path, 64 * 1024 * 1024) catch |err| {
                std.debug.print("beat-zig: cannot read --vm-module {s}: {}\n", .{ path, err });
                return err;
            };
        }
        var vm = vm_mod.Vm.init(allocator, &store, .{
            .actors = cfg.vm_actors,
            .fuel = cfg.vm_fuel,
            // --workers applies to VM reactors too (0 = auto CPU
            // count, BEAT_VM_WORKERS still overrides in serveVm).
            .workers = cfg.workers,
            .admin = cfg.vm_admin,
            .module_bytes = module_bytes,
            .module_path = cfg.vm_module,
        }) catch |err| {
            std.debug.print("beat-zig: vm init failed: {}\n", .{err});
            return err;
        };
        defer vm.deinit();
        std.debug.print(
            "beat-zig: VM Zig on zwasm ({s} engine, {d} actors, fuel {d}/msg)\n",
            .{ vm.engineKind(), vm.pool_len, vm.fuel },
        );
        try vm_mod.serveVm(allocator, &store, cfg.port, vm);
        return;
    }

    if (cfg.tls_cert != null and cfg.tls_key != null and cfg.tls_ca != null) {
        if (!tls_mod.available) {
            std.debug.print("beat-zig: TLS requested but OpenSSL was not available at build time\n", .{});
            return error.TlsUnavailable;
        }
        var tls_server = try tls_mod.TlsServer.init(allocator, &store, .{
            .cert_file = cfg.tls_cert.?,
            .key_file = cfg.tls_key.?,
            .ca_file = cfg.tls_ca.?,
        });
        defer tls_server.deinit();
        try tls_server.serve(cfg.port);
        return;
    }

    if (cfg.threaded) {
        std.debug.print("net: threaded std.Io path active (explicit --threaded)\n", .{});
        try net_mod.serve(io, &store, &sup, cfg.port, allocator);
        return;
    }

    if (cfg.uring and !cfg.no_uring and !cfg.epoll) {
        if (workers > 1) {
            // Multi-reactor io_uring; setup failure (ring blocked,
            // SO_REUSEPORT unavailable) falls through to epoll multi.
            uring_mod.serveUringMulti(allocator, &store, cfg.port, workers) catch |err| {
                std.debug.print(
                    "beat-zig: io_uring multi setup failed ({}); falling back to epoll multi-core\n",
                    .{err},
                );
            };
            // serveUringMulti only returns on setup failure:
            // fall through to epoll multi below.
        } else if (uring_mod.UringServer.init(allocator, &store, cfg.port)) |us_val| {
            var us = us_val;
            const run_res = us.run(cfg.port);
            us.deinit();
            if (run_res) |_| {
                std.debug.print("beat-zig: io_uring loop returned; falling back to epoll event loop\n", .{});
            } else |err| {
                std.debug.print("beat-zig: io_uring loop exited ({}); falling back to epoll event loop\n", .{err});
            }
        } else |err| {
            std.debug.print("beat-zig: io_uring unavailable ({}); falling back to epoll event loop\n", .{err});
        }
    }

    if (workers > 1) {
        event_loop_mod.serveMulti(allocator, &store, cfg.port, workers) catch |err| {
            // Setup failure (e.g. SO_REUSEPORT unavailable) happens
            // before any reactor starts: fall back to the exact
            // single-core path. The store keeps its shards; the
            // single loop executes against them under shard mutexes.
            std.debug.print(
                "beat-zig: multi-core setup failed ({}); falling back to single-core epoll\n",
                .{err},
            );
            try event_loop_mod.serve(allocator, &store, cfg.port);
        };
        return;
    }

    try event_loop_mod.serve(allocator, &store, cfg.port);
}
