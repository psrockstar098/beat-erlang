//! Library root: re-exports every module so `zig build test` runs all
//! of their tests and downstream code can import one root.

pub const actor = @import("actor.zig");
pub const sys = @import("sys.zig");
pub const supervisor = @import("supervisor.zig");
pub const scheduler = @import("scheduler.zig");
pub const lockfree = @import("lockfree.zig");
pub const net = @import("net.zig");
pub const uring = @import("uring.zig");
pub const event_loop = @import("event_loop.zig");
pub const wal = @import("wal.zig");
pub const snapshot = @import("snapshot.zig");
pub const kv = @import("kv.zig");
pub const pubsub = @import("pubsub.zig");
pub const lsm = @import("lsm.zig");
pub const crdt = @import("crdt.zig");
pub const gossip = @import("gossip.zig");
pub const simd = @import("simd.zig");
pub const numa = @import("numa.zig");
pub const tls = @import("tls.zig");
pub const quic = @import("quic.zig");
pub const dpdk = @import("dpdk.zig");
pub const ebpf = @import("ebpf.zig");
pub const gpu = @import("gpu.zig");
pub const vm = @import("vm.zig");
pub const protocol_v2 = @import("protocol_v2.zig");

test {
    // Force the test runner to visit every module's tests.
    _ = actor;
    _ = sys;
    _ = supervisor;
    _ = scheduler;
    _ = lockfree;
    _ = net;
    _ = uring;
    _ = wal;
    _ = snapshot;
    _ = kv;
    _ = pubsub;
    _ = event_loop;
    _ = lsm;
    _ = crdt;
    _ = gossip;
    _ = simd;
    _ = numa;
    _ = tls;
    _ = quic;
    _ = dpdk;
    _ = ebpf;
    _ = gpu;
    _ = vm;
    _ = protocol_v2;
}
