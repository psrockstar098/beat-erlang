//! Library root: re-exports every module (A-Z) so `zig build test`
//! runs all tests and downstream code imports one root.
//!
//! This is the server/library, not a client SDK: embedders drive
//! `kv.Store` / `event_loop` / `protocol.Conn` directly and own
//! allocator + thread lifetimes. Client SDKs are JS/TS (`sdk/js`)
//! and Python (`sdk/python`); see docs/sdk.md.
//!
//! NOTE: adding a module here also requires adding it to the test
//! block below, or its tests silently never run.
pub const actor = @import("actor.zig");
pub const crdt = @import("crdt.zig");
pub const event_loop = @import("event_loop.zig");
pub const gossip = @import("gossip.zig");
pub const kv = @import("kv.zig");
pub const lockfree = @import("lockfree.zig");
pub const lsm = @import("lsm.zig");
pub const net = @import("net.zig");
pub const protocol = @import("protocol.zig");
/// Old name; the wire protocol is v2.2.1, file is protocol.zig.
pub const protocol_v2 = protocol;
pub const pubsub = @import("pubsub.zig");
pub const scheduler = @import("scheduler.zig");
pub const simd = @import("simd.zig");
pub const snapshot = @import("snapshot.zig");
pub const supervisor = @import("supervisor.zig");
pub const sys = @import("sys.zig");
/// NUMA helpers live in sys (sys.numaReport etc.); alias kept.
pub const numa = struct {
    pub const nodeCount = sys.numaNodeCount;
    pub const nodeCpus = sys.numaNodeCpus;
    pub const NumaAlloc = sys.NumaAlloc;
    pub const allocOnNode = sys.numaAllocOnNode;
    pub const report = sys.numaReport;
};
pub const tls = @import("tls.zig");
pub const uring = @import("uring.zig");
pub const vm = @import("vm.zig");
pub const wal = @import("wal.zig");

test {
    _ = actor;
    _ = crdt;
    _ = event_loop;
    _ = gossip;
    _ = kv;
    _ = lockfree;
    _ = lsm;
    _ = net;
    _ = protocol;
    _ = pubsub;
    _ = scheduler;
    _ = simd;
    _ = snapshot;
    _ = supervisor;
    _ = sys;
    _ = tls;
    _ = uring;
    _ = vm;
    _ = wal;
}
