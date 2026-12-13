//! BEAT Protocol v2.2.1 Zig SDK. See client.zig for the client,
//! codec.zig for the wire format. Quick start:
//!
//!   var client = try beat.Client.connect(allocator, "127.0.0.1", 5555, .{});
//!   defer client.deinit();
//!   try client.set("greeting", "hello");
//!   const v = try client.get("greeting"); // owned, free it

const client = @import("client.zig");

pub const codec = client.codec;
pub const Client = client.Client;
pub const MuxClient = client.MuxClient;
pub const Pool = client.Pool;
pub const Batch = client.Batch;
pub const Cmd = client.Cmd;
pub const Result = client.Result;
pub const Options = client.Options;
pub const OpOptions = client.OpOptions;
pub const Protocol = client.Protocol;
pub const Pair = client.Pair;
pub const Error = client.Error;
pub const Op = client.Op;
pub const Durability = client.Durability;
pub const ExecutionState = client.ExecutionState;
pub const ErrorCode = client.ErrorCode;
pub const ErrorInfo = client.ErrorInfo;
pub const HelloInfo = client.HelloInfo;
pub const Push = client.Push;
pub const Value = client.Value;
pub const MapEntry = client.MapEntry;
pub const Feature = client.Feature;

test {
    _ = @import("codec.zig");
    _ = @import("client.zig");
}
