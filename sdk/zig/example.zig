const std = @import("std");
const beat = @import("beat");

pub fn main(init: std.process.Init) !void {
    const allocator = std.heap.page_allocator;
    var args = std.process.Args.Iterator.init(init.minimal.args);
    _ = args.next();
    const host = args.next() orelse "127.0.0.1";
    const port_s = args.next() orelse "5555";
    const port = try std.fmt.parseInt(u16, port_s, 10);

    var client = try beat.Client.connect(allocator, host, port, .{});
    defer client.deinit();
    std.debug.print("connected proto={d}\n", .{client.proto});

    try client.set("greeting", "hello");
    const v = (try client.get("greeting")).?;
    defer allocator.free(v);
    std.debug.print("greeting={s}\n", .{v});
    std.debug.print("visits={d}\n", .{try client.incr("visits")});
    client.close();
}
