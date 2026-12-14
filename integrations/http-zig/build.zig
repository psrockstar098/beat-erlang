const std = @import("std");

pub fn build(b: *std.Build) void {
    const target = b.standardTargetOptions(.{});
    const optimize = b.option(std.builtin.Optimize, "optimize", "default ReleaseFast") orelse .fast;

    const httpz = b.dependency("httpz", .{
        .target = target,
        .optimize = optimize,
    });

    const store_mod = b.createModule(.{
        .root_source_file = b.path("src/store.zig"),
        .target = target,
        .optimize = optimize,
    });
    const middleware_mod = b.createModule(.{
        .root_source_file = b.path("src/middleware.zig"),
        .target = target,
        .optimize = optimize,
        .imports = &.{
            .{ .name = "httpz", .module = httpz.module("httpz") },
            .{ .name = "store.zig", .module = store_mod },
        },
    });
    _ = middleware_mod;

    const exe_mod = b.createModule(.{
        .root_source_file = b.path("src/main.zig"),
        .target = target,
        .optimize = optimize,
        .strip = true,
        .imports = &.{
            .{ .name = "httpz", .module = httpz.module("httpz") },
        },
    });
    const exe = b.addExecutable(.{
        .name = "beat-httpz-example",
        .root_module = exe_mod,
    });
    b.installArtifact(exe);

    const run = b.addRunArtifact(exe);
    b.step("run", "Run the example app").dependOn(&run.step);

    const tests = b.addTest(.{ .root_module = store_mod });
    b.step("test", "Run store client unit tests").dependOn(&b.addRunArtifact(tests).step);
}
