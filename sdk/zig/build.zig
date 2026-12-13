const std = @import("std");

pub fn build(b: *std.Build) void {
    const target = b.standardTargetOptions(.{});
    const optimize = b.standardOptimizeOption(.{ .preferred_optimize_mode = .ReleaseFast });

    const beat_mod = b.addModule("beat", .{
        .root_source_file = b.path("src/beat.zig"),
        .target = target,
        .optimize = optimize,
        .link_libc = true, // getaddrinfo
    });

    const example = b.addExecutable(.{
        .name = "beat-example",
        .root_module = b.createModule(.{
            .root_source_file = b.path("example.zig"),
            .target = target,
            .optimize = optimize,
            .link_libc = true,
            .imports = &.{.{ .name = "beat", .module = beat_mod }},
        }),
    });
    b.installArtifact(example);

    const bench = b.addExecutable(.{
        .name = "beat-bench",
        .root_module = b.createModule(.{
            .root_source_file = b.path("bench/main.zig"),
            .target = target,
            .optimize = optimize,
            .link_libc = true,
            .imports = &.{.{ .name = "beat", .module = beat_mod }},
        }),
    });
    const bench_step = b.step("bench", "Build bench (raw v1/v2 vs SDK)");
    bench_step.dependOn(&b.addInstallArtifact(bench, .{}).step);

    const unit_tests = b.addTest(.{ .root_module = beat_mod });
    const run_unit = b.addRunArtifact(unit_tests);
    const test_step = b.step("test", "Run unit + integration tests (env-gated)");
    test_step.dependOn(&run_unit.step);

    const integration = b.addTest(.{
        .root_module = b.createModule(.{
            .root_source_file = b.path("tests/integration.zig"),
            .target = target,
            .optimize = optimize,
            .link_libc = true,
            .imports = &.{.{ .name = "beat", .module = beat_mod }},
        }),
    });
    const run_integration = b.addRunArtifact(integration);
    test_step.dependOn(&run_integration.step);
}
