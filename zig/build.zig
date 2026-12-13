//! Build for beat-erlang-zig.
//!
//! Library availability is probed at configure time by looking for the C
//! headers on disk. Nothing is downloaded and nothing is faked: if a C
//! library is absent, the corresponding backend compiles to an honest
//! "unavailable" stub and STATUS.md says so.
//!
//!   lsm_backend: "rocksdb" | "leveldb" | "none"  (probed, in that order)
//!   have_tls:    OpenSSL headers present
//!   have_quic:   ngtcp2 headers present
//!   have_dpdk:   DPDK headers present

const std = @import("std");

fn headerExists(path: []const u8) bool {
    const fd = std.posix.openat(std.posix.AT.FDCWD, path, .{ .ACCMODE = .RDONLY }, 0) catch return false;
    _ = std.os.linux.close(fd);
    return true;
}

pub fn build(b: *std.Build) void {
    const target = b.standardTargetOptions(.{});
    // This is a benchmark server: ReleaseFast is the default so a plain
    // `zig build` cannot silently produce the Debug binary that made
    // the first Zig numbers unrepresentative. -Doptimize=Debug still
    // overrides it for debugging.
    const optimize = b.option(
        std.builtin.Optimize,
        "optimize",
        "Optimization mode (default ReleaseFast)",
    ) orelse .fast;

    const have_openssl = headerExists("/usr/include/openssl/ssl.h");
    const have_rocksdb = headerExists("/usr/include/rocksdb/c.h");
    const have_leveldb = headerExists("/usr/include/leveldb/c.h");
    const have_ngtcp2 = headerExists("/usr/include/ngtcp2/ngtcp2.h");
    const have_dpdk = headerExists("/usr/include/dpdk/rte_eal.h");

    const lsm_backend: []const u8 = if (have_rocksdb)
        "rocksdb"
    else if (have_leveldb)
        "leveldb"
    else
        "none";

    const options = b.addOptions();
    options.addOption([]const u8, "lsm_backend", lsm_backend);
    options.addOption(bool, "have_tls", have_openssl);
    options.addOption(bool, "have_quic", have_ngtcp2);
    options.addOption(bool, "have_dpdk", have_dpdk);
    const options_mod = options.createModule();

    // C libraries reach Zig through `zig translate-c` (Zig 0.17 removed
    // @cImport). Each shim header is translated only when the library
    // was probed present; otherwise the importing file compiles against
    // an empty struct and reports the library unavailable.
    var imports: std.ArrayList(std.Build.Module.Import) = .empty;
    imports.append(b.allocator, .{ .name = "build_options", .module = options_mod }) catch @panic("OOM");
    if (have_openssl) {
        const tc = b.addTranslateC(.{
            .root_source_file = b.path("src/c/c_openssl.h"),
            .target = target,
            .optimize = optimize,
        });
        imports.append(b.allocator, .{ .name = "c_openssl", .module = tc.createModule() }) catch @panic("OOM");
    }
    if (std.mem.eql(u8, lsm_backend, "rocksdb") or std.mem.eql(u8, lsm_backend, "leveldb")) {
        const tc = b.addTranslateC(.{
            .root_source_file = b.path(if (std.mem.eql(u8, lsm_backend, "rocksdb")) "src/c/c_rocksdb.h" else "src/c/c_leveldb.h"),
            .target = target,
            .optimize = optimize,
        });
        imports.append(b.allocator, .{ .name = "c_lsm", .module = tc.createModule() }) catch @panic("OOM");
    }
    if (have_ngtcp2) {
        const tc = b.addTranslateC(.{
            .root_source_file = b.path("src/c/c_ngtcp2.h"),
            .target = target,
            .optimize = optimize,
        });
        imports.append(b.allocator, .{ .name = "c_ngtcp2", .module = tc.createModule() }) catch @panic("OOM");
    }
    if (have_dpdk) {
        const tc = b.addTranslateC(.{
            .root_source_file = b.path("src/c/c_dpdk.h"),
            .target = target,
            .optimize = optimize,
        });
        // Ubuntu ships DPDK headers under /usr/include/dpdk, not on the
        // default include path (rte_config.h lives in the arch dir).
        tc.addIncludePath(.{ .cwd_relative = "/usr/include/dpdk" });
        tc.addIncludePath(.{ .cwd_relative = "/usr/include/x86_64-linux-gnu/dpdk" });
        imports.append(b.allocator, .{ .name = "c_dpdk", .module = tc.createModule() }) catch @panic("OOM");
    }
    const common_imports = imports.toOwnedSlice(b.allocator) catch @panic("OOM");

    // VM Zig: zwasm (Wasm runtime in Zig) as a package dependency.
    // WASI tier p1 keeps the build lean; actors use host imports,
    // not WASI.
    const zwasm_dep = b.dependency("zwasm", .{
        .target = target,
        .optimize = optimize,
    });
    const zwasm_mod = zwasm_dep.module("zwasm");

    // Guest actor modules: the same vm_guest.zig compiled to
    // wasm32-freestanding at two versions, embedded in the host
    // binary so --vm works with no external files and HOTSWAP can
    // demonstrate a live v1 -> v2 code change.
    const guest_target = b.resolveTargetQuery(.{
        .cpu_arch = .wasm32,
        .os_tag = .freestanding,
    });
    const guest_bins = blk: {
        var bins: [2]std.Build.LazyPath = undefined;
        for ([_]u32{ 1, 2 }, 0..) |version, i| {
            const guest_options = b.addOptions();
            guest_options.addOption(u32, "guest_version", version);
            const guest_mod = b.createModule(.{
                .root_source_file = b.path("src/vm_guest.zig"),
                .target = guest_target,
                .optimize = .fast,
            });
            guest_mod.addImport("guest_options", guest_options.createModule());
            const guest = b.addExecutable(.{
                .name = if (version == 1) "vm-guest-v1" else "vm-guest-v2",
                .root_module = guest_mod,
            });
            guest.entry = .disabled;
            guest.rdynamic = true;
            guest.stack_size = 16 * 1024;
            bins[i] = guest.getEmittedBin();
        }
        break :blk bins;
    };

    const exe_mod = b.createModule(.{
        .root_source_file = b.path("src/main.zig"),
        .target = target,
        .optimize = optimize,
        .link_libc = true,
        .imports = common_imports,
    });
    exe_mod.addImport("zwasm", zwasm_mod);
    exe_mod.addAnonymousImport("vm_guest_v1", .{ .root_source_file = guest_bins[0] });
    exe_mod.addAnonymousImport("vm_guest_v2", .{ .root_source_file = guest_bins[1] });
    const exe = b.addExecutable(.{
        .name = "beat-zig",
        .root_module = exe_mod,
    });
    linkDeps(exe, have_openssl, lsm_backend, have_ngtcp2, have_dpdk);
    b.installArtifact(exe);

    // Live integration runner (smoke/multi/vm suites against the
    // real server binary): ./zig-out/bin/beat-test smoke|multi|vm|all
    const integration_mod = b.createModule(.{
        .root_source_file = b.path("tests/integration.zig"),
        .target = target,
        .optimize = optimize,
        .link_libc = true,
    });
    integration_mod.addImport("sys", b.createModule(.{
        .root_source_file = b.path("src/sys.zig"),
        .target = target,
        .optimize = optimize,
        .link_libc = true,
    }));
    const integration = b.addExecutable(.{
        .name = "beat-test",
        .root_module = integration_mod,
    });
    b.installArtifact(integration);
    const integration_cmd = b.addRunArtifact(integration);
    integration_cmd.step.dependOn(b.getInstallStep());
    integration_cmd.addArg("all");
    const integration_step = b.step("integration", "Run live integration suites (smoke|multi|vm|all)");
    integration_step.dependOn(&integration_cmd.step);

    const test_mod = b.createModule(.{
        .root_source_file = b.path("src/root.zig"),
        .target = target,
        .optimize = optimize,
        .link_libc = true,
        .imports = common_imports,
    });
    test_mod.addImport("zwasm", zwasm_mod);
    test_mod.addAnonymousImport("vm_guest_v1", .{ .root_source_file = guest_bins[0] });
    test_mod.addAnonymousImport("vm_guest_v2", .{ .root_source_file = guest_bins[1] });
    // Golden frame vectors live under tests/ for SDK lanes; the
    // protocol_v2 conformance test embeds them from there.
    test_mod.addAnonymousImport("protocol_v2_golden", .{ .root_source_file = b.path("tests/protocol_v2_golden.txt") });
    const unit_tests = b.addTest(.{
        .root_module = test_mod,
    });
    linkDeps(unit_tests, have_openssl, lsm_backend, have_ngtcp2, have_dpdk);

    const run_tests = b.addRunArtifact(unit_tests);
    const test_step = b.step("test", "Run unit tests");
    test_step.dependOn(&run_tests.step);

    // In-process deep-pipeline/batch frame bench (server per-op
    // CPU + allocs/op, no network): zig build frame-bench -- [ops]
    const frame_bench_mod = b.createModule(.{
        .root_source_file = b.path("src/frame_bench.zig"),
        .target = target,
        .optimize = optimize,
        .link_libc = true,
        .imports = common_imports,
    });
    const frame_bench = b.addExecutable(.{
        .name = "frame-bench",
        .root_module = frame_bench_mod,
    });
    linkDeps(frame_bench, have_openssl, lsm_backend, have_ngtcp2, have_dpdk);
    const frame_bench_cmd = b.addRunArtifact(frame_bench);
    if (b.option([]const u8, "frame-bench-ops", "Ops per rep for frame-bench")) |ops| {
        frame_bench_cmd.addArg(ops);
    }
    const frame_bench_step = b.step("frame-bench", "Run in-process v1/v2/batch frame bench");
    frame_bench_step.dependOn(&frame_bench_cmd.step);

    const run_cmd = b.addRunArtifact(exe);
    run_cmd.step.dependOn(b.getInstallStep());
    const run_step = b.step("run", "Run the beat-zig server");
    run_step.dependOn(&run_cmd.step);
}

fn linkDeps(
    compile: *std.Build.Step.Compile,
    have_openssl: bool,
    lsm_backend: []const u8,
    have_ngtcp2: bool,
    have_dpdk: bool,
) void {
    const mod = compile.root_module;
    if (have_openssl) {
        mod.linkSystemLibrary("ssl", .{});
        mod.linkSystemLibrary("crypto", .{});
    }
    if (std.mem.eql(u8, lsm_backend, "rocksdb")) {
        mod.linkSystemLibrary("rocksdb", .{});
    } else if (std.mem.eql(u8, lsm_backend, "leveldb")) {
        mod.linkSystemLibrary("leveldb", .{});
    }
    if (have_ngtcp2) {
        mod.linkSystemLibrary("ngtcp2", .{});
    }
    if (have_dpdk) {
        // Ubuntu has no single libdpdk: the EAL lives in librte_eal
        // (rte_eal_init / rte_version); its DT_NEEDED entries pull the
        // rest of the rte libs in.
        mod.linkSystemLibrary("rte_eal", .{});
    }
}
