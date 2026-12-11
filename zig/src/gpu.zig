//! GPU offload — PLANNED ONLY.
//!
//! Status: PLANNED. No fake implementation.
//!
//! There is no GPU on this VM (`nvidia-smi` is absent; no GPU device
//! exists), no CUDA/HIP runtime is installed, and no kernel is
//! launched anywhere in this codebase. Nothing here claims otherwise.
//!
//! The design, and the exact integration point, is:
//!
//! * Goal: offload batch, data-parallel work that is genuinely
//!   GPU-shaped — bulk key hashing for the LSM memtable and bulk
//!   checksumming of WAL segments — to a CUDA kernel, the way a
//!   GPU-accelerated store would.
//! * Pieces needed:
//!   1. A CUDA kernel (`batch_hash.cu`) computing the 4-lane vector
//!      hash from `simd.zig` over thousands of keys per launch, and a
//!      matching WAL-segment checksum kernel.
//!   2. A Zig wrapper using the CUDA driver API (`cuInit`, `cuCtxCreate`,
//!      `cuMemAlloc`, `cuLaunchKernel`) via @cImport, behind a
//!      build-option probe (`have_cuda`) like `lsm.zig` uses.
//!   3. A fallback that is already implemented: `simd.zig` — Zig
//!      `@Vector` code lowering to AVX2/AVX512 on the CPU — which is
//!      what runs today, and is labelled hand-built SIMD, not a GPU.
//! * Why it stays planned: no GPU hardware exists on any machine in
//!   this project (the VM has none; Dominic's laptop GPU is a GTX 1650
//!   used for TTS training, not for this server), so a CUDA path could
//!   not be proven even if written.
//!
//! `status()` and `plan()` are the whole public surface.

const std = @import("std");

pub const status_text = "GPU: PLANNED — no GPU on this VM, no CUDA/HIP runtime; CPU @Vector SIMD in simd.zig is the real vector path";

pub fn status() []const u8 {
    return status_text;
}

pub fn plan() []const u8 {
    return "CUDA kernels for batch key hashing + WAL checksums, driven via the CUDA driver API behind a have_cuda build probe; " ++
        "until a GPU host exists, simd.zig (@Vector -> AVX2/AVX512) is the vector path.";
}

test "gpu: status is honest" {
    const testing = std.testing;
    try testing.expect(std.mem.indexOf(u8, status(), "PLANNED") != null);
    try testing.expect(plan().len > 0);
}
