#!/usr/bin/env python3
"""Orchestrate raw-C vs SDK-C paired bench + connection ramp.

Starts beat-zig server process(es) on one port, runs bench workers,
samples server RSS/CPU from /proc, aggregates JSON lines, prints a
markdown table per level.

VM fd reality: RLIMIT_NOFILE hard cap is 4096 on the dev VM and
cannot be raised (setrlimit/prlimit EPERM), so one process holds at
most ~4k connections. Above that this script shards BOTH sides:
multiple client worker processes and multiple beat-zig processes
sharing the port via SO_REUSEPORT (each with its own data dir; the
mixed workload uses shared bench keys, so cross-process key state
is not coherent -- held/errors/ops are still exact, GET hit may
miss on a shard that never saw the SET, which the reply check
counts as success either way since $-1 is a valid reply).
On CI (GitHub runner, passwordless sudo) run with --single-server
after raising ulimit (see README) for a true single-server 50k ramp.

Usage:
  run_bench.py paired [--port 18103] [--rounds 10] [--burst 2000]
  run_bench.py ramp [--port 18103] [--levels 100,500,...] [--secs 3]
                    [--threads 8] [--sides sdk,raw]
Server binary: $BEAT_ZIG or zig/zig-out/bin/beat-zig relative to repo.
"""
import argparse
import json
import os
import shutil
import signal
import subprocess
import sys
import time

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", ".."))
BENCH = os.path.join(os.path.dirname(__file__), "bench")
PER_PROC_CONNS = 3000  # fd cap 4096 minus stdio/epoll/listen headroom


def server_bin():
    p = os.environ.get("BEAT_ZIG") or os.path.join(ROOT, "zig", "zig-out", "bin", "beat-zig")
    if not os.path.exists(p):
        sys.exit(f"server binary not found: {p} (build zig/ first or set BEAT_ZIG)")
    return p


def mem_available_mb():
    with open("/proc/meminfo") as f:
        for line in f:
            if line.startswith("MemAvailable:"):
                return int(line.split()[1]) // 1024
    return -1


def proc_stats(pid):
    """(rss_kb, cpu_ms) from /proc, or (0,0) if gone."""
    try:
        with open(f"/proc/{pid}/status") as f:
            rss = next(int(l.split()[1]) for l in f if l.startswith("VmRSS:"))
        with open(f"/proc/{pid}/stat") as f:
            fields = f.read().rsplit(") ", 1)[1].split()
        ticks = int(fields[11]) + int(fields[12])  # utime+stime
        return rss, ticks * 1000 // os.sysconf("SC_CLK_TCK")
    except Exception:
        return 0, 0


class Servers:
    def __init__(self, port, count, workers):
        self.procs = []
        self.dirs = []
        for i in range(count):
            # Not /tmp: small tmpfs fills -> WAL ENOSPC (Go bench note).
            d = os.path.expanduser(f"~/.cache/beat-sdk-c-data-{port}-{i}")
            shutil.rmtree(d, ignore_errors=True)
            os.makedirs(d, exist_ok=True)
            self.dirs.append(d)
            p = subprocess.Popen(
                [server_bin(), "--port", str(port), "--data-dir", d,
                 "--workers", str(workers), "--no-wal"],
                stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
            self.procs.append(p)
        # Wait until the port accepts (first server prints listening;
        # REUSEPORT peers may lag, give them a moment).
        import socket
        deadline = time.time() + 60
        while time.time() < deadline:
            if any(p.poll() is not None for p in self.procs):
                out = ""
                for p in self.procs:
                    if p.poll() is not None and p.stdout:
                        out += p.stdout.read() or ""
                self.stop()
                sys.exit(f"server exited early:\n{out[-2000:]}")
            try:
                with socket.create_connection(("127.0.0.1", port), timeout=2) as s:
                    s.sendall(b"PING\n")
                    if b"PONG" in s.recv(64):
                        break
            except OSError:
                time.sleep(0.2)
        else:
            self.stop()
            sys.exit("server did not come up in 60s")
        time.sleep(0.5 * count)

    def stats(self):
        rss = cpu = 0
        for p in self.procs:
            r, c = proc_stats(p.pid)
            rss += r
            cpu += c
        return rss, cpu

    def stop(self):
        for p in self.procs:
            if p.poll() is None:
                p.send_signal(signal.SIGTERM)
        for p in self.procs:
            try:
                p.wait(timeout=10)
            except subprocess.TimeoutExpired:
                p.kill()
        for d in self.dirs:
            shutil.rmtree(d, ignore_errors=True)


def build_bench():
    src = os.path.join(os.path.dirname(__file__), "bench.c")
    sdk = os.path.join(ROOT, "sdk", "c", "beat_client.c")
    if not os.path.exists(BENCH) or os.path.getmtime(BENCH) < max(
            os.path.getmtime(src), os.path.getmtime(sdk)):
        subprocess.run(["cc", "-O2", "-Wall", "-Wextra", "-o", BENCH,
                        src, sdk, "-lpthread"], check=True)


def seed(port):
    import socket
    with socket.create_connection(("127.0.0.1", port), timeout=5) as s:
        s.sendall(b"SET benchkey benchvalue\nADDSET benchset member1\n")
        s.recv(4096)


def cmd_paired(args):
    build_bench()
    srv = Servers(args.port, 1, args.workers)
    try:
        seed(args.port)
        rss0, cpu0 = srv.stats()
        t0 = time.time()
        r = subprocess.run([BENCH, "paired", "--port", str(args.port),
                            "--rounds", str(args.rounds),
                            "--burst", str(args.burst)],
                           capture_output=True, text=True, timeout=3600)
        wall = time.time() - t0
        rss1, cpu1 = srv.stats()
        print(r.stdout, end="")
        if r.returncode != 0:
            print(r.stderr, file=sys.stderr)
        print(f"server: RSS {rss1 // 1024} MB, CPU {(cpu1 - cpu0) / wall / 10:.0f}% "
              f"of one core over {wall:.1f}s (RSS before {rss0 // 1024} MB)")
        return r.returncode
    finally:
        srv.stop()


def run_level(args, side, conns):
    nworkers = (conns + PER_PROC_CONNS - 1) // PER_PROC_CONNS
    nservers = 1 if args.single_server else nworkers
    workers_flag = args.workers if nservers == 1 else 2  # REUSEPORT needs workers>1
    srv = Servers(args.port, nservers, workers_flag)
    try:
        seed(args.port)
        rss0, cpu0 = srv.stats()
        procs = []
        t0 = time.time()
        for i in range(nworkers):
            n = min(PER_PROC_CONNS, conns - i * PER_PROC_CONNS)
            procs.append(subprocess.Popen(
                [BENCH, "ramp", "--side", side, "--port", str(args.port),
                 "--conns", str(n), "--secs", str(args.secs),
                 "--threads", str(args.threads), "--id", str(i)],
                stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
                env={**os.environ, "MALLOC_ARENA_MAX": "2"}))
            time.sleep(0.1)
        results = []
        for p in procs:
            out, err = p.communicate(timeout=1800)
            for line in out.splitlines():
                if line.startswith("{"):
                    results.append(json.loads(line))
            if p.returncode not in (0, 2):
                print(f"worker rc={p.returncode}: {err[-500:]}", file=sys.stderr)
        wall = time.time() - t0
        rss1, cpu1 = srv.stats()
        held = sum(r["held"] for r in results)
        ops = sum(r["ops"] for r in results)
        errors = sum(r["errors"] + r["conn_errors"] for r in results)
        # ops/s over the measure window (workers share --secs).
        ops_s = ops / args.secs if args.secs else 0
        # Latency percentiles: worst worker bucket (conservative).
        p50 = max((r["p50_us"] for r in results), default=0)
        p99 = max((r["p99_us"] for r in results), default=0)
        client_rss = sum(r["rss_kb"] for r in results)
        client_cpu = sum(r["cpu_ms"] for r in results)
        errs = {r.get("first_err") for r in results if r.get("first_err") not in (None, "ok")}
        if errs:
            print(f"note: {side} {conns} first_err={errs}", file=sys.stderr)
        print(f"| {conns:,} | {side} | {held:,} | {errors} | {ops_s:,.0f} | "
              f"{p50 / 1000:.2f}ms | {p99 / 1000:.2f}ms | "
              f"{client_cpu / (args.secs * 10):.0f}% | "
              f"{(cpu1 - cpu0) / wall / 10:.0f}% | "
              f"{client_rss / 1024:.1f} | {client_rss * 1024 // max(held,1):,} | "
              f"{rss1 / 1024:.0f} | {nworkers}w/{nservers}s |")
        sys.stdout.flush()
        return {"conns": conns, "side": side, "held": held, "errors": errors,
                "ops_s": ops_s, "p50_us": p50, "p99_us": p99,
                "client_rss_kb": client_rss, "server_rss_kb": rss1,
                "client_cpu_ms": client_cpu, "server_cpu_ms": cpu1 - cpu0,
                "wall_s": wall, "workers": nworkers, "servers": nservers,
                "mem_avail_mb": mem_available_mb()}
    finally:
        srv.stop()
        time.sleep(2)  # TIME_WAIT / fd drain between levels


def cmd_ramp(args):
    build_bench()
    levels = [int(x) for x in args.levels.split(",")]
    sides = args.sides.split(",")
    print(f"ramp: mixed workload, {args.secs}s measure/level, "
          f"SDK threads/worker={args.threads}, per-proc cap {PER_PROC_CONNS} conns "
          f"(fd hard cap 4096 on this VM), MemAvailable {mem_available_mb()} MB")
    print("| Conns | Side | Held | Errors | Ops/s | p50 | p99 | Client CPU% | "
          "Server CPU% | Client RSS MB | Client B/conn | Server RSS MB | Procs |")
    print("|---:|---|---:|---:|---:|---|---|---:|---:|---:|---:|---:|---|")
    all_results = []
    for conns in levels:
        if mem_available_mb() < 600:
            print(f"STOP before {conns}: MemAvailable {mem_available_mb()} MB < 600 MB guard")
            break
        for side in sides:
            all_results.append(run_level(args, side, conns))
    if args.json_out:
        with open(args.json_out, "w") as f:
            json.dump(all_results, f, indent=1)
    return 0


def main():
    ap = argparse.ArgumentParser()
    sub = ap.add_subparsers(dest="cmd", required=True)
    for name in ("paired", "ramp"):
        p = sub.add_parser(name)
        p.add_argument("--port", type=int, default=18103)
        p.add_argument("--workers", type=int, default=0,
                       help="server --workers (0=auto) for single-server runs")
    sub.choices["paired"].add_argument("--rounds", type=int, default=10)
    sub.choices["paired"].add_argument("--burst", type=int, default=2000)
    r = sub.choices["ramp"]
    r.add_argument("--levels", default="100,500,1000,2000,3000,5000,10000,20000,30000,50000")
    r.add_argument("--secs", type=float, default=3)
    r.add_argument("--threads", type=int, default=8)
    r.add_argument("--sides", default="sdk,raw")
    r.add_argument("--single-server", action="store_true",
                   help="one server process (CI with raised ulimit)")
    r.add_argument("--json-out", default="")
    args = ap.parse_args()
    return cmd_paired(args) if args.cmd == "paired" else cmd_ramp(args)


if __name__ == "__main__":
    sys.exit(main())
