#!/usr/bin/env python3
"""BEAT protocol bench coordinator: v1 line vs spec v2.2.1 vs raw.

Spawns the Zig load worker (bench/proto_worker.zig) in several
processes against one server build, same run, alternating proto
order per rep, median reported. Raw styles (raw1/raw2) are the
prebuilt-bytes ceiling reference; v1/v2 build+parse honestly.

Modes:
  matrix  workload cells: seq, pipeline 1/10/100, batch 10/100,
          mixed, hotkey, value sizes, pubsub fanout
  ramp    connection ramp idle+active per level per proto
  probe   report server v1/v2 support only

The coordinator starts the server itself (--server-bin) unless
--external-port points at an already-running server (stub tests).
fd limits: workers+server are launched under `sudo -n prlimit
--nofile=262144` when sudo works (VM hard limit is 4096, which
caps any single process below 4k connections); the limit actually
used is recorded in the results. Never faked: a proto the server
does not speak is recorded unsupported with the probe evidence.
"""
import argparse
import json
import math
import os
import shutil
import socket
import struct
import subprocess
import sys
import tempfile
import threading
import time

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
WORKER = os.path.join(HERE, "proto-worker")
WORKER_SRC = os.path.join(HERE, "proto_worker.zig")

def _prlimit_works():
    # sudo existing is not enough: on the dev VM prlimit raise is
    # EPERM despite root (no-new-privs), hard cap stays 4096.
    r = subprocess.run(["sudo", "-n", "prlimit", "--nofile=262144:262144",
                        "bash", "-c", "ulimit -n"],
                       capture_output=True, text=True)
    return r.returncode == 0 and r.stdout.strip() == "262144"


SUDO_OK = _prlimit_works()
FD_LIMIT = 262144 if SUDO_OK else None


def wrap(cmd):
    if SUDO_OK:
        return ["sudo", "-n", "prlimit", f"--nofile={FD_LIMIT}:{FD_LIMIT}"] + cmd
    return cmd


def build_worker(zig):
    if os.path.exists(WORKER) and os.path.getmtime(WORKER) >= os.path.getmtime(WORKER_SRC):
        return
    cmd = [zig, "build-exe", "-O", "ReleaseFast",
           f"-femit-bin={WORKER}", WORKER_SRC]
    print("building worker:", " ".join(cmd), flush=True)
    subprocess.run(cmd, check=True)


def mem_available_mb():
    with open("/proc/meminfo") as f:
        for line in f:
            if line.startswith("MemAvailable:"):
                return int(line.split()[1]) / 1024
    return -1


def proc_stat(pid):
    try:
        with open(f"/proc/{pid}/stat") as f:
            parts = f.read().rsplit(") ", 1)[1].split()
        utime, stime = int(parts[11]), int(parts[12])  # clock ticks
        rss_pages = int(parts[21])
        return utime + stime, rss_pages * os.sysconf("SC_PAGE_SIZE") / 1e6
    except Exception:
        return None, None


class Server:
    def __init__(self, bin_path, port, workers="auto"):
        self.bin_path = bin_path
        self.workers_arg = workers
        self.restarts = getattr(self, "restarts", 0)
        self.port = port
        # Not /tmp: 512MB tmpfs fills with WAL and kills the server
        # (NoSpaceLeft) mid-matrix; workspace disk has room.
        base = os.path.join(HERE, "results")
        os.makedirs(base, exist_ok=True)
        self.data_dir = tempfile.mkdtemp(prefix=".proto-data-", dir=base)
        cmd = wrap([bin_path, "--port", str(port),
                    "--data-dir", self.data_dir, "--workers", workers])
        self.log = open(os.path.join(self.data_dir, "server.log"), "wb")
        self.proc = subprocess.Popen(cmd, stdout=self.log, stderr=self.log)
        self.pid = self.find_pid(bin_path)
        self.peak_rss_mb = 0
        self.cpu_ticks0 = None
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._sample, daemon=True)

    def find_pid(self, bin_path):
        # prlimit/sudo wrap: find real server pid by our data-dir
        # in cmdline (other beat-zig processes may exist on the box).
        for _ in range(50):
            for pid in os.listdir("/proc"):
                if not pid.isdigit():
                    continue
                try:
                    with open(f"/proc/{pid}/cmdline", "rb") as f:
                        cmd = f.read().decode(errors="replace")
                except OSError:
                    continue
                if self.data_dir in cmd and "beat-zig" in cmd:
                    # sudo/prlimit wrappers carry the same cmdline
                    # but their argv0 is sudo/prlimit; the real
                    # server's argv0 is the binary path. (exe
                    # readlink fails EPERM on the root-owned server
                    # from the runner user -- that silently sampled
                    # the sudo wrapper: 0% CPU, 7.4 MB constant,
                    # runs 49120035895 and 49133175939.)
                    argv0 = cmd.split("\x00")[0]
                    if argv0.endswith("beat-zig"):
                        return int(pid)
            time.sleep(0.1)
        return self.proc.pid

    def _sample(self):
        while not self._stop.is_set():
            _, rss = proc_stat(self.pid)
            if rss:
                self.peak_rss_mb = max(self.peak_rss_mb, rss)
            time.sleep(0.1)

    def start_sampling(self):
        self.peak_rss_mb = 0
        self.cpu_ticks0, _ = proc_stat(self.pid)
        self.t0 = time.time()
        if not self._thread.is_alive():
            self._thread.start()

    def stop_sampling(self):
        ticks, rss = proc_stat(self.pid)
        wall = time.time() - self.t0
        hz = os.sysconf("SC_CLK_TCK")
        cpu_pct = None
        if ticks is not None and self.cpu_ticks0 is not None and wall > 0:
            cpu_pct = (ticks - self.cpu_ticks0) / hz / wall * 100
        return {"server_pid": self.pid,
                "server_sampling_valid": bool(rss and rss > 20),
                "server_cpu_pct_one_core": cpu_pct,
                "server_peak_rss_mb": round(self.peak_rss_mb, 1),
                "server_rss_mb": round(rss, 1) if rss else None}

    def alive(self):
        return self.proc.poll() is None

    def log_tail(self, n=2000):
        try:
            with open(os.path.join(self.data_dir, "server.log"), "rb") as f:
                return f.read()[-n:].decode(errors="replace")
        except OSError:
            return ""

    def wait_ready(self, timeout=15):
        end = time.time() + timeout
        while time.time() < end:
            try:
                with socket.create_connection(("127.0.0.1", self.port), timeout=2) as s:
                    s.sendall(b"PING\n")
                    if b"PONG" in s.recv(64):
                        return True
            except OSError:
                time.sleep(0.2)
        return False

    def stop(self):
        self._stop.set()
        subprocess.run(["kill", "-9", str(self.pid)], capture_output=True)
        subprocess.run(["sudo", "-n", "kill", "-9", str(self.pid)],
                       capture_output=True)
        try:
            self.proc.wait(timeout=5)
        except Exception:
            self.proc.kill()
        shutil.rmtree(self.data_dir, ignore_errors=True)


def probe(port):
    """Detect v1 and v2 (frame HELLO and text HELLO 2) support."""
    result = {"v1": False, "v2_frame_hello": False, "v2_text_hello": False,
              "evidence": []}
    try:
        with socket.create_connection(("127.0.0.1", port), timeout=3) as s:
            s.sendall(b"PING\n")
            data = s.recv(64)
            result["v1"] = b"PONG" in data
            result["evidence"].append(f"v1 PING -> {data!r}")
    except OSError as e:
        result["evidence"].append(f"v1 probe error {e}")
    # Spec text upgrade: HELLO 2 -> binary HELLO reply frame.
    try:
        with socket.create_connection(("127.0.0.1", port), timeout=3) as s:
            s.settimeout(3)
            s.sendall(b"HELLO 2\n")
            data = s.recv(4096)
            result["v2_text_hello"] = len(data) >= 8 and data[0] == 0x00
            result["evidence"].append(f"v2_text_hello -> {len(data)} bytes, first={data[:16]!r}")
    except OSError as e:
        result["evidence"].append(f"v2_text_hello probe error {e}")
    # Spec v2.2.1 direct binary HELLO frame (40-byte fixed body).
    body = struct.pack("<HHIIIII", 2, 2, 0x3FF, 0, 16 * 1024 * 1024,
                       1024 * 1024, 256 * 1024) + b"\x00" * 16
    hello = struct.pack("<BBHI", 0x00, 0, 0, len(body)) + body
    try:
        with socket.create_connection(("127.0.0.1", port), timeout=3) as s:
            s.settimeout(3)
            s.sendall(hello)
            data = s.recv(4096)
            result["v2_frame_hello"] = len(data) >= 8 and data[0] == 0x00
            result["evidence"].append(
                f"spec_frame_hello -> {len(data)} bytes, first={data[:16]!r}")
    except OSError as e:
        result["evidence"].append(f"spec_frame_hello probe error {e}")
    result["v2"] = result["v2_frame_hello"]
    return result


cell_counter = 0


def run_cell(port, server, proto, workload, conns, pipeline=1,
             duration_ms=3000, warmup_ms=500, idle_ms=0,
             value_size=16, keyspace=10000, pubs=4, workers=None):
    global cell_counter
    cell_counter += 1
    if workers is None:
        workers = max(1, min(16, math.ceil(conns / 4000)))
    if workload == "seq":
        workers, conns = 1, 1
    per = [conns // workers + (1 if i < conns % workers else 0)
           for i in range(workers)]
    src_base = 1 + (cell_counter * 53) % 150
    procs = []
    if server and not server.alive():
        print(f"SERVER DIED before {proto} {workload}; log tail:\n"
              f"{server.log_tail()}\nrestarting fresh server", flush=True)
        server.stop()
        server.__init__(server.bin_path, server.port, server.workers_arg)
        server.wait_ready()
        server.restarts = getattr(server, "restarts", 0) + 1
    if server:
        server.start_sampling()
    t0 = time.time()
    for w in range(workers):
        if per[w] == 0:
            continue
        cmd = wrap([WORKER, "--proto", proto, "--workload", workload,
                    "--conns", str(per[w]), "--pipeline", str(pipeline),
                    "--duration-ms", str(duration_ms),
                    "--warmup-ms", str(warmup_ms),
                    "--idle-ms", str(idle_ms),
                    "--value-size", str(value_size),
                    "--keyspace", str(keyspace),
                    "--port", str(port),
                    "--src-base", str(src_base + w * 2),
                    "--pubs", str(max(1, pubs // workers)),
                    "--seed", str(w + 1),
                    "--connect-timeout-ms", str(25000 if conns <= 10000 else 180000)])
        procs.append(subprocess.Popen(cmd, stdout=subprocess.PIPE,
                                      stderr=subprocess.PIPE, text=True))
    results = []
    for p in procs:
        try:
            out, err = p.communicate(timeout=duration_ms / 1000 + idle_ms / 1000 + 180)
        except subprocess.TimeoutExpired:
            p.kill()
            out, err = p.communicate()
            results.append({"error": "worker timeout", "stderr": err[-500:]})
            continue
        line = out.strip().splitlines()[-1] if out.strip() else ""
        try:
            results.append(json.loads(line))
        except Exception:
            results.append({"error": "bad worker output", "stdout": out[-500:],
                            "stderr": err[-500:], "rc": p.returncode})
    wall = time.time() - t0
    srv = server.stop_sampling() if server else {}
    return aggregate(proto, workload, conns, pipeline, value_size,
                     workers, results, wall, srv)


def aggregate(proto, workload, conns, pipeline, value_size, workers,
              results, wall, srv):
    ok = [r for r in results if "ops" in r]
    hist = {}
    for r in ok:
        for idx, cnt in r["hist"]:
            hist[idx] = hist.get(idx, 0) + cnt
    ops = sum(r["ops"] for r in ok)
    dur = max((r["duration_s"] for r in ok), default=0)
    cell = {
        "proto": proto, "workload": workload, "conns_target": conns,
        "pipeline": pipeline, "value_size": value_size,
        "client_procs": workers,
        "conns_per_proc": math.ceil(conns / workers) if workers else conns,
        "held": sum(r["held"] for r in ok),
        "held_final": sum(r["held_final"] for r in ok),
        "idle_held": sum(r["idle_held"] for r in ok),
        "connect_errors": sum(r["connect_errors"] for r in ok),
        "ops": ops, "errors": sum(r["errors"] for r in ok),
        "push_received": sum(r["push_received"] for r in ok),
        "duration_s": dur,
        "ops_per_s": round(ops / dur) if dur else 0,
        "push_per_s": round(sum(r["push_received"] for r in ok) / dur) if dur else 0,
        "client_cpu_pct_one_core": round(
            sum(r["cpu_ms"] for r in ok) / 10 / wall) if wall else None,
        "hello_failed": any(r["hello_failed"] for r in ok),
        "worker_errors": [r for r in results if "ops" not in r],
        **srv,
    }
    cell.update(percentiles(hist, max((r["max_ns"] for r in ok), default=0)))
    return cell


def percentiles(hist, max_ns):
    total = sum(hist.values())
    if not total:
        return {"p50_us": None, "p99_us": None, "p999_us": None, "max_us": None}

    def at(q):
        need = total * q
        seen = 0
        for idx in sorted(hist):
            seen += hist[idx]
            if seen >= need:
                return round(1000 * (1.02 ** (idx + 1)) / 1000, 1)  # us
        return round(max_ns / 1000, 1)

    return {"p50_us": at(0.50), "p99_us": at(0.99), "p999_us": at(0.999),
            "max_us": round(max_ns / 1000, 1), "latency_samples": total}


MATRIX = [
    # (workload, conns, pipeline, value_size, label)
    ("seq", 1, 1, 16, "sequential 1 conn pipeline1"),
    ("pipeline", 100, 1, 16, "concurrent 100 conns pipeline1"),
    ("pipeline", 100, 10, 16, "pipeline10 100 conns"),
    ("pipeline", 100, 100, 16, "pipeline100 100 conns"),
    ("pipeline", 100, 1000, 16, "pipeline1000 100 conns"),
    ("batch", 100, 10, 16, "batch10 100 conns (v2 BATCH envelope; v1/raw1 = 10 lines one send)"),
    ("batch", 100, 100, 16, "batch100 100 conns (v2 BATCH envelope; v1/raw1 = 100 lines one send)"),
    ("batch", 100, 1000, 16, "batch1000 100 conns (v2 BATCH envelope; v1/raw1 = 1000 lines one send)"),
    ("mixed", 100, 1, 16, "mixed presence cycle 100 conns"),
    ("mixed", 100, 10, 16, "mixed pipeline10 100 conns"),
    ("hotkey", 100, 1, 16, "hot-key INCR/GET 100 conns"),
    ("value", 50, 1, 16, "value 16B SET/GET 50 conns"),
    ("value", 50, 1, 256, "value 256B SET/GET 50 conns"),
    ("value", 50, 1, 4096, "value 4KB SET/GET 50 conns"),
    ("value", 20, 1, 65536, "value 64KB SET/GET 20 conns (v2 only)"),
    ("pubsub", 500, 10, 16, "pubsub fanout 500 subs, 4 pubs pipeline10"),
]


def median_cell(cells):
    cells = sorted(cells, key=lambda c: c["ops_per_s"])
    return cells[len(cells) // 2]


def fmt_cell(c):
    return (f"{c['proto']}: {c['ops_per_s']:,} ops/s, p50 {c['p50_us']}us, "
            f"p99 {c['p99_us']}us, p99.9 {c['p999_us']}us, max {c['max_us']}us, "
            f"held {c['held']}/{c['conns_target']}, errors {c['errors']}, "
            f"connect errors {c['connect_errors']}, "
            f"server CPU {round(c['server_cpu_pct_one_core']) if c.get('server_cpu_pct_one_core') is not None else None}% of one core, "
            f"client CPU {c['client_cpu_pct_one_core']}% of one core, "
            f"server peak RSS {c.get('server_peak_rss_mb')} MB"
            + (f", push {c['push_per_s']:,}/s" if c["push_per_s"] else ""))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("mode", choices=["matrix", "ramp", "probe", "all"])
    ap.add_argument("--server-bin", default=os.path.join(ROOT, "zig/zig-out/bin/beat-zig"))
    ap.add_argument("--external-port", type=int, default=0,
                    help="use already-running server/stub on this port")
    ap.add_argument("--port", type=int, default=5555)
    ap.add_argument("--workers", default="auto")
    ap.add_argument("--protos", default="v1,v2,raw1,raw2")
    ap.add_argument("--reps", type=int, default=3)
    ap.add_argument("--duration-ms", type=int, default=3000)
    ap.add_argument("--levels", default="50000,100000,150000,200000")
    ap.add_argument("--ramp-duration-ms", type=int, default=3000)
    ap.add_argument("--idle-ms", type=int, default=2000)
    ap.add_argument("--out", default="")
    ap.add_argument("--zig", default=os.path.expanduser("~/.local/bin/zig"))
    ap.add_argument("--label", default="")
    ap.add_argument("--cells", default="",
                    help="comma-separated label prefixes; only matching matrix cells run")
    ap.add_argument("--matrix-conns", type=int, default=0,
                    help="cap matrix connection counts (small-host runs); 0 = as listed")
    ap.add_argument("--fresh-server-per-cell", action="store_true",
                    help="restart the server with a fresh data dir before every matrix cell")
    a = ap.parse_args()

    build_worker(a.zig)
    port = a.external_port or a.port
    server = None
    if not a.external_port:
        server = Server(a.server_bin, port, a.workers)
        if not server.wait_ready():
            print("server did not become ready", file=sys.stderr)
            server.stop()
            return 1
    try:
        pr = probe(port)
        print("probe:", json.dumps(pr, indent=1), flush=True)
        protos = []
        for p in a.protos.split(","):
            if p in ("v2", "raw2") and not pr["v2"]:
                print(f"{p}: UNSUPPORTED by this server build (probe evidence above)")
                protos.append((p, False))
            elif p in ("v1", "raw1") and not pr["v1"]:
                print(f"{p}: UNSUPPORTED (no v1)")
                protos.append((p, False))
            else:
                protos.append((p, True))
        report = {
            "label": a.label, "mode": a.mode, "probe": pr,
            "fd_limit_per_proc": FD_LIMIT or 4096,
            "sudo_prlimit": SUDO_OK, "cpus": os.cpu_count(),
            "mem_available_mb_start": round(mem_available_mb()),
            "server_bin": None if a.external_port else a.server_bin,
            "external_port": a.external_port or None,
            "cells": [], "ramp": [],
        }
        def save():
            if a.out:
                with open(a.out, "w") as f:
                    json.dump(report, f, indent=1)
        save()
        matrix = MATRIX
        if a.cells:
            wanted = [w.strip() for w in a.cells.split(",") if w.strip()]
            matrix = [c for c in MATRIX if any(c[4].startswith(w) for w in wanted)]
        if a.matrix_conns:
            matrix = [(w, min(c, a.matrix_conns) if w not in ("seq", "pubsub") else c,
                       pl, vs, lb) for (w, c, pl, vs, lb) in matrix]
        def fresh_server():
            nonlocal server
            if a.fresh_server_per_cell and server is not None:
                server.stop()
                server = Server(a.server_bin, port, a.workers)
                server.wait_ready()
        if a.mode == "matrix":
            for workload, conns, pipeline, vsize, label in matrix:
                print(f"\n== {label} ==", flush=True)
                for rep in range(a.reps):
                    order = protos[rep % len(protos):] + protos[:rep % len(protos)]
                    for proto, supported in order:
                        if not supported:
                            continue
                        if vsize > 4096 and proto in ("v1", "raw1"):
                            print(f"{proto}: unsupported, v1 value cap 4096B")
                            continue
                        fresh_server()
                        c = run_cell(port, server, proto, workload, conns,
                                     pipeline, a.duration_ms, value_size=vsize)
                        c["label"] = label
                        c["rep"] = rep
                        report["cells"].append(c)
                        print(f"rep{rep} " + fmt_cell(c), flush=True)
                        save()
                        time.sleep(0.3)
        if a.mode in ("ramp", "all"):
            for level in [int(x) for x in a.levels.split(",")]:
                for proto, supported in protos:
                    if not supported:
                        continue
                    avail = mem_available_mb()
                    if avail < 200:
                        print(f"ramp {level} {proto}: SKIPPED, only "
                              f"{avail:.0f} MB available (OOM guard)")
                        report["ramp"].append({
                            "proto": proto, "level": level,
                            "skipped": f"mem available {avail:.0f} MB < 200 MB guard"})
                        continue
                    print(f"\n== ramp {level} conns {proto} "
                          f"(mem avail {avail:.0f} MB) ==", flush=True)
                    c = run_cell(port, server, proto, "ramp", level, 1,
                                 a.ramp_duration_ms, warmup_ms=1000,
                                 idle_ms=a.idle_ms)
                    c["level"] = level
                    report["ramp"].append(c)
                    print(fmt_cell(c) +
                          f", idle held {c['idle_held']}, "
                          f"client procs {c['client_procs']} x "
                          f"{c['conns_per_proc']} conns", flush=True)
                    save()
                    time.sleep(1)
        if a.mode == "all":
            # Matrix after ramp: the 50k-200k proof is the headline;
            # a budget timeout must never eat it for matrix cells.
            for workload, conns, pipeline, vsize, label in matrix:
                print(f"\n== {label} ==", flush=True)
                for rep in range(a.reps):
                    order = protos[rep % len(protos):] + protos[:rep % len(protos)]
                    for proto, supported in order:
                        if not supported:
                            continue
                        if vsize > 4096 and proto in ("v1", "raw1"):
                            print(f"{proto}: unsupported, v1 value cap 4096B")
                            continue
                        fresh_server()
                        c = run_cell(port, server, proto, workload, conns,
                                     pipeline, a.duration_ms, value_size=vsize)
                        c["label"] = label
                        c["rep"] = rep
                        report["cells"].append(c)
                        print(f"rep{rep} " + fmt_cell(c), flush=True)
                        save()
                        time.sleep(0.3)
        # Median summary (normal text, no tables)
        print("\n=== SUMMARY (median of reps, same run only) ===")
        labels = []
        for c in report["cells"]:
            if c["label"] not in labels:
                labels.append(c["label"])
        for label in labels:
            print(f"\n{label}:")
            for proto, supported in protos:
                cells = [c for c in report["cells"]
                         if c["label"] == label and c["proto"] == proto]
                if cells:
                    print("  " + fmt_cell(median_cell(cells)))
                elif not supported:
                    print(f"  {proto}: unsupported by this server build")
        if report["ramp"]:
            print("\nConnection ramp (idle hold then active pipeline1 mixed):")
            for c in report["ramp"]:
                if "skipped" in c:
                    print(f"  {c['level']} {c['proto']}: skipped, {c['skipped']}")
                else:
                    print(f"  {c['level']} " + fmt_cell(c) +
                          f", idle held {c['idle_held']}, client procs "
                          f"{c['client_procs']} x {c['conns_per_proc']}")
        report["mem_available_mb_end"] = round(mem_available_mb())
        if a.out:
            with open(a.out, "w") as f:
                json.dump(report, f, indent=1)
            print(f"\nwrote {a.out}")
        return 0
    finally:
        if server:
            server.stop()


if __name__ == "__main__":
    sys.exit(main())
