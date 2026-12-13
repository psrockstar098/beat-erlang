#!/usr/bin/env python3
"""Go SDK vs raw Go connection ramp, sharded past RLIMIT_NOFILE.

One client (and one server) process holds at most RLIMIT_NOFILE
connections. Where the limit is high (CI/bigger host: raise
`ulimit -n` first) this runs the honest shape: ONE server process,
ONE client process per side. Where it is low (dev VM: hard 4096,
unraisable) it shards: N client processes + N server processes on
one port via SO_REUSEPORT, barrier-synchronized, histograms merged.
Sharded mode measures client scaling at the connection count; it is
NOT a single-server result (each server shard has its own store;
seed lands on one shard, GET-hit is a miss elsewhere — same reply
shape, both sides identical). Output names the mode every level.

Ops/level: --ops-per-level target, 20/conn floor (50k = 1M ops).
Median of reps, alternating side order: held, errors, ops/s,
p50/p99 (merged log2-us histogram), client/server CPU% (100%=1
core), client RSS MB, B/conn, allocs/op (B/op), SDK fast-path live.

  python3 ramp.py --bench-bin ./bench-bin \
      --server-bin ../../zig/zig-out/bin/beat-zig --port 18101
  ulimit -n 262144   # CI: single server + single client to 50k+
  python3 ramp.py --bench-bin ./bench-bin \
      --server-bin ../../zig/zig-out/bin/beat-zig --port 18101 \
      --levels 100,500,1000,2000,3000,5000,10000,20000,30000,50000
"""
import argparse, json, math, os, resource, socket, statistics
import subprocess, sys, time


def proc_cpu_sec(pid):
    try:
        s = open(f"/proc/{pid}/stat").read()
        f = s[s.rindex(")") + 1:].split()
        return (int(f[11]) + int(f[12])) * 0.01  # USER_HZ=100
    except Exception:
        return 0.0


def bucket_pct_us(buckets, q):
    total = sum(buckets)
    if not total:
        return 0
    acc = 0
    for i, n in enumerate(buckets):
        acc += n
        if acc >= q * total:
            return 1 << (i + 1)  # bucket upper bound, us
    return 1 << len(buckets)


def fmt_dur(us):
    if us >= 1_000_000:
        return f"{us/1e6:.2f}s"
    if us >= 1000:
        return f"{us/1000:.1f}ms"
    return f"{us}us"


class Servers:
    """N beat-zig processes on one port (SO_REUSEPORT when N>1)."""

    def __init__(self, binary, port, count, workdir, workers):
        self.procs, self.port = [], port
        for i in range(count):
            data = os.path.join(workdir, f"server-data-{i}")
            os.makedirs(data, exist_ok=True)
            log = open(os.path.join(workdir, f"server-{i}.log"), "wb")
            cmd = [binary, "--port", str(port), "--data-dir", data, "--no-wal"]
            if workers:
                cmd += ["--workers", str(workers)]
            self.procs.append(subprocess.Popen(
                cmd, stdout=log, stderr=subprocess.STDOUT))
        try:
            self._wait()
        except Exception:
            self.stop()
            raise
        with socket.create_connection(("127.0.0.1", port), timeout=5) as s:
            f = s.makefile("rb")
            for cmd in (b"SET benchkey benchvalue\n",
                        b"ADDSET benchset member1\n"):
                s.sendall(cmd)
                f.readline()

    def _wait(self):
        deadline = time.time() + 60
        while time.time() < deadline:
            if any(p.poll() is not None for p in self.procs):
                raise RuntimeError("server exited early")
            try:
                with socket.create_connection(("127.0.0.1", self.port),
                                              timeout=2) as s:
                    s.sendall(b"PING\n")
                    if b"PONG" in s.recv(64):
                        return
            except OSError:
                time.sleep(0.2)
        raise RuntimeError("server did not start listening")

    def cpu_sec(self):
        return sum(proc_cpu_sec(p.pid) for p in self.procs)

    def stop(self):
        for p in self.procs:
            p.terminate()
        for p in self.procs:
            try:
                p.wait(timeout=10)
            except subprocess.TimeoutExpired:
                p.kill()


def run_side(args, side, level, servers, tag):
    nshards = math.ceil(level / args.shard_conns)
    ops_per_conn = max(20, args.ops_per_level // level)
    addrs = ",".join(f"127.0.0.{i+1}:{args.port}" for i in range(args.dst_ips))
    env = dict(os.environ)
    for kv in args.sdk_env:
        k, _, v = kv.partition("=")
        if side == "sdk":
            env[k] = v
        else:
            env.pop(k, None)
    procs, ready = [], []
    go_file = os.path.join(args.workdir, f"go-{tag}")
    for i in range(nshards):
        conns = min(args.shard_conns, level - i * args.shard_conns)
        r = os.path.join(args.workdir, f"ready-{tag}-{i}")
        ready.append(r)
        procs.append(subprocess.Popen(
            [args.bench_bin, "-ramp-one", "-side", side, "-conns", str(conns),
             "-ops-per-conn", str(ops_per_conn), "-addrs", addrs,
             "-ready-file", r, "-go-file", go_file],
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, env=env))
    deadline = time.time() + args.timeout
    while not all(os.path.exists(r) for r in ready):
        if time.time() > deadline or any(p.poll() is not None for p in procs):
            for p in procs:
                p.kill()
            raise RuntimeError(f"{side} {level}: shards not ready")
        time.sleep(0.05)
    srv0 = servers.cpu_sec() if servers else 0.0
    open(go_file, "w").write("go")
    reports = []
    for p in procs:
        try:
            out, err = p.communicate(timeout=args.timeout)
        except subprocess.TimeoutExpired:
            p.kill()
            raise RuntimeError(f"{side} {level}: shard timeout")
        if p.returncode != 0:
            raise RuntimeError(f"{side} {level}: rc={p.returncode} {err[-500:]}")
        reports.append(json.loads(out.strip().splitlines()[-1]))
    srv_cpu = (servers.cpu_sec() - srv0) if servers else 0.0
    elapsed = max(r["elapsed_sec"] for r in reports)
    ops = sum(r["ops"] for r in reports)
    held = sum(r["held"] for r in reports)
    buckets = [0] * len(reports[0]["lat_buckets"])
    for r in reports:
        for i, n in enumerate(r["lat_buckets"]):
            buckets[i] += n
    wavg = lambda k, w: (sum(r[k] * r[w] for r in reports) / sum(r[w] for r in reports)) if sum(r[w] for r in reports) else 0
    return {
        "level": level, "side": side, "shards": nshards, "held": held,
        "errors": sum(r["conn_errs"] + r["op_errs"] for r in reports),
        "ops": ops, "elapsed_sec": elapsed,
        "ops_per_sec": ops / elapsed if elapsed else 0,
        "p50_us": bucket_pct_us(buckets, 0.50),
        "p99_us": bucket_pct_us(buckets, 0.99),
        "client_cpu_pct": 100 * sum(r["client_cpu_sec"] for r in reports) / elapsed if elapsed else 0,
        "server_cpu_pct": 100 * srv_cpu / elapsed if elapsed else 0,
        "rss_mb": sum(r["rss_mb"] for r in reports),
        "bytes_per_conn": wavg("bytes_per_conn", "held"),
        "allocs_op": wavg("allocs_op", "ops"), "bytes_op": wavg("bytes_op", "ops"),
        "fast_path_live": sum(r["fast_path_live"] for r in reports),
    }


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--bench-bin", required=True)
    ap.add_argument("--server-bin", default="",
                    help="beat-zig binary; empty = server already running")
    ap.add_argument("--port", type=int, default=18101)
    ap.add_argument("--levels",
                    default="100,500,1000,2000,3000,5000,10000,20000,30000,50000")
    ap.add_argument("--reps", type=int, default=3)
    ap.add_argument("--ops-per-level", type=int, default=60000)
    ap.add_argument("--sides", default="raw,sdk")
    ap.add_argument("--sdk-env", action="append", default=[],
                    help="KEY=VAL for SDK shards only (repeatable)")
    ap.add_argument("--shard-conns", type=int, default=0,
                    help="max conns/process (0=auto from RLIMIT_NOFILE)")
    ap.add_argument("--dst-ips", type=int, default=8)
    ap.add_argument("--workdir", default="ramp-work")
    ap.add_argument("--timeout", type=int, default=900)
    ap.add_argument("--out", default="")
    args = ap.parse_args()

    soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    try:
        resource.setrlimit(resource.RLIMIT_NOFILE, (hard, hard))
        soft = hard
    except (ValueError, OSError):
        pass
    if args.shard_conns <= 0:
        args.shard_conns = max(500, min(3000, soft - 600)) if soft < 20000 else 10**9
    levels = [int(x) for x in args.levels.split(",")]
    sides = args.sides.split(",")
    os.makedirs(args.workdir, exist_ok=True)
    load = os.getloadavg()
    print(f"# ramp levels={levels} reps={args.reps} sides={sides} "
          f"ops/level>={args.ops_per_level} (min 20/conn)")
    print(f"# RLIMIT_NOFILE soft={soft} hard={hard} shard_conns="
          f"{'unlimited' if args.shard_conns > 10**8 else args.shard_conns} "
          f"cpus={os.cpu_count()} loadavg={load[0]:.1f}/{load[1]:.1f}/{load[2]:.1f}")
    if args.sdk_env:
        print(f"# sdk env: {args.sdk_env}")
    print("\n| Conns | Side | Mode | Held | Errors | Ops/s | p50 | p99 | "
          "Client CPU% | Server CPU% | Client RSS MB | B/conn | "
          "Allocs/op (B/op) | Fast live |")
    print("|---:|---|---|---:|---:|---:|---|---|---:|---:|---:|---:|---|---:|")

    results = []
    for level in levels:
        nshards = math.ceil(level / args.shard_conns)
        servers = None
        if args.server_bin:
            # SO_REUSEPORT only when workers>1: sharded server
            # processes need >=2 workers to share the port.
            servers = Servers(args.server_bin, args.port, nshards,
                              args.workdir, 0 if nshards == 1 else 2)
        mode = "single" if nshards == 1 else f"sharded x{nshards}"
        try:
            per_side = {s: [] for s in sides}
            for rep in range(args.reps):
                order = sides if rep % 2 == 0 else list(reversed(sides))
                for side in order:
                    r = run_side(args, side, level, servers,
                                 f"{level}-{side}-{rep}")
                    per_side[side].append(r)
                    print(f"# {level} {side} rep{rep}: held={r['held']} "
                          f"errors={r['errors']} ops/s={r['ops_per_sec']:.0f} "
                          f"p50={fmt_dur(r['p50_us'])} p99={fmt_dur(r['p99_us'])} "
                          f"load={os.getloadavg()[0]:.1f}", file=sys.stderr)
                    time.sleep(0.5)
            for side in sides:
                rs = per_side[side]
                row = {k: statistics.median([r[k] for r in rs])
                       for k in rs[0] if isinstance(rs[0][k], (int, float))}
                row.update(level=level, side=side, mode=mode)
                results.append(row)
                print(f"| {level} | {side} | {mode} | {row['held']:.0f} | "
                      f"{row['errors']:.0f} | {row['ops_per_sec']:.0f} | "
                      f"{fmt_dur(row['p50_us'])} | {fmt_dur(row['p99_us'])} | "
                      f"{row['client_cpu_pct']:.0f} | {row['server_cpu_pct']:.0f} | "
                      f"{row['rss_mb']:.1f} | {row['bytes_per_conn']:.0f} | "
                      f"{row['allocs_op']:.2f} ({row['bytes_op']:.0f}) | "
                      f"{row['fast_path_live']:.0f} |", flush=True)
        finally:
            if servers:
                servers.stop()
            time.sleep(0.5)
    print(f"\n# loadavg end: {os.getloadavg()}")
    if args.out:
        json.dump(results, open(args.out, "w"), indent=1)


if __name__ == "__main__":
    main()
