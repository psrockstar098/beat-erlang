#!/usr/bin/env python3
"""Benchmark harness for the beat-erlang repo.

Measures one implementation (zig | erlang | dryrun) of the distributed
key-value/echo TCP service, with real numbers only. Stdlib only (asyncio).

Modes:
  load (default): N concurrent connections, mixed/ping workload for S seconds.
  --ramp A,B,C: cumulatively open and hold A, then B, then C connections,
                measuring each level and reporting the connection ceiling.
  --kill-test:   write a key, SIGKILL the server, restart it, measure
                 time-to-first-PING and whether the key survived.
  --failover:    start two nodes of the same impl (ports P and P+1, --peers
                 pointing at each other), write a key to node A, SIGKILL A,
                 measure time until node B serves the key.

Usage:
  python3 bench/run.py --impl zig --connections 1000 --duration 10 \
      --port 5555 --data-dir /tmp/bench-zig
  python3 bench/run.py --impl zig --ramp 1000,5000,10000,25000,50000 \
      --duration 5 --port 5555 --data-dir /tmp/bench-zig
  python3 bench/run.py --impl erlang --kill-test --port 5556 --data-dir /tmp/bench-erl
  python3 bench/run.py --impl zig --failover --port 5555 --data-dir /tmp/bench-zig

Output: one JSON object on stdout (also written to --out if given).
Exit codes: 0 ok, 2 impl not built/available (no fake results), 1 harness error.
"""
import argparse
import asyncio
import json
import os
import shlex
import signal
import socket
import statistics
import sys
import time

from ramp import (MAX_CONNECTIONS, RampClient, ephemeral_port_range,
                  parse_ramp, raise_fd_limit, validate_connection_count)

HERE = os.path.dirname(os.path.abspath(__file__))
CONFIG_PATH = os.path.join(HERE, "config.json")


def load_config():
    with open(CONFIG_PATH) as f:
        return json.load(f)


ROOT = os.path.dirname(HERE)


def expand(path):
    expanded = os.path.expanduser(os.path.expandvars(path))
    if not os.path.isabs(expanded):
        expanded = os.path.join(ROOT, expanded)
    return expanded


def read_rss_mb(pid):
    """Peak RSS (VmHWM) of a live process, MB. Returns None if unreadable."""
    try:
        with open(f"/proc/{pid}/status") as f:
            for line in f:
                if line.startswith("VmHWM:"):
                    return int(line.split()[1]) / 1024.0
    except (OSError, ValueError, IndexError):
        pass
    return None


def read_current_rss_mb(pid):
    """Current RSS (VmRSS) of a live process, MB."""
    try:
        with open(f"/proc/{pid}/status") as f:
            for line in f:
                if line.startswith("VmRSS:"):
                    return int(line.split()[1]) / 1024.0
    except (OSError, ValueError, IndexError):
        pass
    return None


class Server:
    """One server subprocess, started from config.json."""

    def __init__(self, config, impl, port, data_dir, peers=None,
                 workers=None):
        self.impl = impl
        self.port = port
        self.data_dir = data_dir
        self.peers = peers
        entry = config[impl]
        # Split the raw template first, then expand each token (paths with
        # spaces would break if we expanded before splitting).
        raw = entry["command"].format(port=port, data_dir=data_dir, root=ROOT)
        if peers:
            raw += f" --peers {peers}"
        if workers is not None and impl == "zig":
            raw += f" --workers {workers}"
        self.argv = [expand(tok) if "/" in tok else tok
                     for tok in shlex.split(raw)]
        self.proc = None
        self.max_rss_mb = None
        self._reader_task = None
        self._ready = asyncio.Event()
        self._stdout_lines = []

    async def start(self, timeout=30):
        os.makedirs(self.data_dir, exist_ok=True)
        self.proc = await asyncio.create_subprocess_exec(
            *self.argv,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.STDOUT)
        self._reader_task = asyncio.create_task(self._drain_stdout())
        # Wait for the ready line, but fail FAST (with full stdout) if
        # the server exits early — e.g. a bind failure makes the Erlang
        # node halt(1) within ~2s, and waiting the full 30s timeout
        # for a dead process hides the real error.
        loop = asyncio.get_running_loop()
        deadline = loop.time() + timeout
        while True:
            try:
                await asyncio.wait_for(self._ready.wait(), timeout=0.2)
                break
            except asyncio.TimeoutError:
                pass
            if self.proc.returncode is not None:
                code = self.proc.returncode
                await self.stop()
                raise RuntimeError(
                    f"server exited early with code {code}; "
                    f"stdout: " + " | ".join(self._stdout_lines))
            if loop.time() >= deadline:
                await self.stop()
                raise RuntimeError(
                    f"server did not print 'listening on 0.0.0.0:{self.port}' "
                    f"within {timeout}s; stdout so far: "
                    + " | ".join(self._stdout_lines[-20:]))
        if self.proc.returncode is not None:
            raise RuntimeError(f"server exited early with code {self.proc.returncode}")

    async def _drain_stdout(self):
        expect = f"listening on 0.0.0.0:{self.port}"
        try:
            while True:
                line = await self.proc.stdout.readline()
                if not line:
                    break
                text = line.decode(errors="replace").rstrip()
                self._stdout_lines.append(text)
                if expect in text:
                    self._ready.set()
        except asyncio.CancelledError:
            pass

    def current_rss_mb(self):
        if self.proc and self.proc.returncode is None:
            rss = read_current_rss_mb(self.proc.pid)
            return round(rss, 1) if rss is not None else None
        return None

    def alive(self):
        return self.proc is not None and self.proc.returncode is None

    def poll_rss(self):
        if self.proc and self.proc.returncode is None:
            rss = read_rss_mb(self.proc.pid)
            if rss is not None and (self.max_rss_mb is None or rss > self.max_rss_mb):
                self.max_rss_mb = rss

    async def kill(self):
        """SIGKILL. Returns immediately; caller restarts via start()."""
        if self.proc and self.proc.returncode is None:
            self.proc.send_signal(signal.SIGKILL)
            await self.proc.wait()
        if self._reader_task:
            self._reader_task.cancel()
        self.proc = None

    async def stop(self):
        if self.proc and self.proc.returncode is None:
            self.proc.terminate()
            try:
                await asyncio.wait_for(self.proc.wait(), timeout=5)
            except asyncio.TimeoutError:
                self.proc.kill()
                await self.proc.wait()
        if self._reader_task:
            self._reader_task.cancel()
        self.proc = None


async def connect_nodelay(port, timeout=5.0):
    """Open a connection with TCP_NODELAY: without it, Nagle + delayed ACK
    adds up to ~40 ms of pure measurement noise on localhost round trips."""
    reader, writer = await asyncio.wait_for(
        asyncio.open_connection("127.0.0.1", port), timeout=timeout)
    sock = writer.get_extra_info("socket")
    if sock is not None:
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    return reader, writer


async def one_cmd(port, cmd, timeout=5.0):
    """Send one command, return (reply_or_None, latency_ms_or_None)."""
    t0 = time.monotonic()
    try:
        reader, writer = await connect_nodelay(port, timeout)
    except (OSError, asyncio.TimeoutError):
        return None, None
    try:
        writer.write((cmd + "\n").encode())
        await writer.drain()
        line = await asyncio.wait_for(reader.readline(), timeout=timeout)
        if not line:
            return None, None
        return line.decode(errors="replace").strip(), (time.monotonic() - t0) * 1000
    except (OSError, asyncio.TimeoutError):
        return None, None
    finally:
        try:
            writer.close()
        except Exception:
            pass


# ---------------------------------------------------------------- load test

def workload_commands(worker_id, step, workload):
    """Deterministic per-worker command sequence (no randomness)."""
    key = f"k{worker_id}:{step % 50}"
    if workload == "ping":
        return ["PING"]
    # mixed: PING / SET / GET / INCR / ADDSET / HASSET in rotation
    seq = [
        "PING",
        f"SET {key} v{step}",
        f"GET {key}",
        f"INCR cnt{worker_id}",
        f"ADDSET s{worker_id} m{step % 10}",
        f"HASSET s{worker_id} m{step % 10}",
        f"GET {key}",
        "PING",
    ]
    return [seq[step % len(seq)]]


async def worker(worker_id, port, deadline, workload, stats, lock):
    connected = False
    reader = writer = None
    step = 0
    try:
        while time.monotonic() < deadline:
            if writer is None:
                try:
                    reader, writer = await connect_nodelay(port)
                    async with lock:
                        stats["connected_now"] += 1
                        stats["connected_peak"] = max(
                            stats["connected_peak"], stats["connected_now"])
                    connected = True
                except OSError:
                    async with lock:
                        stats["errors"] += 1
                    await asyncio.sleep(0.05)
                    continue
            cmds = workload_commands(worker_id, step, workload)
            step += 1
            ok = True
            for cmd in cmds:
                t0 = time.monotonic()
                try:
                    writer.write((cmd + "\n").encode())
                    await writer.drain()
                    line = await asyncio.wait_for(reader.readline(), timeout=5)
                    if not line:
                        raise ConnectionResetError("server closed connection")
                    reply = line.decode(errors="replace").strip()
                    if reply.startswith("-ERR"):
                        raise ValueError(f"server error: {reply}")
                except (OSError, asyncio.TimeoutError, ConnectionResetError,
                        ValueError):
                    ok = False
                    break
                async with lock:
                    stats["latencies"].append((time.monotonic() - t0) * 1000)
                    stats["ops_total"] += 1
            if not ok:
                async with lock:
                    stats["errors"] += 1
                try:
                    writer.close()
                except Exception:
                    pass
                writer = None
                async with lock:
                    stats["connected_now"] -= 1
                await asyncio.sleep(0.02)
    finally:
        if writer is not None:
            try:
                writer.close()
            except Exception:
                pass
            async with lock:
                stats["connected_now"] -= 1
    return connected


async def run_load(server, connections, duration, workload):
    stats = {"ops_total": 0, "errors": 0, "latencies": [],
             "connected_now": 0, "connected_peak": 0}
    lock = asyncio.Lock()
    deadline = time.monotonic() + duration

    async def rss_watcher():
        while time.monotonic() < deadline:
            server.poll_rss()
            await asyncio.sleep(0.25)

    watcher = asyncio.create_task(rss_watcher())
    t0 = time.monotonic()
    tasks = [asyncio.create_task(
        worker(i, server.port, deadline, workload, stats, lock))
        for i in range(connections)]
    await asyncio.gather(*tasks)
    elapsed = time.monotonic() - t0
    watcher.cancel()
    server.poll_rss()

    lat = sorted(stats["latencies"])
    n = len(lat)

    def pct(p):
        if not lat:
            return None
        return round(lat[min(n - 1, int(p * (n - 1)))], 3)

    return {
        "connections_requested": connections,
        "connections_held": stats["connected_peak"],
        "ops_total": stats["ops_total"],
        "ops_sec": round(stats["ops_total"] / elapsed, 1) if elapsed else 0,
        "p50_ms": pct(0.50),
        "p99_ms": pct(0.99),
        "max_ms": round(lat[-1], 3) if lat else None,
        "mean_ms": round(statistics.fmean(lat), 3) if lat else None,
        "errors": stats["errors"],
        "server_max_rss_mb": (round(server.max_rss_mb, 1)
                              if server.max_rss_mb is not None else None),
        "duration_s": round(elapsed, 3),
    }



# ---------------------------------------------------------- connection ramp

def _limiting_factor(connect_errors, measure_errors, server_alive):
    sides = {"client": 0, "server": 0, "ambiguous": 0}
    for errors in (connect_errors, measure_errors):
        for side, count in errors.get("by_side", {}).items():
            sides[side] = sides.get(side, 0) + count
    if not server_alive or sides["server"] > sides["client"]:
        return "server"
    if sides["client"] > 0 and sides["client"] >= sides["server"]:
        return "client"
    if sides["ambiguous"] > 0:
        return "ambiguous"
    return "none"


def run_ramp(server, levels, duration, workload, fd_limit):
    """Cumulative ramp. Runs in a worker thread from amain()."""
    client = RampClient(server.port, workload, workload_commands)
    level_results = []
    highest_full_level = 0
    max_held = 0
    ceiling = None
    try:
        for target in levels:
            server.max_rss_mb = None
            server.poll_rss()
            rss_before = server.current_rss_mb()
            connect = client.connect_to(
                target, server.alive, poll_rss=server.poll_rss)
            max_held = max(max_held, connect["held_after_connect"])
            if client.held and server.alive():
                measure = client.measure(
                    duration, server.alive, poll_rss=server.poll_rss)
            else:
                measure = {
                    "held_before_measure": client.held,
                    "held_after_measure": client.held,
                    "ops_total": 0, "ops_sec": 0, "p50_ms": None,
                    "p99_ms": None, "max_ms": None, "mean_ms": None,
                    "latency_sample_size": 0,
                    "errors": {"total": 0,
                               "by_side": {"client": 0, "server": 0,
                                           "ambiguous": 0},
                               "by_category": {}},
                    "in_flight_at_end": 0, "duration_s": 0,
                }
            server.poll_rss()
            full = (connect["held_after_connect"] >= target
                    and server.alive())
            if full:
                highest_full_level = target
            limiting = _limiting_factor(
                connect["connect_errors"], measure["errors"], server.alive())
            level = {
                "target_connections": target,
                **connect,
                **measure,
                "connections_held": connect["held_after_connect"],
                "server_rss_before_mb": rss_before,
                "server_rss_after_mb": server.current_rss_mb(),
                "server_max_rss_mb": (
                    round(server.max_rss_mb, 1)
                    if server.max_rss_mb is not None else None),
                "server_alive_after_level": server.alive(),
                "level_fully_held": full,
                "limiting_factor": limiting,
            }
            level_results.append(level)
            if not full:
                ceiling = {
                    "failed_target": target,
                    "highest_fully_held_level": highest_full_level,
                    "max_connections_held": max_held,
                    "limiting_factor": limiting,
                    "interpretation": (
                        "client limit reached; this does not prove the "
                        "server ceiling" if limiting == "client" else
                        "server-side failure at this target"
                        if limiting == "server" else
                        "failure side is ambiguous from the observed errors"),
                }
                break
    finally:
        client.close()

    if ceiling is None:
        ceiling = {
            "failed_target": None,
            "highest_fully_held_level": highest_full_level,
            "max_connections_held": max_held,
            "limiting_factor": "none",
            "interpretation": (
                "every requested level was fully held; the ceiling is "
                "above the largest requested level, not measured"),
        }
    return {
        "levels": level_results,
        "ceiling": ceiling,
        "client_fd_limit": fd_limit,
        "client_ephemeral_port_range": ephemeral_port_range(),
        "client_note": (
            "One load-generator process/source IP to one destination "
            "IP:port is bounded by its fd limit and ephemeral ports. "
            "A client-limited level must not be reported as a server "
            "ceiling."),
    }


# ------------------------------------------------------------- kill test

async def run_kill_test(config, impl, port, data_dir):
    server = Server(config, impl, port, data_dir)
    try:
        await server.start()
        key, value = "bench-kill-key", "survive-me"
        reply, _ = await one_cmd(port, f"SET {key} {value}")
        if reply != "+OK":
            return {"mode": "kill-test", "impl": impl, "ok": False,
                    "error": f"SET before kill failed, reply={reply!r}"}
        await server.kill()
        t0 = time.monotonic()
        await server.start()
        first_ping_ms = None
        for _ in range(100):  # up to ~10s of 100ms polls
            reply, lat = await one_cmd(port, "PING")
            if reply == "+PONG":
                first_ping_ms = round((time.monotonic() - t0) * 1000, 1)
                break
            await asyncio.sleep(0.1)
        got, _ = await one_cmd(port, f"GET {key}")
        survived = (got == f"${value}")
        return {"mode": "kill-test", "impl": impl,
                "recovery_ms": first_ping_ms,
                "time_to_first_ping_ms": first_ping_ms,
                "data_survived": survived,
                "get_after_restart": got}
    finally:
        # Never orphan the server: a start() timeout used to leave the
        # beam running and holding the port, which cascaded into the
        # next runs (seen 2026-12-11: three consecutive 30s timeouts).
        await server.stop()


# ------------------------------------------------------------- failover

async def run_failover(config, impl, port, data_dir):
    port_a, port_b = port, port + 1
    dir_a = os.path.join(data_dir, "node-a")
    dir_b = os.path.join(data_dir, "node-b")
    node_a = Server(config, impl, port_a, dir_a,
                    peers=f"127.0.0.1:{port_b}")
    node_b = Server(config, impl, port_b, dir_b,
                    peers=f"127.0.0.1:{port_a}")
    try:
        await node_a.start()
        await node_b.start()
        key, value = "bench-failover-key", "replicated"
        reply, _ = await one_cmd(port_a, f"SET {key} {value}")
        if reply != "+OK":
            return {"mode": "failover", "impl": impl, "ok": False,
                    "error": f"SET on node A failed, reply={reply!r}"}
        await node_a.kill()
        t0 = time.monotonic()
        visible = False
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            got, _ = await one_cmd(port_b, f"GET {key}")
            if got == f"${value}":
                visible = True
                break
            await asyncio.sleep(0.1)
        failover_ms = round((time.monotonic() - t0) * 1000, 1)
        return {"mode": "failover", "impl": impl,
                "failover_ms": failover_ms if visible else None,
                "key_visible_on_b": visible}
    finally:
        await node_a.stop()
        await node_b.stop()


# ------------------------------------------------------------------- main

async def amain():
    ap = argparse.ArgumentParser(description="beat-erlang benchmark harness")
    ap.add_argument("--impl", required=True, choices=["zig", "erlang", "dryrun"])
    ap.add_argument("--connections", type=validate_connection_count,
                    default=1000,
                    help=f"1..{MAX_CONNECTIONS}; large values need real "
                         "hardware and multiple client IPs")
    ap.add_argument("--duration", type=float, default=10,
                    help="seconds per load run or per ramp level")
    ap.add_argument("--ramp", type=parse_ramp, default=None,
                    metavar="A,B,C",
                    help="cumulative connection levels, e.g. "
                         "1000,5000,10000,25000,50000")
    ap.add_argument("--port", type=int, default=None)
    ap.add_argument("--data-dir", required=True)
    ap.add_argument("--workload", default="mixed", choices=["ping", "mixed"])
    ap.add_argument("--kill-test", action="store_true")
    ap.add_argument("--failover", action="store_true")
    ap.add_argument("--out", default=None, help="write JSON result here too")
    ap.add_argument("--workers", default=None,
                    help="zig only: --workers value (1 = single-core, "
                         "N = N reactors, auto/0 = CPU count)")
    args = ap.parse_args()

    fd_limit = raise_fd_limit()
    config = load_config()
    defaults = config["defaults"]
    port = args.port if args.port is not None else defaults[
        "zig_port" if args.impl == "zig" else "erlang_port"]

    entry = config[args.impl]
    if not os.path.exists(expand(entry["binary"])):
        print(f"{entry['missing_message']}: {expand(entry['binary'])} "
              f"does not exist; skipping, no results fabricated.",
              file=sys.stderr)
        result = {"impl": args.impl, "skipped": True,
                  "reason": entry["missing_message"]}
        print(json.dumps(result, indent=2))
        return 2

    try:
        if args.kill_test:
            result = await run_kill_test(config, args.impl, port, args.data_dir)
        elif args.failover:
            result = await run_failover(config, args.impl, port, args.data_dir)
        else:
            server = Server(config, args.impl, port, args.data_dir,
                            workers=args.workers)
            await server.start(timeout=defaults["ready_timeout_s"])
            try:
                if args.ramp:
                    # Selector ramp runs in a thread so this event loop
                    # keeps draining server stdout while it measures.
                    result = await asyncio.to_thread(
                        run_ramp, server, args.ramp, args.duration,
                        args.workload, fd_limit)
                    result = {"mode": "ramp", "impl": args.impl,
                              "workload": args.workload,
                              "requested_levels": args.ramp,
                              "duration_per_level_s": args.duration,
                              **result}
                else:
                    result = await run_load(server, args.connections,
                                            args.duration, args.workload)
                    result = {"mode": "load", "impl": args.impl,
                              "workload": args.workload,
                              "client_fd_limit": fd_limit,
                              "client_ephemeral_port_range":
                                  ephemeral_port_range(),
                              **result}
            finally:
                await server.stop()
    except RuntimeError as e:
        print(f"harness error: {e}", file=sys.stderr)
        return 1

    result["port"] = port
    if args.impl == "zig":
        result["workers"] = args.workers or "auto (server default)"
    print(json.dumps(result, indent=2))
    if args.out:
        os.makedirs(os.path.dirname(os.path.abspath(args.out)), exist_ok=True)
        with open(args.out, "w") as f:
            json.dump(result, f, indent=2)
    return 0


if __name__ == "__main__":
    sys.exit(asyncio.run(amain()))
