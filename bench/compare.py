#!/usr/bin/env python3
"""Run run.py for zig single-core, zig multi-core, and erlang
with identical parameters and compare.

  python3 bench/compare.py [--connections N] [--duration S] [--workload W]
  python3 bench/compare.py --ramp 1000,5000,10000,25000,50000 \
      [--duration S] [--workload W]

Ramp mode cumulatively opens and holds each connection level in one
server run, measures every level, and reports where each implementation
stops fully holding the target. Client-side limits (file descriptors,
ephemeral ports) are labelled as client limits, not server ceilings.

Writes bench/results/<YYYYMMDD-HHMMSS>.json and .md, prints the table.
Runs one impl at a time (sequentially) so ports never clash.
An impl that is not built is reported as skipped, never faked.
"""
import argparse
import glob
import json
import os
import shutil
import subprocess
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
sys.path.insert(0, HERE)
from ramp import (MAX_CONNECTIONS, parse_ramp, raise_fd_limit,
                  validate_connection_count)  # noqa: E402


def load_config():
    with open(os.path.join(HERE, "config.json")) as f:
        return json.load(f)


def run_one(impl, connections, duration, workload, port, data_dir,
            ramp=None, workers=None):
    cmd = [sys.executable, os.path.join(HERE, "run.py"),
           "--impl", impl, "--duration", str(duration),
           "--port", str(port), "--data-dir", data_dir,
           "--workload", workload]
    if workers is not None:
        cmd += ["--workers", str(workers)]
    if ramp:
        cmd += ["--ramp", ",".join(str(level) for level in ramp)]
        # Connect batches can take up to 15 s each when a level breaks;
        # allow that plus measurement/drain time for every level.
        timeout = max(300, 120 + len(ramp) * (duration + 120))
    else:
        cmd += ["--connections", str(connections)]
        timeout = 300
    try:
        proc = subprocess.run(cmd, capture_output=True, text=True,
                              timeout=timeout)
    except subprocess.TimeoutExpired as exc:
        return {"impl": impl, "error": f"run.py timed out after {timeout}s",
                "stdout": (exc.stdout or "")[-2000:]
                if isinstance(exc.stdout, str) else "",
                "stderr": (exc.stderr or "")[-2000:]
                if isinstance(exc.stderr, str) else ""}
    try:
        result = json.loads(proc.stdout)
    except ValueError:
        result = {"impl": impl, "error": "run.py produced no JSON",
                  "stdout": proc.stdout[-2000:],
                  "stderr": proc.stderr[-2000:]}
    result["harness_exit_code"] = proc.returncode
    if proc.stderr.strip():
        result["harness_stderr_tail"] = proc.stderr[-2000:]
    return result


def fmt(v, suffix=""):
    return f"{v}{suffix}" if v is not None else "n/a"


def error_total(errors):
    return errors.get("total", 0) if isinstance(errors, dict) else errors


def ramp_lines(results, levels, duration, workload):
    lines = [
        f"Ramp levels: {','.join(str(level) for level in levels)}; "
        f"{duration}s measured per level; workload: {workload}. "
        "Connections are cumulative: connections opened for one level "
        "stay open for the next. Both impls use identical parameters "
        "and run sequentially.",
        "",
    ]
    for impl in results:
        result = results[impl]
        lines.append(f"## {impl}")
        lines.append("")
        if result.get("skipped") or result.get("error"):
            lines.append(
                f"SKIPPED/ERROR — {result.get('reason') or result.get('error')}")
            lines.append("")
            continue
        lines += [
            "| Target | Held | Ops/sec | p50 | p99 | Connect errors | "
            "Measure errors | Server max RSS | Limiting factor |",
            "|---:|---:|---:|---:|---:|---:|---:|---:|---|",
        ]
        for level in result.get("levels", []):
            lines.append(
                f"| {level.get('target_connections')} "
                f"| {level.get('connections_held')} "
                f"| {fmt(level.get('ops_sec'))} "
                f"| {fmt(level.get('p50_ms'), ' ms')} "
                f"| {fmt(level.get('p99_ms'), ' ms')} "
                f"| {error_total(level.get('connect_errors', {}))} "
                f"| {error_total(level.get('errors', {}))} "
                f"| {fmt(level.get('server_max_rss_mb'), ' MB')} "
                f"| {level.get('limiting_factor')} |")
        ceiling = result.get("ceiling", {})
        lines += [
            "",
            f"Ceiling: highest fully held level "
            f"{ceiling.get('highest_fully_held_level')}; max held "
            f"{ceiling.get('max_connections_held')}; failed target "
            f"{ceiling.get('failed_target')}; limiting factor "
            f"{ceiling.get('limiting_factor')}. "
            f"{ceiling.get('interpretation', '')}",
            f"Client fd limit: {result.get('client_fd_limit')}; "
            f"ephemeral ports: {result.get('client_ephemeral_port_range')}.",
            "",
        ]
    lines += [
        "Honest limits: one load-generator process/source IP to one "
        "destination IP:port is bounded by its file-descriptor limit "
        "and ephemeral-port range (about 28k ports with the common "
        "32768-60999 range). A client-limited ramp level does not prove "
        "the server ceiling. A true 500k-1M test needs a large server "
        "host, multiple client IPs or load-generator machines, and "
        "sysctl/fd tuning on both sides.",
    ]
    return lines


def load_lines(results, connections, duration, workload):
    def row(label, key, suffix=""):
        cells = " | ".join(fmt(results[name].get(key), suffix)
                            for name in results)
        return f"| {label} | {cells} |"

    lines = [
        f"Connections: {connections}, duration: {duration}s, "
        f"workload: {workload}. Same parameters for both impls, "
        "run sequentially.",
        "",
        "| Metric | " + " | ".join(results) + " |",
        "|---|" + "---|" * len(results),
        row("Connections requested", "connections_requested"),
        row("Connections held", "connections_held"),
        row("Ops total", "ops_total"),
        row("Ops/sec", "ops_sec"),
        row("p50 latency", "p50_ms", " ms"),
        row("p99 latency", "p99_ms", " ms"),
        row("Max latency", "max_ms", " ms"),
        row("Mean latency", "mean_ms", " ms"),
        row("Errors", "errors"),
        row("Server max RSS", "server_max_rss_mb", " MB"),
        row("Duration", "duration_s", " s"),
        "",
    ]
    for impl in results:
        if results[impl].get("skipped"):
            lines.append(f"- {impl}: SKIPPED — {results[impl].get('reason')}")
        elif results[impl].get("error"):
            lines.append(f"- {impl}: ERROR — {results[impl].get('error')}")
    lines += [
        "",
        "Honest limits: a single client process/source IP cannot open "
        "500k-1M connections to one server IP:port; ephemeral ports and "
        "file descriptors stop it first. Use --ramp to find the ceiling "
        "on the current hardware, and multiple client IPs/machines for "
        "a true 500k-1M run.",
    ]
    return lines


def main():
    ap = argparse.ArgumentParser(description="compare zig vs erlang")
    ap.add_argument("--connections", type=validate_connection_count,
                    default=1000,
                    help=f"1..{MAX_CONNECTIONS}; large values need real "
                         "hardware and multiple client IPs")
    ap.add_argument("--ramp", type=parse_ramp, default=None, metavar="A,B,C",
                    help="cumulative connection levels, e.g. "
                         "1000,5000,10000,25000,50000")
    ap.add_argument("--duration", type=float, default=10,
                    help="seconds per load run or per ramp level")
    ap.add_argument("--workload", default="mixed", choices=["ping", "mixed"])
    args = ap.parse_args()
    if args.duration <= 0:
        ap.error("--duration must be positive")

    # The child harness raises its own limit too; raising here makes the
    # intent explicit and covers any future in-process client work.
    raise_fd_limit()
    config = load_config()
    defaults = config["defaults"]
    stamp = time.strftime("%Y%m%d-%H%M%S")
    results_dir = os.path.join(HERE, "results")
    os.makedirs(results_dir, exist_ok=True)

    # /tmp hygiene: it is a 512 MB tmpfs on this VM. Remove stale bench
    # run dirs so they cannot accumulate and fill it (a full /tmp makes
    # Erlang die with {error,enospc} and Zig writes fail).
    for stale in glob.glob("/tmp/beat-bench-*"):
        shutil.rmtree(stale, ignore_errors=True)

    # Zig runs twice: --workers 1 (exact single-core path) and
    # --workers auto (multi-core reactors, the fair fight against
    # Erlang's all-scheduler BEAM). Erlang has no worker knob.
    entries = (("zig-single", "zig", defaults["zig_port"], "1"),
               ("zig-multi", "zig", defaults["zig_port"], "auto"),
               ("erlang", "erlang", defaults["erlang_port"], None))
    results = {}
    for label, impl, port, workers in entries:
        # Bench data lives on /tmp (tmpfs): fsync is ~0.0 ms there vs
        # ~12.7 ms median on this VM's workspace disk, and both servers
        # sync per mutation. On workspace disk the mixed bench collapses
        # to ~80 ops/s with ~2000 timeouts (proven 2026-12-11).
        data_dir = os.path.join("/tmp", f"beat-bench-{label}-{stamp}")
        print(f"== {label} (port {port}) ==", flush=True)
        results[label] = run_one(
            impl, args.connections, args.duration, args.workload,
            port, data_dir, ramp=args.ramp, workers=workers)
        result = results[label]
        if result.get("skipped") or result.get("error"):
            print(f"   skipped/error: "
                  f"{result.get('reason') or result.get('error')}")
        elif args.ramp:
            ceiling = result.get("ceiling", {})
            print(f"   highest fully held "
                  f"{ceiling.get('highest_fully_held_level')}, max held "
                  f"{ceiling.get('max_connections_held')}, limiting "
                  f"factor {ceiling.get('limiting_factor')}")
            for level in result.get("levels", []):
                print(f"   target {level.get('target_connections')}: "
                      f"held {level.get('connections_held')}, "
                      f"{level.get('ops_sec')} ops/s, "
                      f"p99 {level.get('p99_ms')} ms, connect errors "
                      f"{error_total(level.get('connect_errors', {}))}, "
                      f"measure errors "
                      f"{error_total(level.get('errors', {}))}, RSS "
                      f"{level.get('server_max_rss_mb')} MB")
        else:
            print(f"   {result.get('ops_sec')} ops/s, "
                  f"p99 {result.get('p99_ms')} ms, "
                  f"errors {result.get('errors')}")

    payload = {"timestamp": stamp,
               "mode": "ramp" if args.ramp else "load",
               "connections": None if args.ramp else args.connections,
               "ramp_levels": args.ramp,
               "duration_s": args.duration,
               "duration_per_level_s": args.duration if args.ramp else None,
               "workload": args.workload,
               "results": results}
    json_path = os.path.join(results_dir, f"{stamp}.json")
    with open(json_path, "w") as f:
        json.dump(payload, f, indent=2)

    lines = [f"# beat-erlang comparison — {stamp}", ""]
    if args.ramp:
        lines += ramp_lines(results, args.ramp, args.duration, args.workload)
    else:
        lines += load_lines(results, args.connections, args.duration,
                            args.workload)
    md_path = os.path.join(results_dir, f"{stamp}.md")
    with open(md_path, "w") as f:
        f.write("\n".join(lines) + "\n")

    print()
    print("\n".join(lines))
    print(f"\nWrote {json_path}\nWrote {md_path}")

    # A skipped/errored implementation is not a successful comparison.
    # This matters in CI: missing binaries must fail the job instead of
    # uploading an artifact full of n/a values.
    if any(result.get("skipped") or result.get("error")
           for result in results.values()):
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
