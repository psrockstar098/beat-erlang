#!/usr/bin/env python3
"""Run run.py for both impls with identical parameters and compare.

  python3 bench/compare.py [--connections N] [--duration S] [--workload W]

Writes bench/results/<YYYYMMDD-HHMMSS>.json and .md, prints the table.
Runs one impl at a time (sequentially) so ports never clash.
An impl that is not built is reported as skipped, never faked.
"""
import argparse
import json
import os
import subprocess
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)


def load_config():
    with open(os.path.join(HERE, "config.json")) as f:
        return json.load(f)


def run_one(impl, connections, duration, workload, port, data_dir):
    cmd = [sys.executable, os.path.join(HERE, "run.py"),
           "--impl", impl, "--connections", str(connections),
           "--duration", str(duration), "--port", str(port),
           "--data-dir", data_dir, "--workload", workload]
    proc = subprocess.run(cmd, capture_output=True, text=True, timeout=300)
    try:
        result = json.loads(proc.stdout)
    except ValueError:
        result = {"impl": impl, "error": "run.py produced no JSON",
                  "stdout": proc.stdout[-2000:], "stderr": proc.stderr[-2000:]}
    return result


def fmt(v, suffix=""):
    return f"{v}{suffix}" if v is not None else "n/a"


def main():
    ap = argparse.ArgumentParser(description="compare zig vs erlang")
    ap.add_argument("--connections", type=int, default=1000)
    ap.add_argument("--duration", type=int, default=10)
    ap.add_argument("--workload", default="mixed", choices=["ping", "mixed"])
    args = ap.parse_args()

    config = load_config()
    defaults = config["defaults"]
    stamp = time.strftime("%Y%m%d-%H%M%S")
    results_dir = os.path.join(HERE, "results")
    os.makedirs(results_dir, exist_ok=True)

    # /tmp hygiene: it is a 512 MB tmpfs. Remove stale bench run dirs
    # from earlier runs so they cannot accumulate and fill it (a full
    # /tmp makes Erlang die with {error,enospc} and Zig writes fail;
    # seen 2026-12-11). The big historical consumers were unrelated
    # scratch (smoke-test data, install debs), not bench runs.
    import glob
    import shutil
    for stale in glob.glob("/tmp/beat-bench-*"):
        shutil.rmtree(stale, ignore_errors=True)

    results = {}
    for impl, port in (("zig", defaults["zig_port"]),
                       ("erlang", defaults["erlang_port"])):
        # Bench data MUST live on /tmp (tmpfs): fsync+4KB is ~0.0 ms
        # there vs ~12.7 ms median (max ~59 ms) on the workspace disk,
        # and both servers fsync/sync per mutation — on workspace disk
        # the mixed bench collapses to ~80 ops/s with ~2000 timeouts
        # (proven 2026-12-11). /tmp is only 512 MB, so stale run dirs
        # are removed first (see cleanup below); a single 10 s run
        # writes only a few MB. Never point bench data at the
        # workspace disk.
        data_dir = os.path.join("/tmp", f"beat-bench-{impl}-{stamp}")
        print(f"== {impl} (port {port}) ==", flush=True)
        results[impl] = run_one(impl, args.connections, args.duration,
                                args.workload, port, data_dir)
        if results[impl].get("skipped"):
            print(f"   skipped: {results[impl].get('reason')}")
        else:
            print(f"   {results[impl].get('ops_sec')} ops/s, "
                  f"p99 {results[impl].get('p99_ms')} ms, "
                  f"errors {results[impl].get('errors')}")

    payload = {"timestamp": stamp, "connections": args.connections,
               "duration_s": args.duration, "workload": args.workload,
               "results": results}
    json_path = os.path.join(results_dir, f"{stamp}.json")
    with open(json_path, "w") as f:
        json.dump(payload, f, indent=2)

    def row(label, key, suffix=""):
        z, e = results["zig"], results["erlang"]
        return (f"| {label} | {fmt(z.get(key), suffix)} | "
                f"{fmt(e.get(key), suffix)} |")

    lines = [
        f"# beat-erlang comparison — {stamp}",
        "",
        f"Connections: {args.connections}, duration: {args.duration}s, "
        f"workload: {args.workload}. Same parameters for both impls, "
        "run sequentially on this VM.",
        "",
        "| Metric | zig | erlang |",
        "|---|---|---|",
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
    for impl in ("zig", "erlang"):
        if results[impl].get("skipped"):
            lines.append(f"- {impl}: SKIPPED — {results[impl].get('reason')}")
    lines.append("")
    lines.append("Honest limits: this VM has 4 CPUs and ~900 MB free RAM, "
                 "so 1000 connections / 10 s is the default scale. "
                 "500k connections is not testable here; see bench/README.md.")
    md_path = os.path.join(results_dir, f"{stamp}.md")
    with open(md_path, "w") as f:
        f.write("\n".join(lines) + "\n")

    print()
    print("\n".join(lines))
    print(f"\nWrote {json_path}\nWrote {md_path}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
