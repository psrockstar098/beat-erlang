# Raw Go vs SDK Go benchmark

Compares a competent hand-written raw Go client (`net.Conn` + `bufio`,
prebuilt command lines, manual reply parse, no SDK) against the
`sdk/go` client. Same server, same workloads, alternating order per
repetition, medians reported. Workloads: PING, GET hit/miss, SET,
DEL existing, INCR same/distinct keys, ADDSET, HASSET, mixed,
pipeline depths 1/10/100, mixed at 1/10/100 connections.
Throughput, p50/p99 latency, allocs/op + B/op (runtime MemStats),
client CPU% (getrusage, 100% = one core).

Run:

```sh
# terminal 1: server (multi-worker default)
cd zig && zig build -Doptimize=ReleaseFast
./zig-out/bin/beat-zig --port 15555 --data-dir "$HOME/beat-data"  # not /tmp: small tmpfs fills -> WAL ENOSPC

# terminal 2
cd sdk/go && go run ./bench -addr 127.0.0.1:15555 -reps 5 -ops 20000
```

Results and verdict: see "Benchmark: raw Go vs SDK Go" in
`docs/sdk.md`. Numbers from a shared VM are noisy; compare raw vs SDK
within the same run, not across runs/machines.

Full six-test ramp (scalability/concurrency/load/performance/CPU/
memory, raw vs SDK side by side, connection levels 100–3000):

```sh
cd sdk/go && go run ./bench -full -addr 127.0.0.1:15555 -reps 3 -server-pid <beat-zig pid>
```

Levels are capped by the client machine's fd limit (4096 on the dev
VM, so 3000 is the top level there; server+client share the box).

Bigger ladder (100–50,000) via `ramp.py`, which shards client (and,
when the fd limit forces it, server) processes past `RLIMIT_NOFILE`
and labels each level `single` or `sharded xN`:

```sh
# dev VM: single-server to 3000, sharded above (fd hard cap 4096)
cd sdk/go && go build -o /tmp/bench-bin ./bench
python3 bench/ramp.py --bench-bin /tmp/bench-bin \
  --server-bin ../../zig/zig-out/bin/beat-zig --port 18101

# CI / bigger host: raise ulimit, get true single-server to 50k+
bash bench/run-ramp-50k.sh
```

`BEAT_FASTPATH_BUDGET` / `BEAT_FORCEFASTPATH=1` / `BEAT_NOFASTPATH=1`
env vars select the SDK transport for A/B runs (force = pre-budget
behavior, every client on the blocking fd).
