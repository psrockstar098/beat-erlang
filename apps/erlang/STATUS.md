# Erlang reference — status

Updated 2026-12-11. The OTP implementation the Zig variants are measured
against. Plain `erlc` + Make, no rebar3.

## State

- eunit **11/11** (CI and local)
- Fair-fight design (2026-12-11): ETS direct reads, 32 writer shards by key
  hash with group commit (one `disk_log:sync` per batch, same SIGKILL
  guarantee as Zig), acceptor pool, hibernate, broadcast skipped when no
  peers. The first version funnelled everything through one gen_server with
  sync-per-mutation and collapsed under load — that was our bug, not
  Erlang's.
- Kill-test recovery and failover verified locally; data survives SIGKILL.

## Benchmark state — read carefully

CI run 48827790663 (2026-12-11): Erlang held only **489** at the 50k target.
11 connect timeouts in the first 500-connection batch aborted the ramp; the
489 held then served 49,543 ops/s, p99 24 ms, 0 measure errors. Locally it
accepts 3,000 connections cleanly (~3× faster than the old design, 0
errors). So: a connect-path failure in the CI environment, cause not yet
proven. **489 is not Erlang's ceiling** and no fair 50k+ Erlang number
exists yet. That is the next thing to fix.

Known genuine cost: ~5 KB per idle connection (process + socket) vs Zig's
40-byte slot. Erlang wins on isolation, preemptive fairness, hot upgrades.

## Run

```sh
cd apps/erlang && make && make test
bash run.sh --port 5556 --data-dir /tmp/beat-erl
bash run.sh --port 5556 --data-dir /tmp/beat-erl --peers 127.0.0.1:5557
```
