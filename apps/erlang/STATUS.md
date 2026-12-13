# Erlang reference — status

Updated 2026-12-13. The OTP implementation the Zig variants are measured
against. Plain `erlc` + Make, no rebar3.

## State

- eunit **16/16** locally (2026-12-13; CI count was 13/13 on
  2026-12-12 — this branch is not pushed yet)
- Protocol parity (2026-12-13, `docs/protocol.md` is the wire spec):
  DELSET/CARD/MEMBERS, EXPIRE/TTL (lazy expiry, wall-clock deadlines
  in WAL/snapshot/gossip), local PUBLISH/SUBSCRIBE, INCRBY/DECR on a
  PN-Counter (legacy G-Counter data normalises), SET/PUBLISH values
  up to 4096 bytes, 8192-byte line cap. Two-node gossip test covers
  replication of the new ops. Limits: pub/sub is local-node only;
  expiry across nodes is best-effort (a peer that missed the EXPIRE
  can resurrect via anti-entropy); per-node PN halves cap at i64.
- Fair-fight design (2026-12-11): ETS direct reads, 32 writer shards by key
  hash, broadcast skipped when no peers. The first version funnelled
  everything through one gen_server with sync-per-mutation and collapsed
  under load — that was our bug, not Erlang's.
- AI Studio review applied (2026-12-11): per-shard raw WAL files matched
  to Zig's durability point (write-to-kernel before reply, fdatasync
  ~2 ms behind; was one shared `disk_log` with sync-per-batch — stronger
  than Zig and a serialisation point), idempotent counter WAL records,
  64 acceptors pinned to 64 conn-supervisor shards, `{active, 64}`,
  hibernate-after-5s-idle (was per-request), TLS handshake in the
  connection actor, gossip connect backoff, fast-path command parse.
  Local 3k-conn bench is CPU-quota-bound and cannot discriminate;
  the CI ramp is the measure.
- Kill-test recovery and failover verified locally; data survives SIGKILL.

## Benchmark state

CI run 48983438623 (2026-12-12): Erlang held 1k→350k, **0 errors**
— 64,740 ops/s at 50k, 67,922 at 100k, 57,257 at 200k, 39,363 at
350k; RSS 1,076.2 / 1,732.7 / 2,454.4 / 3,323.0 MB (p99 ~5.8 s,
CPU 209% at 350k). Compare within run only — runner variance large.
Earlier runs stuck at ~489 held were our connect-path bug, now fixed.
Zig multi at 350k: 106,394 ops/s in 166.0 MB — ~2.7× throughput at
~1/20 the memory; all three Zig variants beat Erlang at 350k.

Known genuine cost: process + socket per connection vs Zig's 32-byte
slot. Erlang wins on isolation, preemptive fairness, hot upgrades.

## Run

```sh
cd apps/erlang && make && make test
bash run.sh --port 5556 --data-dir /tmp/beat-erl
bash run.sh --port 5556 --data-dir /tmp/beat-erl --peers 127.0.0.1:5557
```
