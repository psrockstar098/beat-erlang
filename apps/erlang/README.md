# Erlang reference implementation

The OTP version of the distributed key-value/echo service the Zig variants
are measured against. Plain `erlc` + Make, no rebar3. Current state and
benchmark caveats: `STATUS.md`.

## Run

```sh
make && make test
./run.sh --port 5556 --data-dir /tmp/beat-erl
./run.sh --port 5556 --data-dir /tmp/beat-erl --peers 127.0.0.1:5557  # replicate
./run.sh --port 5556 --data-dir /tmp/beat-erl --gossip  # open join (trusted net only)
./run.sh --port 5556 --data-dir /tmp/beat-erl --tls                   # mTLS
```

Flags: `--port`, `--data-dir`, `--peers h:p,...` (gossip UDP = TCP port +
1000), `--gossip`, `--node <name>`, `--dist-peer <n@h>`, `--tls`, `--help`.
The gossip port binds only with `--peers` or `--gossip`; with configured
peers, unknown senders are dropped. See `docs/security-erlang.md`.

## Protocol (one command per line)

| Command | Reply |
|---|---|
| `PING` | `+PONG` |
| `SET k v` / `GET k` / `DEL k` | `+OK` / `$v` or `$-1` / `:1` or `:0` |
| `INCR k` | `:<n>` (G-Counter CRDT) |
| `ADDSET k m` / `HASSET k m` | `+OK` / `:1` or `:0` (OR-Set CRDT) |
| `CRASH` | kills only this connection's actor |
| `QUIT` | closes the connection |

## How it works

- Reads go straight to ETS. Writes go to 32 writer shards (by key hash),
  each with its own raw WAL file, group-committed: one `file:write` per
  batch reaches the kernel before any reply, `fdatasync` batches ~2 ms
  behind on a background process — the same durability point as the Zig
  side. State survives `kill -9`; snapshots every 60 s rotate the WALs.
- One process per connection under sharded `simple_one_for_one`
  supervisors (64 acceptor/shard pairs); crashed connections are not
  restarted, everyone else keeps serving. Idle connections hibernate
  after 5 s. TLS handshakes run in the connection actor with a timeout,
  so stalled clients cannot block the listener.
- Replication: gossip broadcast to peers (SWIM-lite liveness, anti-entropy
  sync every 5 s). UDP primary, TCP fallback where UDP is blocked.
- mTLS: `--tls` generates a self-signed CA + server/client certs into
  `<data-dir>/tls/` at runtime; clients without a cert are rejected.
- QUIC: not implemented (no `quicer` NIF here). Planned, not present.

## Modules

| Module | Role |
|---|---|
| `beat_kv` / `beat_kv_shard` | ETS store, WAL, snapshots / writer shards |
| `beat_conn` / `beat_conn_sup` / `beat_acceptor` | per-connection actor, supervisor, listener |
| `beat_gossip` / `beat_crdt` | replication / G-Counter + OR-Set |
| `beat_tls` / `beat_dist` / `beat_main` | mTLS options / named nodes / CLI |
