# beat-erlang — reference implementation

Real OTP implementation of the distributed key-value/echo TCP service
that the Zig library in this benchmark is measured against. Plain
`erlc` + Make; no rebar3.

## Run

```sh
./run.sh --port 5555 --data-dir ./data
# listening on 0.0.0.0:5555
```

```
--port <n>        TCP port (default 5555)
--data-dir <path> WAL / snapshot / node-id dir (default ./data)
--peers h:p,h:p   replicate to these peers (TCP ports; gossip UDP is tcp+1000)
--node <name>     start as a named distributed node (short name, or
                  name@host for longnames)
--dist-peer <n@h> net_adm:ping this node after start (repeatable)
--tls             mTLS listener (certs generated at runtime, see below)
--help
```

## Wire protocol (TCP, one command per line, `\n`-terminated)

| Command | Reply |
|---|---|
| `PING` | `+PONG` |
| `SET <key> <value>` | `+OK` |
| `GET <key>` | `$<value>` or `$-1` |
| `DEL <key>` | `:1` / `:0` |
| `INCR <key>` | `:<new integer>` (G-Counter, CRDT-backed) |
| `ADDSET <key> <member>` | `+OK` (OR-Set add) |
| `HASSET <key> <member>` | `:1` / `:0` |
| `CRASH` | kills only this connection's actor, closes the connection |
| `QUIT` | closes the connection |
| unknown / malformed | `-ERR <message>` |

Keys/values are single tokens, printable ASCII, max 256 bytes each.

## Persistence

`SET`/`DEL`/`INCR`/`ADDSET` are appended to a `disk_log` WAL in
`<data-dir>/wal.log` and replayed on start, so state survives a
`kill -9` restart. A snapshot (`<data-dir>/snapshot.term`) is written
every 60s and on demand; snapshotting rotates the WAL away.

## Replication

## Replication

Mutations are broadcast immediately as gossip datagrams to all
peers (SWIM-lite liveness: ping/ack, suspect/dead; anti-entropy full
state sync every 5s and on join). Primary transport is UDP
(gossip port = TCP port + 1000); the node probes UDP at startup and
falls back to TCP on the same port when UDP send fails (this VM
blocks UDP outright — `gen_udp:send` returns `{error, eperm}` —
so here gossip runs over TCP; SWIM semantics are identical on
either transport). A TCP gossip listener always runs alongside
the UDP socket. Two nodes on localhost:

```sh
./run.sh --port 5555 --data-dir ./data-a --peers 127.0.0.1:5556
./run.sh --port 5556 --data-dir ./data-b --peers 127.0.0.1:5555
# SET on :5555, then GET on :5556 -> value, within ~5s
```

`INCR` uses a G-Counter and `ADDSET`/`HASSET` an OR-Set
(`src/beat_crdt.erl`); merges are commutative/idempotent, so
out-of-order or duplicate gossip delivery is safe.

## mTLS

`./run.sh --port 5555 --data-dir ./data-tls --tls` generates a
self-signed CA + server + client cert into `<data-dir>/tls/` at
runtime (never committed) and starts the listener with
`{verify, verify_peer}` + `fail_if_no_peer_cert`. Test with:

```sh
printf 'PING\n' | openssl s_client -connect 127.0.0.1:5555 -quiet \
  -CAfile data-tls/tls/ca.crt \
  -cert data-tls/tls/client.crt -key data-tls/tls/client.key
# +PONG
```

## Distributed Erlang

```sh
./run.sh --port 5555 --data-dir ./data-a --node beat1 --peers 127.0.0.1:5556
./run.sh --port 5556 --data-dir ./data-b --node beat2 \
         --dist-peer beat1@localhost --peers 127.0.0.1:5555
```

See `src/beat_dist.erl` for the long-names / multi-host form.

## QUIC

Not implemented. Erlang's `quicer` NIF is not available in this
environment, so there is no QUIC transport. Planned, not present.

## Modules

| Module | Role |
|---|---|
| `beat_erlang_app` / `beat_erlang_sup` | application + top supervisor (one_for_one) |
| `beat_kv` | gen_server: ETS store, disk_log WAL, snapshots |
| `beat_conn` | per-connection gen_server (one actor per connection) |
| `beat_conn_sup` | simple_one_for_one supervisor, temporary children |
| `beat_acceptor` | listener + acceptor pool (gen_tcp or ssl) |
| `beat_gossip` | SWIM-lite UDP gossip + replication |
| `beat_crdt` | G-Counter + OR-Set |
| `beat_tls` | mTLS ssl options |
| `beat_dist` | named-node start + net_adm:ping |
| `beat_main` | CLI entry point |

## Tests

```sh
make        # compile (erlc, no rebar3)
make test   # eunit: kv, crdt, wal replay, protocol incl. CRASH
            # supervision proof, two-node gossip replication
```

See `STATUS.md` for the recorded verification results.
