# Owner PR drafts — NOT submitted, awaiting Dominic approval

## Hocuspocus (ueberdosis/hocuspocus — extension listing/docs)
Title: docs: add beat-hocuspocus community extension
Body: Hi! I built `beat-hocuspocus`, a community extension that scales
Hocuspocus with one BEAT server instead of Redis + database: pub/sub relay,
store lock (ADDSETEX+TTL), chunked KV persistence. Verified vs
@hocuspocus/server 4.11.0, tests 11/11 (two instances, awareness, >256KiB
chunking, lock 1-of-10, WS e2e). Honest bench: sequential publish parity
0.91–0.97x raw per-op; burst loses to batched raw (documented in BENCH.md).
Pitch is one server replacing Redis+lock+persistence, not raw speed.
Code: github.com/psrockstar098/beat-erlang/tree/main/integrations/hocuspocus
Happy to adjust listing format.

## Litestar (litestar-org/litestar — docs/community listing)
Title: docs: add beat-litestar community store/channels backend
Body: `BeatStore` + `BeatChannelsBackend` implement Litestar's documented
NamespacedStore / ChannelsBackend ABCs over BEAT (Zig KV+pub/sub).
Tests 19/19 vs Litestar 2.25 incl. real app HTTP+WS. Bench: 0.85–1.0x raw
per-op; batched raw wins single-op shapes (documented); history publish is
the known loss. One BEAT replaces Redis for sessions/cache/channels.
Code: .../integrations/litestar

## Keyv (jaredwray/keyv — adapter listing)
Title: docs: add @keyv/beat community adapter
Body: KeyvBeat storage adapter, Keyv 6.2 contract, 90/90 tests incl 73 official @keyv/test-suite compliance. Single mode (--workers 1) light sidecar pitch; sequential 0.74-0.90x raw per-op, getMany/setMany 11.6-13.7x vs sequential raw, burst loses via Keyv core (documented). Code: .../integrations/keyv
## Unstorage (unjs/unstorage — driver PR)
Title: feat(drivers): add beat driver
Body: BEAT driver for unstorage 1.17.6 (+2.0 beta verified), 20/20 tests vs real server, watch via pub/sub, TTL/meta/native. Single mode light pitch; sequential get parity, set 0.61-0.75x with watch (parity watch:false), burst/batched losses documented. Code: .../integrations/unstorage

## Mode pitch (Dominic)
BEAT modes: single (--workers 1, light, one core — Keyv/Unstorage/cache), multi (--workers auto, epoll default — realtime scale), VM (actors), io_uring opt-in. State mode in every bench/pitch; VM only when actors needed.
