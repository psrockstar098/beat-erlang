# BEAT integration shortlist — 2026-12-20

Refreshed live via GitHub API 2026-12-20. Excluded already-done/waiting:
Socket.IO (PR #565 waiting), Celery, http.zig (#239 waiting), Lightpanda,
Colyseus, Soketi (stale since 2025-03), Rocket.Chat, PocketBase, Supabase.
No owner contacted. Build order per Dominic 2026-12-16: Hocuspocus + Litestar
first, BullMQ after.

## Ranked 10 (acceptance likelihood = adapter seam + maintainer activity + community-list precedent)

1. **Hocuspocus (JS)** — ueberdosis/hocuspocus 2,700★, pushed 2026-12-17,
   25 open issues. Extension architecture is the product; Redis extension
   (pub/sub + Redlock + awareness) is the exact seam BEAT replaces 1:1.
   Tiptap-backed, MIT. Community extensions precedent. BUILDING.
2. **Litestar (Python)** — litestar-org/litestar 8,624★, pushed 2026-12-19.
   Store ABC + ChannelsBackend ABC are documented adapter seams
   (Redis/Valkey/PG backends exist); BeatStore + BeatChannelsBackend.
   Multi-maintainer org, MIT. BUILDING.
3. **BullMQ (JS)** — taskforcesh/bullmq 9,687★, pushed 2026-12-20.
   v6 pluggable storage backend interface; NestJS inherits. Highest value,
   hardest semantics (flows/delayed/rate-limit/dedup). Big swing next.
4. **Yjs provider (JS)** — yjs/yjs 23,204★, pushed 2026-12-14. Providers
   are the ecosystem (y-websocket/y-redis/y-leveldb); y-beat unlocks
   Tiptap/Lexical/CodeMirror collab. Overlaps Hocuspocus lane.
5. **Keyv (JS)** — jaredwray/keyv 3,220★, pushed 2026-12-16, 4 open
   issues (very responsive). Storage adapters are the product (@keyv/redis);
   Nest cache sits on it. Easiest listing, cache-only value.
6. **python-socketio (Python)** — miguelgrinberg/python-socketio 4,368★,
   pushed 2026-12-14, 0 open issues. RedisManager seam beside BEAT manager;
   single long-active maintainer. Same family as Socket.IO lane.
7. **Django cache backend (Python)** — django/django 90,242★, pushed
   2026-12-18. Cache framework seam (django-redis precedent); huge base,
   small exact build, listing via Django packages ecosystem.
8. **Etherpad ueberDB driver (JS)** — ether/etherpad 18,675★, pushed
   2026-12-19, 7 open issues. ueberDB drivers are the storage seam
   (Redis/MySQL/PG); Apache-2.0, foundation-backed.
9. **Node-RED context store (JS)** — node-red/node-red 23,994★, pushed
   2026-12-18, OpenJS Foundation. Pluggable context storage, Redis store
   precedent; BEAT KV+TTL maps 1:1. Plugin catalog listing.
10. **GraphQL Yoga event target (JS)** — graphql-hive/graphql-yoga 8,538★,
    pushed 2026-12-09, The Guild. @graphql-yoga/redis-event-target is the
    exact pub/sub seam for cross-instance subscriptions.

Near misses: Taskiq (2,398★, pushed 2026-12-18, broker interface — easy
queue win), Dramatiq (5,343★, LGPL — external only), Django Channels
(6,361★ but pushed 2026-08-06, slow), TinyBase synchronizer (5,229★),
Medusa infra module (37,777★, EE boundary), aiocache backend (1,440★).
Zig lane: websocket.zig same owner as http.zig — wait, don't double-contact.
