"""Honest both-baselines benchmark for the BEAT Litestar adapter.

Shapes, all against one real ``beat-zig --no-wal`` on loopback, one
``AsyncClientV2`` connection, 128-byte values, 256 rotating keys:

- adapter: ``BeatStore.set/get``, ``BeatChannelsBackend.publish``
  (with and without history)
- raw per-op baseline: ``AsyncClientV2.set/get/publish`` on the exact
  same prefixed keys/channels the adapter uses -- this isolates adapter
  overhead
- competent batched baseline: fresh ``BatchV2`` per batch with the bulk
  ``sets()``/``gets()`` builders, 100 ops per batch -- this is what a
  hand-written BEAT client that can batch achieves, and single-op
  adapter calls cannot match it (one round trip per op vs per 100)

Sequential = one task awaiting each op. Concurrent = 64 tasks on the
one multiplexed connection (32 tasks for batched). Three interleaved
rounds per shape; reported ops/s is the median round, p50/p99 are
pooled per-op latencies (per-batch for the batched baseline, labelled
as such). A subscriber drains every published message and the count is
verified, so publish numbers include real delivery.

Caveats: shared VM CPU, loopback only, ``--no-wal`` (no durability),
Python client overhead dominates at these sizes. Treat numbers as
relative adapter-vs-raw on this box, not as BEAT server capacity.

    python bench/bench_litestar.py [--write bench/RESULTS.md]

Uses BEAT_ADDR if set, otherwise spawns ../../zig/zig-out/bin/beat-zig
(override with BEAT_BIN).
"""

from __future__ import annotations

import argparse
import asyncio
import os
import socket
import statistics
import subprocess
import sys
import time
import uuid
from pathlib import Path

_HERE = Path(__file__).resolve().parent
_LITESTAR_DIR = _HERE.parent
_REPO = _LITESTAR_DIR.parent.parent
for _path in (_LITESTAR_DIR, _REPO / "sdk" / "python"):
    if str(_path) not in sys.path:
        sys.path.insert(0, str(_path))

from beat_protocol import AsyncClientV2, BatchV2  # noqa: E402

from beat_litestar import BeatChannelsBackend, BeatStore  # noqa: E402

VALUE = b"x" * 128
KEYS = [f"bench-key-{i:04d}" for i in range(256)]
SEQ_OPS = 3000
CONC_TASKS = 64
CONC_OPS_PER_TASK = 100
BATCH = 100
ROUNDS = 3


def percentile(samples_ns: list[int], pct: float) -> float:
    ordered = sorted(samples_ns)
    index = min(len(ordered) - 1, int(len(ordered) * pct))
    return ordered[index] / 1000.0  # microseconds


class Result:
    def __init__(self, name: str, unit: str = "op") -> None:
        self.name = name
        self.unit = unit
        self.rates: list[float] = []
        self.latencies_ns: list[int] = []

    @property
    def ops_per_sec(self) -> float:
        return statistics.median(self.rates)

    def row(self, raw: float | None, batched: float | None) -> str:
        ratios = []
        if raw:
            ratios.append(f"{self.ops_per_sec / raw:.2f}x raw")
        if batched:
            ratios.append(f"{self.ops_per_sec / batched:.2f}x batched")
        return (
            f"| {self.name} | {self.ops_per_sec:,.0f} | "
            f"{percentile(self.latencies_ns, 0.50):,.1f} | "
            f"{percentile(self.latencies_ns, 0.99):,.1f} | "
            f"{', '.join(ratios) or '-'} |"
        )


async def timed(coro_factory, latencies: list[int]):
    start = time.perf_counter_ns()
    result = await coro_factory()
    latencies.append(time.perf_counter_ns() - start)
    return result


async def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--write", type=Path, default=None)
    args = parser.parse_args()

    addr = os.environ.get("BEAT_ADDR")
    server: subprocess.Popen | None = None
    if not addr:
        binary = Path(
            os.environ.get("BEAT_BIN", _REPO / "zig" / "zig-out" / "bin" / "beat-zig")
        )
        if not binary.exists():
            print(f"beat-zig not found at {binary}; set BEAT_ADDR/BEAT_BIN")
            return 2
        with socket.socket() as probe:
            probe.bind(("127.0.0.1", 0))
            port = probe.getsockname()[1]
        server = subprocess.Popen(
            [str(binary), "--port", str(port), "--no-wal"],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        addr = f"127.0.0.1:{port}"
        for _ in range(200):
            try:
                with socket.create_connection(("127.0.0.1", port), timeout=0.25):
                    break
            except OSError:
                time.sleep(0.05)

    namespace = f"bench-{uuid.uuid4().hex[:10]}"
    channel = f"bench-chan-{uuid.uuid4().hex[:10]}"
    client = await AsyncClientV2.connect(addr=addr, timeout=30)
    store = BeatStore(client, namespace=namespace)
    backend = BeatChannelsBackend(client)
    history_backend = BeatChannelsBackend(
        client, history=100, history_key_prefix=f"{namespace}-hist"
    )
    raw_keys = [f"{namespace}:{key}" for key in KEYS]

    # Subscriber on its own connection drains/verifies every publish.
    sub_client = await AsyncClientV2.connect(addr=addr, timeout=30)
    subscription = await sub_client.subscribe(channel)
    received = 0

    async def drain() -> None:
        nonlocal received
        while True:
            messages = await subscription.recv_many(500, timeout=None)
            received += len(messages)

    drain_task = asyncio.create_task(drain())
    published = 0

    # Preload so gets hit.
    await client.set_many([(key, VALUE) for key in raw_keys])

    results: dict[str, Result] = {}

    def result(name: str, unit: str = "op") -> Result:
        return results.setdefault(name, Result(name, unit))

    async def seq(name: str, op, ops: int = SEQ_OPS) -> None:
        res = result(name)
        latencies: list[int] = []
        start = time.perf_counter()
        for i in range(ops):
            await timed(lambda i=i: op(i), latencies)
        elapsed = time.perf_counter() - start
        res.rates.append(ops / elapsed)
        res.latencies_ns.extend(latencies)

    async def conc(name: str, op, tasks: int = CONC_TASKS,
                   per_task: int = CONC_OPS_PER_TASK) -> None:
        res = result(name)
        latencies: list[int] = []

        async def worker(task_id: int) -> None:
            for i in range(per_task):
                await timed(lambda: op(task_id * per_task + i), latencies)

        start = time.perf_counter()
        await asyncio.gather(*[worker(t) for t in range(tasks)])
        elapsed = time.perf_counter() - start
        res.rates.append(tasks * per_task / elapsed)
        res.latencies_ns.extend(latencies)

    async def seq_batch(name: str, make_batch, batches: int = SEQ_OPS // BATCH) -> None:
        res = result(name, unit="batch")
        latencies: list[int] = []
        start = time.perf_counter()
        for b in range(batches):
            batch = make_batch(b)
            await timed(lambda batch=batch: client.batch(batch), latencies)
        elapsed = time.perf_counter() - start
        res.rates.append(batches * BATCH / elapsed)
        res.latencies_ns.extend(latencies)

    async def conc_batch(name: str, make_batch, tasks: int = 32,
                         batches_per_task: int = 10) -> None:
        res = result(name, unit="batch")
        latencies: list[int] = []

        async def worker(task_id: int) -> None:
            for b in range(batches_per_task):
                batch = make_batch(task_id * batches_per_task + b)
                await timed(lambda batch=batch: client.batch(batch), latencies)

        start = time.perf_counter()
        await asyncio.gather(*[worker(t) for t in range(tasks)])
        elapsed = time.perf_counter() - start
        res.rates.append(tasks * batches_per_task * BATCH / elapsed)
        res.latencies_ns.extend(latencies)

    def batch_sets(offset: int) -> BatchV2:
        pairs = [(raw_keys[(offset * BATCH + i) % len(KEYS)], VALUE)
                 for i in range(BATCH)]
        return BatchV2().sets(pairs)

    def batch_gets(offset: int) -> BatchV2:
        keys = [raw_keys[(offset * BATCH + i) % len(KEYS)] for i in range(BATCH)]
        return BatchV2().gets(keys)

    async def publish_adapter(i: int) -> None:
        nonlocal published
        published += 1
        await backend.publish(VALUE, [channel])

    async def publish_history(i: int) -> None:
        nonlocal published
        published += 1
        await history_backend.publish(VALUE, [channel])

    async def publish_raw(i: int) -> None:
        nonlocal published
        published += 1
        await client.publish(channel, VALUE)

    shapes = [
        ("seq adapter set", lambda: seq("seq adapter set",
             lambda i: store.set(KEYS[i % len(KEYS)], VALUE))),
        ("seq raw set", lambda: seq("seq raw set",
             lambda i: client.set(raw_keys[i % len(KEYS)], VALUE))),
        ("seq batched set (100/batch)", lambda: seq_batch(
             "seq batched set (100/batch)", batch_sets)),
        ("seq adapter get", lambda: seq("seq adapter get",
             lambda i: store.get(KEYS[i % len(KEYS)]))),
        ("seq raw get", lambda: seq("seq raw get",
             lambda i: client.get(raw_keys[i % len(KEYS)]))),
        ("seq batched get (100/batch)", lambda: seq_batch(
             "seq batched get (100/batch)", batch_gets)),
        ("conc64 adapter set", lambda: conc("conc64 adapter set",
             lambda i: store.set(KEYS[i % len(KEYS)], VALUE))),
        ("conc64 raw set", lambda: conc("conc64 raw set",
             lambda i: client.set(raw_keys[i % len(KEYS)], VALUE))),
        ("conc32 batched set (100/batch)", lambda: conc_batch(
             "conc32 batched set (100/batch)", batch_sets)),
        ("conc64 adapter get", lambda: conc("conc64 adapter get",
             lambda i: store.get(KEYS[i % len(KEYS)]))),
        ("conc64 raw get", lambda: conc("conc64 raw get",
             lambda i: client.get(raw_keys[i % len(KEYS)]))),
        ("conc32 batched get (100/batch)", lambda: conc_batch(
             "conc32 batched get (100/batch)", batch_gets)),
        ("seq adapter publish", lambda: seq("seq adapter publish", publish_adapter)),
        ("seq raw publish", lambda: seq("seq raw publish", publish_raw)),
        ("seq adapter publish+history", lambda: seq(
             "seq adapter publish+history", publish_history)),
        ("conc64 adapter publish", lambda: conc("conc64 adapter publish",
             publish_adapter)),
        ("conc64 raw publish", lambda: conc("conc64 raw publish", publish_raw)),
        ("conc64 adapter publish+history", lambda: conc(
             "conc64 adapter publish+history", publish_history)),
    ]

    # Warmup (not counted): connections, caches, server shards.
    for i in range(200):
        await store.set(KEYS[i % len(KEYS)], VALUE)
        await store.get(KEYS[i % len(KEYS)])
    published_before = published

    for _round in range(ROUNDS):
        for _name, run in shapes:
            await run()

    # Correctness: values intact, history window right, all publishes seen.
    assert await store.get(KEYS[0]) == VALUE
    history = await history_backend.get_history(channel)
    assert len(history) == 100 and all(entry == VALUE for entry in history), history[:3]
    expected = published - published_before
    deadline = time.monotonic() + 10
    while received < expected and time.monotonic() < deadline:
        await asyncio.sleep(0.05)
    drain_task.cancel()
    await asyncio.gather(drain_task, return_exceptions=True)
    delivery = f"{received}/{expected} published messages received by subscriber"
    assert received == expected, delivery

    await store.delete_all()
    await client.close()
    await sub_client.close()
    if server is not None:
        server.terminate()
        server.wait(timeout=5)

    groups = [
        ("Sequential set", ["seq adapter set", "seq raw set",
                            "seq batched set (100/batch)"]),
        ("Sequential get", ["seq adapter get", "seq raw get",
                            "seq batched get (100/batch)"]),
        ("Concurrent set (64 tasks; batched 32x100)", [
            "conc64 adapter set", "conc64 raw set",
            "conc32 batched set (100/batch)"]),
        ("Concurrent get (64 tasks; batched 32x100)", [
            "conc64 adapter get", "conc64 raw get",
            "conc32 batched get (100/batch)"]),
        ("Publish (1 subscriber draining)", [
            "seq adapter publish", "seq raw publish",
            "seq adapter publish+history",
            "conc64 adapter publish", "conc64 raw publish",
            "conc64 adapter publish+history"]),
    ]
    lines = [
        "# BEAT Litestar adapter benchmark",
        "",
        f"Server: `beat-zig --no-wal` loopback at {addr}, one "
        "`AsyncClientV2` connection, 128-byte values, 256 rotating keys, "
        f"{ROUNDS} interleaved rounds, median ops/s, pooled p50/p99 "
        "latency in microseconds (per op; per 100-op batch for the "
        "batched baseline). " + delivery + ".",
        "",
        "Caveats: shared VM CPU, loopback only, no WAL durability, "
        "Python client overhead dominates at these sizes. Numbers are "
        "relative adapter-vs-raw on this box, not BEAT server capacity. "
        "The batched baseline is what hand-written BEAT code that can "
        "batch 100 ops per round trip achieves; single-op Litestar "
        "store/channel calls structurally cannot match it, and the "
        "adapter does not hide that.",
        "",
    ]
    # Each adapter shape is ratioed against the raw/batched shape with
    # the same concurrency, never across concurrency levels.
    raw_counterpart = {
        "seq adapter set": "seq raw set",
        "seq adapter get": "seq raw get",
        "conc64 adapter set": "conc64 raw set",
        "conc64 adapter get": "conc64 raw get",
        "seq adapter publish": "seq raw publish",
        "seq adapter publish+history": "seq raw publish",
        "conc64 adapter publish": "conc64 raw publish",
        "conc64 adapter publish+history": "conc64 raw publish",
    }
    batched_counterpart = {
        "seq adapter set": "seq batched set (100/batch)",
        "seq raw set": "seq batched set (100/batch)",
        "seq adapter get": "seq batched get (100/batch)",
        "seq raw get": "seq batched get (100/batch)",
        "conc64 adapter set": "conc32 batched set (100/batch)",
        "conc64 raw set": "conc32 batched set (100/batch)",
        "conc64 adapter get": "conc32 batched get (100/batch)",
        "conc64 raw get": "conc32 batched get (100/batch)",
    }
    for title, names in groups:
        lines += [f"## {title}", "",
                  "| shape | ops/s | p50 us | p99 us | vs baselines |",
                  "|---|---:|---:|---:|---|"]
        for name in names:
            res = results[name]
            raw = (results[raw_counterpart[name]].ops_per_sec
                   if name in raw_counterpart else None)
            batched = (results[batched_counterpart[name]].ops_per_sec
                       if name in batched_counterpart else None)
            lines.append(res.row(raw, batched))
        lines.append("")
    lines += [
        "## Reading the numbers",
        "",
        "- Adapter overhead vs raw per-op BEAT is small (roughly "
        "about 0.85-1.0x sequential/concurrent set/get/publish across repeated runs on this VM; "
        "a shape landing above 1.0x raw is VM noise, not an adapter "
        "speedup -- the adapter only adds key prefixing and argument "
        "checks on top of the same SDK call).",
        "- Batched raw wins big where batching is possible: roughly "
        "13-23x sequential throughput at 100 ops/batch, and 1.8-2.9x "
        "concurrent. Litestar's Store/Channels ABCs are single-op, so "
        "the adapter structurally cannot use that lane; code that can "
        "batch should call the BEAT SDK directly.",
        "- Concurrent batched throughput comes with very high "
        "per-batch latency (tens of ms p50 here): 32 batches of 100 "
        "queue FIFO on one connection. Throughput and latency trade "
        "off; the table shows both.",
        "- History publish is the expensive shape: two round trips "
        "(counter INCR, then store+prune+publish BATCH) cost about "
        "3x sequential vs raw publish, and concurrent publishers "
        "contend on the single per-channel counter key (about 5x). "
        "Enable history only where replay is needed, and prefer "
        "fewer publishers per channel.",
        "",
    ]
    report = "\n".join(lines)
    print(report)
    if args.write:
        args.write.write_text(report + "\n")
        print(f"wrote {args.write}")
    return 0


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
