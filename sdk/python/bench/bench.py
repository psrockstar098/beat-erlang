"""BEAT Python SDK bench vs competent hand-written raw clients.

Raw sync: socket + TCP_NODELAY + buffered reader (makefile), prebuilt
lines, prefix parse. Raw asyncio: open_connection + StreamReader
readline, prebuilt lines. SDK: beat.Client / beat.AsyncClient.

Usage: BEAT_ADDR=127.0.0.1:5555 python3 bench/bench.py [--quick] [--ramp]
Interleaved rounds, median ops/s. Compare ratios within a run only;
absolute numbers move with machine load.
"""
import asyncio
import os
import socket
import statistics
import sys
import threading
import time

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
import beat  # noqa: E402

ADDR = os.environ.get("BEAT_ADDR", "127.0.0.1:5555")
HOST, _, PORT = ADDR.rpartition(":")
PORT = int(PORT)
QUICK = "--quick" in sys.argv
RAMP = "--ramp" in sys.argv
ROUNDS = 3 if QUICK else 5


def median_ops(fn, ops):
    rates = []
    for _ in range(ROUNDS):
        t0 = time.perf_counter()
        fn(ops)
        rates.append(ops / (time.perf_counter() - t0))
    return statistics.median(rates)


def paired(sdk_fn, raw_fn, ops):
    """Interleave SDK/raw rounds so load drift hits both sides."""
    sdk_rates, raw_rates = [], []
    for r in range(ROUNDS):
        order = [(sdk_fn, sdk_rates), (raw_fn, raw_rates)] if r % 2 == 0 \
            else [(raw_fn, raw_rates), (sdk_fn, sdk_rates)]
        for fn, acc in order:
            t0 = time.perf_counter()
            fn(ops)
            acc.append(ops / (time.perf_counter() - t0))
    return statistics.median(sdk_rates), statistics.median(raw_rates)


# ------------------------------------------------------------- raw clients

class RawSync:
    def __init__(self):
        self.sock = socket.create_connection((HOST, PORT))
        self.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self.f = self.sock.makefile("rb")

    def cmd(self, line):
        self.sock.sendall(line)
        reply = self.f.readline()
        if reply[:1] == b"-":
            raise RuntimeError(reply)
        return reply

    def pipeline(self, payload, n):
        self.sock.sendall(payload)
        for _ in range(n):
            reply = self.f.readline()
            if reply[:1] == b"-":
                raise RuntimeError(reply)

    def close(self):
        self.sock.close()


class RawAsync:
    def __init__(self, reader, writer):
        self.reader, self.writer = reader, writer

    @classmethod
    async def connect(cls):
        reader, writer = await asyncio.open_connection(HOST, PORT)
        sock = writer.get_extra_info("socket")
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        return cls(reader, writer)

    async def cmd(self, line):
        self.writer.write(line)
        reply = await self.reader.readline()
        if reply[:1] == b"-":
            raise RuntimeError(reply)
        return reply

    def close(self):
        self.writer.close()


# ------------------------------------------------------------------ shapes

def sync_shapes():
    sdk = beat.Client(HOST, PORT)
    raw = RawSync()
    sdk.set(b"benchk", b"benchv")
    raw.cmd(b"SET benchk benchv\n")
    rows = []

    def seq(sdk_op, raw_line):
        def s(n):
            for _ in range(n):
                sdk_op()
        def r(n):
            for _ in range(n):
                raw.cmd(raw_line)
        return s, r

    shapes = [
        ("seq PING",) + seq(sdk.ping, b"PING\n"),
        ("seq GET hit",) + seq(lambda: sdk.get(b"benchk"), b"GET benchk\n"),
        ("seq GET miss",) + seq(lambda: sdk.get(b"benchmissing"), b"GET benchmissing\n"),
        ("seq SET",) + seq(lambda: sdk.set(b"benchk", b"benchv"), b"SET benchk benchv\n"),
        ("seq INCR",) + seq(lambda: sdk.incr(b"benchn"), b"INCR benchn\n"),
    ]
    ops = 3000 if QUICK else 10000
    for name, s, r in shapes:
        s(200); r(200)  # warm
        sdk_rate, raw_rate = paired(s, r, ops)
        rows.append((name, sdk_rate, raw_rate))

    for depth in (10, 100):
        batch = beat.Batch()
        for _ in range(depth):
            batch.set(b"benchk", b"benchv").get(b"benchk")
        payload = b"SET benchk benchv\nGET benchk\n" * depth
        per = ops // depth

        def s(n, batch=batch, depth=depth):
            for _ in range(n // (2 * depth)):
                sdk.pipeline(batch)
        def r(n, payload=payload, depth=depth):
            for _ in range(n // (2 * depth)):
                raw.pipeline(payload, 2 * depth)
        s(2 * depth * 20); r(2 * depth * 20)
        sdk_rate, raw_rate = paired(s, r, per * depth * 2)
        rows.append((f"pipeline {2 * depth} mixed", sdk_rate, raw_rate))

    # Threaded pool vs raw sockets, 32 workers.
    workers, per_worker = 32, 300 if QUICK else 1000
    pool = beat.Pool(HOST, PORT, size=workers)

    def sdk_threads(_):
        def work():
            with pool.checkout() as c:
                for _ in range(per_worker):
                    c.set(b"benchk", b"benchv")
                    c.get(b"benchk")
        threads = [threading.Thread(target=work) for _ in range(workers)]
        [t.start() for t in threads]
        [t.join() for t in threads]

    def raw_threads(_):
        def work():
            rc = RawSync()
            for _ in range(per_worker):
                rc.cmd(b"SET benchk benchv\n")
                rc.cmd(b"GET benchk\n")
            rc.close()
        threads = [threading.Thread(target=work) for _ in range(workers)]
        [t.start() for t in threads]
        [t.join() for t in threads]

    total = workers * per_worker * 2
    sdk_rate, raw_rate = paired(sdk_threads, raw_threads, total)
    rows.append(("pool32 threads mixed", sdk_rate, raw_rate))
    pool.close()
    sdk.close(); raw.close()
    return rows


async def async_shapes():
    sdk = await beat.aconnect(HOST, PORT)
    raw = await RawAsync.connect()
    await sdk.set(b"benchk", b"benchv")
    rows = []
    ops = 3000 if QUICK else 10000

    async def seq_sdk(op, n):
        for _ in range(n):
            await op()

    async def seq_raw(line, n):
        for _ in range(n):
            await raw.cmd(line)

    async def paired_async(sdk_coro, raw_coro, n):
        sdk_rates, raw_rates = [], []
        for r in range(ROUNDS):
            order = [(sdk_coro, sdk_rates), (raw_coro, raw_rates)] if r % 2 == 0 \
                else [(raw_coro, raw_rates), (sdk_coro, sdk_rates)]
            for coro_fn, acc in order:
                t0 = time.perf_counter()
                await coro_fn(n)
                acc.append(n / (time.perf_counter() - t0))
        return statistics.median(sdk_rates), statistics.median(raw_rates)

    for name, op, line in [
        ("async seq GET", lambda: sdk.get(b"benchk"), b"GET benchk\n"),
        ("async seq SET", lambda: sdk.set(b"benchk", b"benchv"), b"SET benchk benchv\n"),
    ]:
        await seq_sdk(op, 200); await seq_raw(line, 200)
        sdk_rate, raw_rate = await paired_async(
            lambda n, op=op: seq_sdk(op, n),
            lambda n, line=line: seq_raw(line, n), ops)
        rows.append((name, sdk_rate, raw_rate))

    # Concurrent calls on ONE connection: SDK coalesces writes per tick;
    # raw asyncio must serialize (StreamReader replies are FIFO but a
    # competent raw client still writes per call and awaits readline).
    conc, rounds = 256, 20 if QUICK else 40
    total = conc * rounds

    async def sdk_conc(n):
        for _ in range(n // conc):
            await asyncio.gather(*[sdk.get(b"benchk") for _ in range(conc)])

    raw_lock = asyncio.Lock()
    async def raw_one():
        async with raw_lock:
            return await raw.cmd(b"GET benchk\n")

    async def raw_conc(n):
        for _ in range(n // conc):
            await asyncio.gather(*[raw_one() for _ in range(conc)])

    sdk_rate, raw_rate = await paired_async(sdk_conc, raw_conc, total)
    rows.append(("async 1conn 256-concurrent GET", sdk_rate, raw_rate))
    sdk.close(); raw.close()
    return rows


async def ramp(levels):
    """Concurrent-connection ramp: N SDK async clients, each does a few
    ops concurrently. Reports held/errors/ops/s per level."""
    print("\nramp (SDK asyncio, one client per connection):")
    print(f"{'conns':>7} {'held':>7} {'errors':>7} {'ops/s':>12} {'connect s':>10}")
    for n in levels:
        clients, errors = [], 0
        t0 = time.perf_counter()
        try:
            clients = await asyncio.gather(
                *[beat.aconnect(HOST, PORT, timeout=30.0) for _ in range(n)],
                return_exceptions=True)
        except Exception as e:  # noqa: BLE001
            print(f"{n:>7} connect failed: {e}")
            continue
        connect_s = time.perf_counter() - t0
        ok = [c for c in clients if not isinstance(c, BaseException)]
        errors += n - len(ok)
        per = 5
        t0 = time.perf_counter()
        async def work(c):
            for _ in range(per):
                await c.ping()
                await c.get(b"benchk")
        results = await asyncio.gather(*[work(c) for c in ok],
                                       return_exceptions=True)
        elapsed = time.perf_counter() - t0
        errors += sum(1 for r in results if isinstance(r, BaseException))
        ops = len(ok) * per * 2
        print(f"{n:>7} {len(ok):>7} {errors:>7} {ops / elapsed:>12,.0f} {connect_s:>10.2f}")
        for c in ok:
            c.close()
        await asyncio.sleep(0.5)


def main():
    print(f"server {ADDR}  rounds={ROUNDS} (interleaved, median)")
    rows = sync_shapes()
    rows += asyncio.run(async_shapes())
    print(f"\n{'shape':<34} {'SDK ops/s':>12} {'raw ops/s':>12} {'ratio':>7}")
    wins = 0
    for name, sdk_rate, raw_rate in rows:
        ratio = sdk_rate / raw_rate
        wins += ratio >= 1.0
        print(f"{name:<34} {sdk_rate:>12,.0f} {raw_rate:>12,.0f} {ratio:>6.2f}x")
    print(f"\nSDK >= raw in {wins}/{len(rows)} shapes")
    if RAMP:
        levels = [100, 500, 1000, 2000, 3000]
        asyncio.run(ramp(levels))


if __name__ == "__main__":
    main()
