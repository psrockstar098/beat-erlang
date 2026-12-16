"""BEAT Python SDK example. Run a server first, then:
BEAT_ADDR=127.0.0.1:5555 python3 example.py"""
import asyncio
import os

import beat_protocol as beat

ADDR = os.environ.get("BEAT_ADDR", "127.0.0.1:5555")


def sync_demo():
    c = beat.connect_v2(addr=ADDR, timeout=5.0)
    print("ping:", c.ping())
    c.set(b"greeting", b"hello")
    print("get:", c.get(b"greeting"))
    print("incr:", c.incr(b"visits"))
    print("batch:", c.batch(
        beat.BatchV2().set(b"a", b"1").get(b"a").addset(b"tags", b"x").members(b"tags")))
    host, _, port = ADDR.rpartition(":")
    pool = beat.PoolV2(host, int(port), size=4)
    print("pool:", pool.do(lambda cl: cl.get(b"greeting")))
    pool.close()
    c.close()


async def async_demo():
    c = await beat.AsyncClientV2.connect(addr=ADDR, timeout=5.0)
    await c.set(b"greeting", b"hello-async")
    values = await asyncio.gather(*[c.get(b"greeting") for _ in range(8)])
    print("async concurrent get x8:", values[0], "all same:", len(set(values)) == 1)
    c.close()


if __name__ == "__main__":
    sync_demo()
    asyncio.run(async_demo())
