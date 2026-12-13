"""BEAT Python SDK tests.

Default: in-process mock protocol server (docs/protocol.md subset).
Real server:  BEAT_ADDR=127.0.0.1:5555 python3 -m unittest test_beat -v
mTLS:         BEAT_TLS_ADDR=... BEAT_TLS_CA=... BEAT_TLS_CERT=... \
              BEAT_TLS_KEY=... python3 -m unittest test_beat -v
"""
import asyncio
import os
import socket
import threading
import time
import unittest

import beat
from beat import (AsyncClient, AsyncPool, Batch, BeatTimeout, Client,
                  Closed, InvalidToken, Pool, PoolExhausted, ServerError,
                  aconnect, asubscribe, connect, connect_with_backoff,
                  default_backoff, dial_retryable, kind, subscribe)


# ------------------------------------------------------------ mock server

class MockServer:
    def __init__(self):
        self.strings, self.counters, self.sets, self.expiry = {}, {}, {}, {}
        self.subs = {}  # channel -> set of conns
        self.lock = threading.Lock()
        self.sock = socket.socket()
        self.sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.sock.bind(("127.0.0.1", 0))
        self.sock.listen(64)
        self.port = self.sock.getsockname()[1]
        self.thread = threading.Thread(target=self._accept, daemon=True)
        self.thread.start()

    def _accept(self):
        while True:
            try:
                conn, _ = self.sock.accept()
            except OSError:
                return
            threading.Thread(target=self._serve, args=(conn,), daemon=True).start()

    def _alive(self, key):
        exp = self.expiry.get(key)
        if exp is not None and time.time() >= exp:
            self.strings.pop(key, None); self.counters.pop(key, None)
            self.sets.pop(key, None); self.expiry.pop(key, None)
            return False
        return key in self.strings or key in self.counters or key in self.sets

    def _serve(self, conn):
        f = conn.makefile("rb")
        my_subs = set()
        try:
            for raw in f:
                line = raw.rstrip(b"\r\n")
                if len(line) > 8192:
                    conn.sendall(b"-ERR line too long\n"); return
                parts = line.split(b" ")
                parts = [p for p in parts if p]
                if not parts:
                    conn.sendall(b"-ERR empty command\n"); continue
                cmd, args = parts[0], parts[1:]
                with self.lock:
                    reply = self._exec(conn, my_subs, cmd, args)
                if reply is None:
                    return
                conn.sendall(reply)
        except OSError:
            pass
        finally:
            with self.lock:
                for ch in my_subs:
                    self.subs.get(ch, set()).discard(conn)
            conn.close()

    def _exec(self, conn, my_subs, cmd, args):
        def wrong():
            return b"-ERR wrong number of arguments for " + cmd + b"\n"
        if cmd == b"PING" and not args: return b"+PONG\n"
        if cmd == b"QUIT": return None
        if cmd == b"SET" and len(args) == 2:
            self.strings[args[0]] = args[1]; self.expiry.pop(args[0], None)
            return b"+OK\n"
        if cmd == b"GET" and len(args) == 1:
            self._alive(args[0])
            v = self.strings.get(args[0])
            return b"$-1\n" if v is None else b"$" + v + b"\n"
        if cmd == b"DEL" and len(args) == 1:
            existed = self._alive(args[0])
            self.strings.pop(args[0], None); self.counters.pop(args[0], None)
            self.sets.pop(args[0], None); self.expiry.pop(args[0], None)
            return b":1\n" if existed else b":0\n"
        if cmd in (b"INCR", b"INCRBY", b"DECR") and 1 <= len(args) <= 2:
            delta = 1
            if cmd == b"INCRBY":
                if len(args) != 2: return wrong()
                delta = int(args[1])
            elif cmd == b"DECR":
                delta = -int(args[1]) if len(args) == 2 else -1
                if len(args) == 2 and int(args[1]) < 0:
                    return b"-ERR decrement delta must not be negative\n"
            self._alive(args[0])
            total = self.counters.get(args[0], 0) + delta
            if not (-(1 << 63) <= total <= (1 << 63) - 1):
                return b"-ERR increment or decrement would overflow\n"
            self.counters[args[0]] = total
            return b":" + str(total).encode() + b"\n"
        if cmd == b"ADDSET" and len(args) == 2:
            self._alive(args[0])
            self.sets.setdefault(args[0], set()).add(args[1])
            return b"+OK\n"
        if cmd == b"HASSET" and len(args) == 2:
            self._alive(args[0])
            return b":1\n" if args[1] in self.sets.get(args[0], ()) else b":0\n"
        if cmd == b"DELSET" and len(args) == 2:
            self._alive(args[0])
            s = self.sets.get(args[0], set())
            if args[1] in s:
                s.discard(args[1]); return b":1\n"
            return b":0\n"
        if cmd == b"CARD" and len(args) == 1:
            self._alive(args[0])
            return b":" + str(len(self.sets.get(args[0], ()))).encode() + b"\n"
        if cmd == b"MEMBERS" and len(args) == 1:
            self._alive(args[0])
            members = sorted(self.sets.get(args[0], ()))
            out = [b"*" + str(len(members)).encode() + b"\n"]
            out += [b"$" + m + b"\n" for m in members]
            return b"".join(out)
        if cmd == b"EXPIRE" and len(args) == 2:
            secs = int(args[1])
            if secs < 0 or secs > 2147483647:
                return b"-ERR invalid expire time\n"
            if not self._alive(args[0]): return b":0\n"
            if secs == 0:
                self.strings.pop(args[0], None); self.counters.pop(args[0], None)
                self.sets.pop(args[0], None); self.expiry.pop(args[0], None)
            else:
                self.expiry[args[0]] = time.time() + secs
            return b":1\n"
        if cmd == b"TTL" and len(args) == 1:
            if not self._alive(args[0]): return b":-2\n"
            exp = self.expiry.get(args[0])
            if exp is None: return b":-1\n"
            return b":" + str(max(1, int(exp - time.time()) + 1)).encode() + b"\n"
        if cmd == b"SUBSCRIBE" and len(args) == 1:
            self.subs.setdefault(args[0], set()).add(conn)
            my_subs.add(args[0])
            return b"+OK " + str(len(my_subs)).encode() + b"\n"
        if cmd == b"PUBLISH" and len(args) == 2:
            targets = list(self.subs.get(args[0], ()))
            for t in targets:
                try: t.sendall(b"! " + args[0] + b" " + args[1] + b"\n")
                except OSError: pass
            return b":" + str(len(targets)).encode() + b"\n"
        if cmd in (b"PING", b"SET", b"GET", b"DEL", b"INCR", b"ADDSET",
                   b"HASSET", b"DELSET", b"CARD", b"MEMBERS", b"EXPIRE",
                   b"TTL", b"PUBLISH", b"SUBSCRIBE"):
            return wrong()
        return b"-ERR unknown command\n"

    def close(self):
        self.sock.close()


ADDR = os.environ.get("BEAT_ADDR")
MOCK = None

def endpoint():
    if ADDR:
        host, _, port = ADDR.rpartition(":")
        return host, int(port)
    return "127.0.0.1", MOCK.port

def setUpModule():
    global MOCK
    if not ADDR:
        MOCK = MockServer()

def tearDownModule():
    if MOCK:
        MOCK.close()

PREFIX = f"py{os.getpid()}_".encode()

def k(name):
    return PREFIX + name.encode()


class SyncTest(unittest.TestCase):
    def setUp(self):
        host, port = endpoint()
        self.c = Client(host, port, timeout=5.0)

    def tearDown(self):
        self.c.close()

    def test_basic_ops(self):
        c = self.c
        self.assertTrue(c.ping())
        self.assertTrue(c.set(k("a"), b"hello"))
        self.assertEqual(c.get(k("a")), b"hello")
        self.assertIsNone(c.get(k("missing")))
        self.assertTrue(c.delete(k("a")))
        self.assertFalse(c.delete(k("a")))
        c.delete(k("n"))
        self.assertEqual(c.incr(k("n")), 1)
        self.assertEqual(c.incrby(k("n"), 10), 11)
        self.assertEqual(c.decr(k("n")), 10)
        self.assertEqual(c.decr(k("n"), 3), 7)
        self.assertEqual(c.incrby(k("n"), -7), 0)

    def test_sets(self):
        c = self.c
        c.delete(k("s"))
        self.assertTrue(c.addset(k("s"), b"b"))
        self.assertTrue(c.addset(k("s"), b"a"))
        self.assertTrue(c.hasset(k("s"), b"a"))
        self.assertFalse(c.hasset(k("s"), b"z"))
        self.assertEqual(c.card(k("s")), 2)
        self.assertEqual(c.members(k("s")), [b"a", b"b"])
        self.assertTrue(c.delset(k("s"), b"a"))
        self.assertFalse(c.delset(k("s"), b"a"))
        self.assertEqual(c.members(k("s")), [b"b"])
        self.assertEqual(c.members(k("noset")), [])
        self.assertEqual(c.card(k("noset")), 0)

    def test_expire_ttl(self):
        c = self.c
        c.set(k("e"), b"v")
        self.assertEqual(c.ttl(k("e")), -1)
        self.assertTrue(c.expire(k("e"), 60))
        ttl = c.ttl(k("e"))
        self.assertTrue(1 <= ttl <= 60, ttl)
        self.assertFalse(c.expire(k("missing"), 60))
        self.assertEqual(c.ttl(k("missing")), -2)
        self.assertTrue(c.expire(k("e"), 0))
        self.assertIsNone(c.get(k("e")))

    def test_large_value(self):
        big = b"x" * 4096
        self.assertTrue(self.c.set(k("big"), big))
        self.assertEqual(self.c.get(k("big")), big)

    def test_str_and_decode(self):
        host, port = endpoint()
        with Client(host, port, decode_responses=True) as c:
            self.assertTrue(c.set("pystr", "hello"))
            self.assertEqual(c.get("pystr"), "hello")

    def test_invalid_token_local(self):
        for bad in (b"", b"has space", b"tab\there", b"x" * 257, "héllo"):
            with self.assertRaises(InvalidToken):
                self.c.get(bad)
        with self.assertRaises(InvalidToken):
            self.c.set(k("a"), b"v" * 4097)
        with self.assertRaises(InvalidToken):
            self.c.expire(k("a"), -1)
        with self.assertRaises(InvalidToken):
            self.c.decr(k("a"), -1)
        # Nothing was sent; client still in sync.
        self.assertTrue(self.c.ping())

    def test_server_error(self):
        with self.assertRaises(ServerError) as cm:
            self.c.command("NOSUCHVERB", b"x")
        self.assertEqual(kind(cm.exception), "server")
        self.assertIn("unknown command", cm.exception.server_message)
        self.assertTrue(self.c.ping())  # connection stays open

    def test_pipeline(self):
        c = self.c
        c.delete(k("p"))
        results = c.pipeline([("SET", k("p"), b"1"), ("GET", k("p")),
                              ("INCR", k("pc")), ("NOSUCHVERB",),
                              ("GET", k("p"))])
        self.assertEqual(results[0], True)
        self.assertEqual(results[1], b"1")
        self.assertIsInstance(results[2], int)
        self.assertIsInstance(results[3], ServerError)
        self.assertEqual(results[4], b"1")
        # Invalid token anywhere sends nothing.
        with self.assertRaises(InvalidToken):
            c.pipeline([("SET", k("q"), b"1"), ("GET", b"bad key")])
        self.assertIsNone(c.get(k("q")))

    def test_batch_reuse(self):
        c = self.c
        batch = Batch().set(k("b"), b"v").get(k("b")).ping()
        for _ in range(3):
            self.assertEqual(c.pipeline_batch(batch), [True, b"v", True])
        batch.incr(k("bc"))
        self.assertEqual(len(c.pipeline(batch)), 4)

    def test_pipeline_members(self):
        c = self.c
        c.delete(k("ms")); c.addset(k("ms"), b"a"); c.addset(k("ms"), b"b")
        results = c.pipeline([("MEMBERS", k("ms")), ("CARD", k("ms"))])
        self.assertEqual(results, [[b"a", b"b"], 2])

    def test_pubsub(self):
        host, port = endpoint()
        chan = k("chan")
        sub = subscribe(chan, host, port, timeout=5.0)
        try:
            self.assertGreaterEqual(self.c.publish(chan, b"hello"), 1)
            ch, msg = sub.recv(timeout=5.0)
            self.assertEqual((ch, msg), (chan, b"hello"))
        finally:
            sub.close()

    def test_closed_and_reconnect(self):
        self.c.close()
        with self.assertRaises(Closed):
            self.c.ping()
        self.c.reconnect(default_backoff())
        self.assertTrue(self.c.ping())

    def test_connect_with_backoff_failure(self):
        with self.assertRaises(beat.BeatError) as cm:
            connect_with_backoff("127.0.0.1", 1, backoff=beat.Backoff(attempts=2, initial=0.01),
                                 timeout=0.5)
        self.assertTrue(dial_retryable(cm.exception))


class PoolTest(unittest.TestCase):
    def test_pool(self):
        host, port = endpoint()
        pool = Pool(host, port, size=2, prewarm=1)
        try:
            self.assertEqual(pool.do(lambda c: c.set(k("pool"), b"v")), True)
            with pool.checkout() as c:
                self.assertEqual(c.get(k("pool")), b"v")
                c2 = pool.acquire(timeout=1.0)
                try:
                    with self.assertRaises(PoolExhausted):
                        pool.try_acquire()
                    with self.assertRaises(BeatTimeout):
                        pool.acquire(timeout=0.05)
                finally:
                    pool.release(c2)
        finally:
            pool.close()
        with self.assertRaises(Closed):
            pool.acquire(timeout=0)


class AsyncTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        host, port = endpoint()
        self.c = await aconnect(host, port, timeout=5.0)

    async def asyncTearDown(self):
        self.c.close()

    async def test_basic_and_concurrent(self):
        c = self.c
        self.assertTrue(await c.ping())
        await c.delete(k("an"))
        # 256 concurrent calls on one connection (auto-pipeline).
        results = await asyncio.gather(*[c.incr(k("an")) for _ in range(256)])
        self.assertEqual(sorted(results), list(range(1, 257)))
        await c.set(k("a"), b"v")
        self.assertEqual(await c.get(k("a")), b"v")
        self.assertEqual(await c.members(k("noset")), [])

    async def test_pipeline_and_errors(self):
        c = self.c
        results = await c.pipeline([("SET", k("ap"), b"1"), ("GET", k("ap")),
                                    ("NOSUCHVERB",)])
        self.assertEqual(results[0], True)
        self.assertEqual(results[1], b"1")
        self.assertIsInstance(results[2], ServerError)
        with self.assertRaises(InvalidToken):
            await c.get(b"bad key")
        self.assertTrue(await c.ping())

    async def test_pool(self):
        host, port = endpoint()
        pool = AsyncPool(host, port, size=2)
        try:
            async def work(i):
                async with pool.checkout() as c:
                    return await c.incr(k("apool"))
            await self.c.delete(k("apool"))
            results = await asyncio.gather(*[work(i) for i in range(20)])
            self.assertEqual(sorted(results), list(range(1, 21)))
        finally:
            pool.close()

    async def test_pubsub(self):
        host, port = endpoint()
        chan = k("achan")
        sub = await asubscribe(chan, host, port, timeout=5.0)
        try:
            self.assertGreaterEqual(await self.c.publish(chan, b"hi"), 1)
            ch, msg = await sub.recv(timeout=5.0)
            self.assertEqual((ch, msg), (chan, b"hi"))
        finally:
            sub.close()

    async def test_reconnect_no_replay(self):
        c = self.c
        await c.delete(k("ar"))
        self.assertEqual(await c.incr(k("ar")), 1)
        c.close()
        with self.assertRaises(Closed):
            await c.incr(k("ar"))
        await c.reconnect()
        # The failed INCR was not replayed: next is 2, not 3.
        self.assertEqual(await c.incr(k("ar")), 2)


@unittest.skipUnless(os.environ.get("BEAT_TLS_ADDR"), "no BEAT_TLS_ADDR")
class TLSTest(unittest.TestCase):
    def test_mtls(self):
        host, _, port = os.environ["BEAT_TLS_ADDR"].rpartition(":")
        kw = dict(tls_ca=os.environ["BEAT_TLS_CA"],
                  tls_cert=os.environ.get("BEAT_TLS_CERT"),
                  tls_key=os.environ.get("BEAT_TLS_KEY"), timeout=5.0)
        with Client(host, int(port), **kw) as c:
            self.assertTrue(c.ping())
            self.assertTrue(c.set(k("tls"), b"v"))
            self.assertEqual(c.get(k("tls")), b"v")
        # No client certificate: cannot run commands (failure may land
        # at connect or first op with TLS 1.3).
        with self.assertRaises(beat.BeatError):
            c = Client(host, int(port), tls_ca=kw["tls_ca"], timeout=5.0)
            try:
                c.ping()
            finally:
                c.close()


if __name__ == "__main__":
    unittest.main()
