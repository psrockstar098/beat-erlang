"""Tests for beat_litestar against a real beat-zig server.

Run from integrations/litestar/:

    python -m unittest discover -s tests -v

The suite spawns ``zig/zig-out/bin/beat-zig --no-wal`` on a free port
(override with BEAT_BIN), or uses an already-running server when
BEAT_ADDR=host:port is set. Every test uses a unique namespace/channel
prefix, so it is safe against a shared server. The Litestar-app test
additionally needs httpx (Litestar's TestClient) and is skipped without
it. No pytest required.
"""

from __future__ import annotations

import asyncio
import os
import socket
import subprocess
import sys
import unittest
import uuid
from datetime import timedelta
from pathlib import Path

_HERE = Path(__file__).resolve().parent
_LITESTAR_DIR = _HERE.parent
_REPO = _LITESTAR_DIR.parent.parent
for _path in (_LITESTAR_DIR, _REPO / "sdk" / "python"):
    if str(_path) not in sys.path:
        sys.path.insert(0, str(_path))

from beat_protocol import AsyncClientV2  # noqa: E402
from litestar.channels.backends.base import ChannelsBackend  # noqa: E402
from litestar.exceptions import ImproperlyConfiguredException  # noqa: E402
from litestar.stores.base import NamespacedStore  # noqa: E402

from beat_litestar import BeatChannelsBackend, BeatStore  # noqa: E402

ADDR: str | None = None
_SERVER: subprocess.Popen | None = None


def setUpModule() -> None:
    global ADDR, _SERVER
    ADDR = os.environ.get("BEAT_ADDR")
    if ADDR:
        return
    binary = Path(
        os.environ.get("BEAT_BIN", _REPO / "zig" / "zig-out" / "bin" / "beat-zig")
    )
    if not binary.exists():
        raise unittest.SkipTest(
            f"beat-zig binary not found at {binary}; build it or set "
            "BEAT_ADDR/BEAT_BIN"
        )
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
    _SERVER = subprocess.Popen(
        [str(binary), "--port", str(port), "--no-wal"],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    ADDR = f"127.0.0.1:{port}"
    import time

    end = time.monotonic() + 10
    while time.monotonic() < end:
        if _SERVER.poll() is not None:
            raise RuntimeError(f"beat-zig exited early with {_SERVER.returncode}")
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.25):
                return
        except OSError:
            time.sleep(0.05)
    raise RuntimeError("beat-zig did not start listening in 10s")


def tearDownModule() -> None:
    if _SERVER is not None:
        _SERVER.terminate()
        try:
            _SERVER.wait(timeout=5)
        except subprocess.TimeoutExpired:
            _SERVER.kill()


def unique(tag: str) -> str:
    return f"test-{tag}-{uuid.uuid4().hex[:12]}"


class StoreTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.client = await AsyncClientV2.connect(addr=ADDR, timeout=5)
        self.namespace = unique("store")
        self.store = BeatStore(self.client, namespace=self.namespace)

    async def asyncTearDown(self) -> None:
        await self.store.delete_all()
        await self.client.close()

    def test_subclasses_real_abcs(self) -> None:
        self.assertTrue(issubclass(BeatStore, NamespacedStore))
        self.assertTrue(issubclass(BeatChannelsBackend, ChannelsBackend))

    async def test_crud_binary_and_empty(self) -> None:
        store = self.store
        self.assertIsNone(await store.get("missing"))
        self.assertFalse(await store.exists("missing"))
        await store.set("greeting", "hello")
        self.assertEqual(await store.get("greeting"), b"hello")
        self.assertTrue(await store.exists("greeting"))
        await store.set("blob", b"\x00\xff\xfe")
        self.assertEqual(await store.get("blob"), b"\x00\xff\xfe")
        await store.set("empty", b"")
        self.assertEqual(await store.get("empty"), b"")
        self.assertTrue(await store.exists("empty"))
        await store.set("greeting", b"overwritten")
        self.assertEqual(await store.get("greeting"), b"overwritten")
        await store.delete("greeting")
        self.assertIsNone(await store.get("greeting"))
        await store.delete("greeting")  # missing delete is a no-op
        with self.assertRaises(TypeError):
            await store.set("bad", 123)  # type: ignore[arg-type]
        with self.assertRaises(ValueError):
            await store.set("", b"x")

    async def test_ttl_and_expires_in(self) -> None:
        store = self.store
        self.assertIsNone(await store.expires_in("missing"))
        await store.set("forever", b"v")
        self.assertIsNone(await store.expires_in("forever"))
        await store.set("ten", b"v", expires_in=10)
        remaining = await store.expires_in("ten")
        self.assertIsNotNone(remaining)
        self.assertTrue(9 <= remaining <= 10, remaining)
        await store.set("delta", b"v", expires_in=timedelta(seconds=10))
        self.assertTrue(9 <= (await store.expires_in("delta")) <= 10)
        # expires_in=0 means no expiry, matching MemoryStore.
        await store.set("zero", b"v", expires_in=0)
        self.assertIsNone(await store.expires_in("zero"))
        with self.assertRaises(ValueError):
            await store.set("neg", b"v", expires_in=-1)
        # A plain set clears a previous expiry.
        await store.set("ten", b"v2")
        self.assertIsNone(await store.expires_in("ten"))
        # Real expiry.
        await store.set("short", b"v", expires_in=timedelta(milliseconds=300))
        self.assertEqual(await store.get("short"), b"v")
        await asyncio.sleep(0.5)
        self.assertIsNone(await store.get("short"))
        self.assertFalse(await store.exists("short"))
        self.assertIsNone(await store.expires_in("short"))

    async def test_get_renew_for(self) -> None:
        store = self.store
        await store.set("session", b"data", expires_in=timedelta(milliseconds=400))
        await asyncio.sleep(0.2)
        self.assertEqual(await store.get("session", renew_for=10), b"data")
        self.assertGreater(await store.expires_in("session"), 5)
        # No-expiry keys are not given one by renew_for.
        await store.set("forever", b"v")
        self.assertEqual(await store.get("forever", renew_for=10), b"v")
        self.assertIsNone(await store.expires_in("forever"))
        self.assertIsNone(await store.get("missing", renew_for=10))

    async def test_namespace_isolation_and_delete_all(self) -> None:
        parent = self.store
        child = parent.with_namespace("sessions")
        sibling = BeatStore(self.client, namespace=unique("sibling"))
        try:
            await parent.set("k", b"parent")
            await child.set("k", b"child")
            await sibling.set("k", b"sibling")
            self.assertEqual(await parent.get("k"), b"parent")
            self.assertEqual(await child.get("k"), b"child")
            # Child delete_all leaves parent and sibling alone.
            await child.delete_all()
            self.assertIsNone(await child.get("k"))
            self.assertEqual(await parent.get("k"), b"parent")
            # Parent delete_all removes parent + children, not siblings.
            await child.set("k2", b"child2")
            for i in range(50):
                await parent.set(f"bulk-{i}", b"v")
            await parent.delete_all()
            self.assertIsNone(await parent.get("k"))
            self.assertIsNone(await child.get("k2"))
            self.assertIsNone(await parent.get("bulk-49"))
            self.assertEqual(await sibling.get("k"), b"sibling")
        finally:
            await sibling.delete_all()

    async def test_no_namespace_delete_all_unavailable(self) -> None:
        store = BeatStore(self.client, namespace=None)
        key = unique("raw")
        await store.set(key, b"v")
        self.assertEqual(await self.client.get(key), b"v")  # stored verbatim
        with self.assertRaises(ImproperlyConfiguredException):
            await store.delete_all()
        await store.delete(key)

    async def test_child_namespace_first_use_connects_owned_client(self) -> None:
        # The child shares the parent's lazy connection handle, so using
        # the child before the parent still connects exactly once.
        parent = BeatStore.with_client(addr=ADDR, namespace=unique("lazy"))
        child = parent.with_namespace("sessions")
        await child.set("k", b"v")
        self.assertEqual(await parent.with_namespace("sessions").get("k"), b"v")
        await child.close()  # child never closes the shared client
        self.assertFalse(parent.client.closed)
        await parent.delete_all()
        await parent.close()
        self.assertTrue(parent.client.closed)
        # A closed owned store reconnects on next use.
        await parent.set("k", b"again")
        self.assertEqual(await parent.get("k"), b"again")
        await parent.delete_all()
        await parent.close()

    async def test_concurrent_ops_one_connection(self) -> None:
        store = self.store
        await asyncio.gather(
            *[store.set(f"c-{i}", str(i).encode()) for i in range(64)]
        )
        values = await asyncio.gather(*[store.get(f"c-{i}") for i in range(64)])
        self.assertEqual(values, [str(i).encode() for i in range(64)])

    async def test_owned_vs_shared_client_shutdown(self) -> None:
        owned = BeatStore.with_client(addr=ADDR, namespace=unique("owned"))
        await owned.set("k", b"v")
        async with owned:
            pass
        self.assertTrue(owned.client.closed)
        # A shared client survives the store's context exit by default.
        async with self.store:
            pass
        self.assertFalse(self.client.closed)
        self.assertEqual(await self.store.get("anything"), None)


class ChannelsTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.prefix = unique("chan") + ":"
        self.backends: list[BeatChannelsBackend] = []

    async def asyncTearDown(self) -> None:
        for backend in self.backends:
            await backend.on_shutdown()

    def backend(self, **kwargs) -> BeatChannelsBackend:
        backend = BeatChannelsBackend.with_client(
            addr=ADDR, channel_prefix=self.prefix, **kwargs
        )
        self.backends.append(backend)
        return backend

    async def next_event(self, backend: BeatChannelsBackend):
        stream = backend.stream_events()
        try:
            return await asyncio.wait_for(stream.__anext__(), timeout=5)
        finally:
            await stream.aclose()

    async def test_publish_subscribe_across_instances(self) -> None:
        publisher = self.backend()
        subscriber = self.backend()
        await publisher.on_startup()
        await subscriber.on_startup()
        await subscriber.subscribe(["news"])
        await publisher.publish(b"hello\x00world", ["news"])
        channel, data = await self.next_event(subscriber)
        self.assertEqual(channel, "news")  # prefix stripped
        self.assertEqual(data, b"hello\x00world")
        # Own subscriptions receive own publishes too.
        await publisher.subscribe(["news"])
        await publisher.publish(b"self", ["news"])
        self.assertEqual(await self.next_event(publisher), ("news", b"self"))
        self.assertEqual(await self.next_event(subscriber), ("news", b"self"))

    async def test_stream_waits_for_subscribe(self) -> None:
        # The plugin starts stream_events() before subscribing channels.
        backend = self.backend()
        await backend.on_startup()
        stream = backend.stream_events()
        pending = asyncio.create_task(stream.__anext__())
        await asyncio.sleep(0.05)
        self.assertFalse(pending.done())
        await backend.subscribe(["late"])
        await backend.publish(b"now", ["late"])
        self.assertEqual(await asyncio.wait_for(pending, timeout=5), ("late", b"now"))
        await stream.aclose()

    async def test_multi_channel_and_dedup(self) -> None:
        backend = self.backend()
        await backend.on_startup()
        await backend.subscribe(["a", "b"])
        await backend.publish(b"both", ["a", "b", "a"])  # duplicate deduped
        events = {await self.next_event(backend), await self.next_event(backend)}
        self.assertEqual(events, {("a", b"both"), ("b", b"both")})
        await backend.publish(b"nobody", [])  # no-op
        with self.assertRaises(TypeError):
            await backend.publish("text", ["a"])  # type: ignore[arg-type]

    async def test_unsubscribe_stops_delivery(self) -> None:
        publisher = self.backend()
        subscriber = self.backend()
        await publisher.on_startup()
        await subscriber.on_startup()
        await subscriber.subscribe(["gone", "kept"])
        await subscriber.unsubscribe(["gone"])
        await publisher.publish(b"lost", ["gone"])
        await publisher.publish(b"delivered", ["kept"])
        # If "lost" were delivered it would arrive before "delivered".
        self.assertEqual(await self.next_event(subscriber), ("kept", b"delivered"))
        await subscriber.unsubscribe(["never-subscribed"])  # no-op

    async def test_history_disabled_raises(self) -> None:
        backend = self.backend()
        await backend.on_startup()
        await backend.publish(b"x", ["news"])
        with self.assertRaises(NotImplementedError):
            await backend.get_history("news")

    async def test_history_window_across_instances(self) -> None:
        key_prefix = unique("hist")
        publisher = self.backend(history=3, history_key_prefix=key_prefix)
        reader = self.backend(history=3, history_key_prefix=key_prefix)
        await publisher.on_startup()
        await reader.on_startup()
        self.assertEqual(await reader.get_history("news"), [])
        for i in range(5):
            await publisher.publish(f"msg-{i}".encode(), ["news"])
        self.assertEqual(
            await reader.get_history("news"), [b"msg-2", b"msg-3", b"msg-4"]
        )
        self.assertEqual(await reader.get_history("news", limit=2), [b"msg-3", b"msg-4"])
        self.assertEqual(await reader.get_history("news", limit=0), [])
        self.assertEqual(await reader.get_history("unknown"), [])
        with self.assertRaises(ValueError):
            await reader.get_history("news", limit=-1)
        # History is per-channel.
        await publisher.publish(b"other", ["sports"])
        self.assertEqual(await reader.get_history("sports"), [b"other"])
        self.assertEqual(
            await reader.get_history("news"), [b"msg-2", b"msg-3", b"msg-4"]
        )

    async def test_history_ttl_expires_entries(self) -> None:
        backend = self.backend(
            history=10,
            history_ttl=timedelta(milliseconds=300),
            history_key_prefix=unique("histttl"),
        )
        await backend.on_startup()
        await backend.publish(b"ephemeral", ["news"])
        self.assertEqual(await backend.get_history("news"), [b"ephemeral"])
        await asyncio.sleep(0.5)
        self.assertEqual(await backend.get_history("news"), [])

    async def test_shutdown_ends_stream_and_closes_owned_client(self) -> None:
        backend = self.backend()
        await backend.on_startup()
        await backend.subscribe(["news"])
        stream = backend.stream_events()
        pending = asyncio.create_task(stream.__anext__())
        await asyncio.sleep(0.05)
        await backend.on_shutdown()
        with self.assertRaises(StopAsyncIteration):
            await asyncio.wait_for(pending, timeout=5)
        await stream.aclose()
        self.assertTrue(backend.client.closed)
        self.backends.remove(backend)  # already shut down


class LitestarAppTests(unittest.TestCase):
    def test_app_with_store_and_channels_plugin(self) -> None:
        try:
            from litestar import Litestar, get
            from litestar.channels import ChannelsPlugin
            from litestar.testing import TestClient
        except ImportError as error:  # httpx missing for TestClient
            self.skipTest(f"Litestar TestClient unavailable: {error}")

        store = BeatStore.with_client(addr=ADDR, namespace=unique("app"))
        backend = BeatChannelsBackend.with_client(
            addr=ADDR, history=10, channel_prefix=unique("appchan") + ":"
        )

        @get("/roundtrip")
        async def roundtrip() -> dict:
            await store.set("visits", b"1", expires_in=60)
            value = await store.get("visits")
            await backend.publish(b"ping", ["news"])
            history = await backend.get_history("news")
            return {
                "value": value.decode() if value else None,
                "history": [entry.decode() for entry in history],
            }

        app = Litestar(
            route_handlers=[roundtrip],
            stores={"default": store},
            plugins=[ChannelsPlugin(backend, channels=["news"])],
        )
        self.assertIs(app.stores.get("default"), store)
        with TestClient(app) as client:
            response = client.get("/roundtrip")
            self.assertEqual(response.status_code, 200, response.text)
            self.assertEqual(
                response.json(), {"value": "1", "history": ["ping"]}
            )
        # Lifespan shutdown closed the plugin backend's owned client.
        self.assertTrue(backend.client.closed)

    def test_websocket_route_history_and_live(self) -> None:
        try:
            from litestar import Litestar, get
            from litestar.channels import ChannelsPlugin
            from litestar.params import FromPath
            from litestar.testing import TestClient
        except ImportError as error:
            self.skipTest(f"Litestar TestClient unavailable: {error}")

        backend = BeatChannelsBackend.with_client(
            addr=ADDR,
            history=5,
            channel_prefix=unique("ws") + ":",
            history_key_prefix=unique("wshist"),
        )
        plugin = ChannelsPlugin(
            backend,
            channels=["news"],
            create_ws_route_handlers=True,
            ws_handler_base_path="/ws/",
            ws_handler_send_history=5,
        )

        @get("/publish/{msg:str}")
        async def publish(msg: FromPath[str]) -> dict:
            await backend.publish(msg.encode(), ["news"])
            return {"ok": True}

        app = Litestar(route_handlers=[publish], plugins=[plugin])
        with TestClient(app) as client:
            self.assertEqual(client.get("/publish/old-news").status_code, 200)
            with client.websocket_connect("/ws/news") as websocket:
                self.assertEqual(websocket.receive_text(), "old-news")
                self.assertEqual(
                    client.get("/publish/live-news").status_code, 200
                )
                self.assertEqual(websocket.receive_text(), "live-news")
        self.assertTrue(backend.client.closed)


if __name__ == "__main__":
    unittest.main()
