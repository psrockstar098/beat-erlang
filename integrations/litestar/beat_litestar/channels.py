"""Litestar ``ChannelsBackend`` backed by BEAT pub/sub (protocol v2.2.1)."""

from __future__ import annotations

import asyncio
import logging
from datetime import timedelta
from typing import Any, AsyncGenerator, Iterable

from beat_protocol import AsyncClientV2, BatchV2
from litestar.channels.backends.base import ChannelsBackend

from ._client import make_handle, ttl_ms

__all__ = ("BeatChannelsBackend",)

logger = logging.getLogger(__name__)

# Queue sentinels: end-of-stream on shutdown, and pump failures.
_STOP = object()


class _PumpError:
    __slots__ = ("error",)

    def __init__(self, error: BaseException) -> None:
        self.error = error


class BeatChannelsBackend(ChannelsBackend):
    """BEAT pub/sub channels backend for Litestar's ``ChannelsPlugin``.

    Each backend instance holds one ``AsyncClientV2`` connection;
    publishing from one instance delivers to subscribers on every other
    instance connected to the same BEAT server (and to its own
    subscriptions, like Litestar's memory/Redis backends)::

        backend = BeatChannelsBackend.with_client(
            addr="127.0.0.1:5555", history=100
        )
        plugin = ChannelsPlugin(backend, channels=["news"])

    Channel names are sent to BEAT verbatim by default, so raw BEAT
    publishers/subscribers interoperate. Set ``channel_prefix`` to
    isolate several applications sharing one BEAT server; the prefix is
    stripped again before events reach ``stream_events()``.

    History: BEAT has no list/stream type, so with ``history=N`` the
    backend emulates a capped list in the KV store per channel -- an
    ``INCR`` counter key (``"<history_key_prefix>:hist:<channel>:seq"``)
    assigns each message a sequence number, the payload is stored under
    ``"...:<seq:020d>"``, and the entry falling out of the window is
    deleted in the same BATCH as the publish. That makes a history
    publish cost two round trips (counter, then batch) instead of one,
    and ``get_history`` one ``GET`` + one ``MGET``. Caveats, honestly:

    - With concurrent publishers, sequence (history) order is counter
      order, which can differ from live delivery order.
    - A crash between the counter increment and the batch leaves a gap;
      ``get_history`` skips missing entries. A crash after storing but
      before pruning can leave one extra entry until the next publish.
    - History keys count against BEAT's max key length (1024 bytes by
      default), so very long channel names cannot use history.
    - With ``history=0`` (the default) nothing is stored and
      ``get_history`` raises ``NotImplementedError``, like Litestar's
      Redis pub/sub backend.

    Delivery is BEAT pub/sub delivery: at-most-once to currently
    connected subscribers, per-channel ordered, with server-side push
    queue overflow reported as a gap (logged here as a warning) rather
    than silent loss. Payloads are limited by the server's
    ``max_push_payload`` (256 KiB by default).
    """

    def __init__(
        self,
        client: AsyncClientV2 | None = None,
        *,
        history: int = 0,
        history_ttl: int | timedelta | None = None,
        channel_prefix: str = "",
        history_key_prefix: str = "LITESTAR_CHANNELS",
        addr: str | None = None,
        host: str = "127.0.0.1",
        port: int = 5555,
        handle_client_shutdown: bool | None = None,
        **client_kwargs: Any,
    ) -> None:
        """Initialize ``BeatChannelsBackend``.

        Args:
            client: An existing, already-connected ``AsyncClientV2`` to
                share (e.g. with :class:`~beat_litestar.BeatStore`). If
                omitted, a new client is created for ``addr`` (or
                ``host``/``port``), owned by the backend, and connected
                on ``on_startup`` / first use. Extra keyword arguments
                are forwarded to ``AsyncClientV2``.
            history: Messages kept per channel for ``get_history``.
                ``0`` disables history.
            history_ttl: Optional lifetime for history entries (the
                counter key itself never expires, so sequence numbers
                are never reused while entries may still exist).
            channel_prefix: Prefix prepended to BEAT channel names.
            history_key_prefix: Prefix for history KV keys.
            handle_client_shutdown: Close the client on ``on_shutdown``.
                Defaults to ``True`` for a client the backend created,
                ``False`` for a shared client.
        """
        if isinstance(history, bool) or not isinstance(history, int) or history < 0:
            raise ValueError(f"history must be an int >= 0, got {history!r}")
        if not isinstance(channel_prefix, str):
            raise TypeError("channel_prefix must be a string")
        if not isinstance(history_key_prefix, str) or not history_key_prefix:
            raise ValueError("history_key_prefix must be a non-empty string")
        self._handle = make_handle(
            client,
            addr=addr,
            host=host,
            port=port,
            handle_client_shutdown=handle_client_shutdown,
            client_kwargs=client_kwargs,
        )
        self._history = history
        self._history_ttl_ms = ttl_ms(history_ttl, "history_ttl")
        self._channel_prefix = channel_prefix
        self._history_key_prefix = history_key_prefix
        self._queue: asyncio.Queue[Any] | None = None
        self._subs: dict[str, Any] = {}  # channel -> _AsyncSubscription
        self._pumps: dict[str, asyncio.Task[None]] = {}

    @classmethod
    def with_client(
        cls, addr: str = "127.0.0.1:5555", **kwargs: Any
    ) -> BeatChannelsBackend:
        """Create a backend with its own ``AsyncClientV2`` for ``addr``."""
        return cls(addr=addr, **kwargs)

    @property
    def client(self) -> AsyncClientV2:
        """The underlying BEAT client."""
        return self._handle.client

    # -- lifecycle -----------------------------------------------------

    async def on_startup(self) -> None:
        """Create the event queue and fail fast if BEAT is unreachable."""
        self._ensure_queue()
        await self._handle.ensure_connected()
        await self._handle.client.ping()

    async def on_shutdown(self) -> None:
        """Stop pumps/subscriptions, end ``stream_events``, close if owned."""
        channels = list(self._subs)
        if channels:
            await self.unsubscribe(channels)
        if self._queue is not None:
            self._queue.put_nowait(_STOP)
            self._queue = None
        await self._handle.close()

    def _ensure_queue(self) -> asyncio.Queue[Any]:
        if self._queue is None:
            self._queue = asyncio.Queue()
        return self._queue

    # -- publish --------------------------------------------------------

    def _wire_channel(self, channel: str) -> str:
        if not isinstance(channel, str) or not channel:
            raise ValueError(f"channel must be a non-empty string, got {channel!r}")
        return self._channel_prefix + channel

    async def publish(self, data: bytes, channels: Iterable[str]) -> None:
        """Publish ``data`` to every channel in ``channels`` (deduplicated)."""
        if isinstance(data, (bytearray, memoryview)):
            data = bytes(data)
        elif not isinstance(data, bytes):
            raise TypeError(f"data must be bytes, got {type(data).__name__}")
        unique = list(dict.fromkeys(channels))
        if not unique:
            return
        if not self._handle.started:
            await self._handle.ensure_connected()
        if self._history:
            for channel in unique:
                await self._publish_with_history(data, channel)
        elif len(unique) == 1:
            await self._handle.client.publish(self._wire_channel(unique[0]), data)
        else:
            batch = BatchV2()
            for channel in unique:
                batch.publish(self._wire_channel(channel), data)
            (await self._handle.client.batch(batch)).values()

    def _history_counter_key(self, wire_channel: str) -> str:
        # History follows channel_prefix isolation: keys are built from
        # the wire channel name, not the application-level name.
        return f"{self._history_key_prefix}:hist:{wire_channel}:seq"

    def _history_entry_key(self, wire_channel: str, seq: int) -> str:
        return f"{self._history_key_prefix}:hist:{wire_channel}:{seq:020d}"

    async def _publish_with_history(self, data: bytes, channel: str) -> None:
        channel = self._wire_channel(channel)
        seq = await self._handle.client.incr(self._history_counter_key(channel))
        batch = BatchV2()
        entry_key = self._history_entry_key(channel, seq)
        if self._history_ttl_ms is None:
            batch.set(entry_key, data)
        else:
            batch.setex(entry_key, self._history_ttl_ms, data)
        if seq > self._history:
            batch.delete(self._history_entry_key(channel, seq - self._history))
        batch.publish(channel, data)
        (await self._handle.client.batch(batch)).values()

    async def get_history(
        self, channel: str, limit: int | None = None
    ) -> list[bytes]:
        """Return up to ``limit`` recent messages for ``channel``, oldest first.

        ``limit=None`` returns the whole retained window; ``limit=0``
        returns ``[]``. Raises ``NotImplementedError`` when history is
        disabled (``history=0``).
        """
        if not self._history:
            raise NotImplementedError(
                "history is disabled for this backend (history=0); "
                "construct BeatChannelsBackend(history=N) to retain messages"
            )
        if limit is not None:
            if isinstance(limit, bool) or not isinstance(limit, int):
                raise TypeError(f"limit must be an int or None, got {limit!r}")
            if limit < 0:
                raise ValueError(f"limit must be >= 0, got {limit}")
            if limit == 0:
                return []
        if not self._handle.started:
            await self._handle.ensure_connected()
        channel = self._wire_channel(channel)
        raw_counter = await self._handle.client.get(self._history_counter_key(channel))
        if raw_counter is None:
            return []
        latest = int(raw_counter)
        count = self._history if limit is None else min(limit, self._history)
        first = max(1, latest - count + 1)
        if first > latest:
            return []
        keys = [self._history_entry_key(channel, seq) for seq in range(first, latest + 1)]
        values = await self._handle.client.get_many(keys)
        return [value for value in values if value is not None]

    # -- subscribe ------------------------------------------------------

    async def subscribe(self, channels: Iterable[str]) -> None:
        """Start listening on ``channels``. Already-subscribed is a no-op."""
        self._ensure_queue()
        if not self._handle.started:
            await self._handle.ensure_connected()
        added: list[str] = []
        try:
            for channel in dict.fromkeys(channels):
                if channel in self._subs:
                    continue
                sub = await self._handle.client.subscribe(self._wire_channel(channel))
                self._subs[channel] = sub
                added.append(channel)
                self._pumps[channel] = asyncio.create_task(
                    self._pump(channel, sub), name=f"beat-channels:{channel}"
                )
        except BaseException:
            if added:
                await self.unsubscribe(added)
            raise

    async def unsubscribe(self, channels: Iterable[str]) -> None:
        """Stop listening on ``channels``. Unknown channels are a no-op."""
        for channel in dict.fromkeys(channels):
            sub = self._subs.pop(channel, None)
            pump = self._pumps.pop(channel, None)
            if pump is not None:
                pump.cancel()
                await asyncio.gather(pump, return_exceptions=True)
            if sub is not None:
                await sub.close()

    async def _pump(self, channel: str, sub: Any) -> None:
        queue = self._ensure_queue()
        try:
            async for message in sub:
                if message.get("gap"):
                    logger.warning(
                        "BEAT push gap on channel %r: messages were dropped "
                        "by the server push queue",
                        channel,
                    )
                if channel in self._subs:
                    queue.put_nowait((channel, message["message"]))
        except asyncio.CancelledError:
            raise
        except Exception as error:  # connection lost etc: surface in stream
            if channel in self._subs:
                queue.put_nowait(_PumpError(error))

    async def stream_events(self) -> AsyncGenerator[tuple[str, bytes], None]:
        """Yield ``(channel, data)`` for subscribed channels as they arrive.

        Waits quietly before the first ``subscribe()`` (the plugin starts
        this stream before subscribing its declared channels) and ends
        on ``on_shutdown()``.
        """
        queue = self._ensure_queue()
        while True:
            item = await queue.get()
            if item is _STOP:
                return
            if isinstance(item, _PumpError):
                raise item.error
            channel, data = item
            # A message queued just before unsubscribe must not leak out.
            if channel in self._subs:
                yield channel, data
