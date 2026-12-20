"""Litestar ``Store`` backed by BEAT (protocol v2.2.1)."""

from __future__ import annotations

import math
from datetime import timedelta
from typing import TYPE_CHECKING, Any

from beat_protocol import AsyncClientV2, BatchV2
from litestar.exceptions import ImproperlyConfiguredException
from litestar.stores.base import NamespacedStore

from ._client import ClientHandle, make_handle, ttl_ms

if TYPE_CHECKING:
    from types import TracebackType

__all__ = ("BeatStore",)

# Keys deleted per BATCH envelope in delete_all(). 512 keys of at most
# 1024 bytes stay far below the server's max_batch_ops (10000) and
# max frame body, while still amortising round trips.
_DELETE_CHUNK = 512


class BeatStore(NamespacedStore):
    """BEAT-backed Litestar store: sessions, response cache, rate limits.

    One ``AsyncClientV2`` connection is multiplexed across concurrent
    tasks, so a single store instance is safe to share application-wide.
    Pass an existing client to share the connection with
    :class:`~beat_litestar.BeatChannelsBackend`, or let the store create
    (and own) one::

        store = BeatStore.with_client(addr="127.0.0.1:5555")
        app = Litestar(stores={"default": store}, ...)

    Namespacing mirrors Litestar's ``RedisStore``: keys are stored as
    ``"<namespace>:<key>"`` (default namespace ``"LITESTAR"``) and
    ``with_namespace("sessions")`` nests as ``"LITESTAR:sessions:<key>"``,
    so a parent ``delete_all()`` also removes child namespaces while
    sibling namespaces stay isolated. Passing ``namespace=None``
    disables prefixing and makes ``delete_all()`` unavailable. Note the
    usual prefix-store aliasing: a parent-namespace key literally named
    ``"sessions:x"`` is the same BEAT key as ``"x"`` in the ``sessions``
    child namespace.

    Semantics notes:

    - ``exists``/``expires_in`` use BEAT's ``TTL`` op (``-2`` missing,
      ``-1`` no expiry, otherwise milliseconds left), so they never
      transfer the value. ``expires_in`` returns whole seconds rounded
      up, or ``None`` for a missing key or a key with no expiry, per
      the ``Store`` ABC (Litestar's Redis/Memory stores return ``-1``
      for no-expiry instead).
    - ``get(renew_for=...)`` fetches value+TTL in one BATCH, then issues
      ``EXPIRE`` only if the key actually had an expiry. BEAT has no
      Lua/CAS, so unlike ``RedisStore`` this is not atomic: a concurrent
      overwrite between the two steps could receive the renewed TTL.
    - ``delete_all()`` is ``SCAN`` by namespace prefix followed by
      batched deletes. It is not atomic: keys written after the scan
      survive, and the matching key list is held in memory.
    - BEAT limits apply to the full prefixed key (1024 bytes by
      default) and value (1 MiB by default); violations raise
      ``beat_protocol.BeatV2Error`` from the SDK/server.
    """

    __slots__ = ("_close_on_exit", "_handle", "_prefix")

    def __init__(
        self,
        client: AsyncClientV2 | None = None,
        namespace: str | None = "LITESTAR",
        *,
        addr: str | None = None,
        host: str = "127.0.0.1",
        port: int = 5555,
        handle_client_shutdown: bool | None = None,
        _handle: ClientHandle | None = None,
        _close_on_exit: bool | None = None,
        **client_kwargs: Any,
    ) -> None:
        """Initialize ``BeatStore``.

        Args:
            client: An existing, already-connected ``AsyncClientV2`` to
                share (``await AsyncClientV2.connect(...)``). If omitted,
                a new client is created for ``addr`` (or ``host``/``port``),
                owned by the store, and connected lazily on first use.
                Extra keyword arguments are forwarded to
                ``AsyncClientV2`` (``timeout``, TLS options,
                ``auth_token``, ...).
            namespace: Key prefix simulating a namespace. ``None``
                disables namespacing and ``delete_all()``.
            addr: ``"host:port"`` of the BEAT server.
            handle_client_shutdown: Close the client on ``__aexit__`` /
                :meth:`close`. Defaults to ``True`` for a client the
                store created, ``False`` for a shared client.
        """
        if namespace is not None and (not isinstance(namespace, str) or not namespace):
            raise ValueError("namespace must be a non-empty string or None")
        self._handle = _handle or make_handle(
            client,
            addr=addr,
            host=host,
            port=port,
            handle_client_shutdown=handle_client_shutdown,
            client_kwargs=client_kwargs,
        )
        self._close_on_exit = (
            self._handle.owns if _close_on_exit is None else _close_on_exit
        )
        self.namespace: str | None = namespace
        self._prefix = f"{namespace}:" if namespace else ""

    @classmethod
    def with_client(
        cls,
        addr: str = "127.0.0.1:5555",
        *,
        namespace: str | None = "LITESTAR",
        **client_kwargs: Any,
    ) -> BeatStore:
        """Create a store with its own ``AsyncClientV2`` for ``addr``."""
        return cls(namespace=namespace, addr=addr, **client_kwargs)

    @property
    def client(self) -> AsyncClientV2:
        """The underlying BEAT client (share it with the channels backend)."""
        return self._handle.client

    @property
    def handle_client_shutdown(self) -> bool:
        return self._close_on_exit

    def with_namespace(self, namespace: str) -> BeatStore:
        """Return a store in a child namespace, sharing the connection.

        The child never closes the shared client; the parent (or whoever
        created the client) owns its shutdown.
        """
        if not isinstance(namespace, str) or not namespace:
            raise ValueError("namespace must be a non-empty string")
        child = f"{self.namespace}:{namespace}" if self.namespace else namespace
        return type(self)(namespace=child, _handle=self._handle, _close_on_exit=False)

    def _make_key(self, key: str) -> str:
        if not isinstance(key, str) or not key:
            raise ValueError(f"key must be a non-empty string, got {key!r}")
        return self._prefix + key

    async def set(
        self, key: str, value: str | bytes, expires_in: int | timedelta | None = None
    ) -> None:
        """Set ``value`` for ``key``, optionally expiring after ``expires_in``.

        A plain set clears any previous expiry (BEAT ``SET`` semantics).
        ``expires_in=0`` means no expiry, matching ``MemoryStore``.
        """
        if isinstance(value, str):
            value = value.encode("utf-8")
        elif isinstance(value, (bytearray, memoryview)):
            value = bytes(value)
        elif not isinstance(value, bytes):
            raise TypeError(
                f"value must be str or bytes, got {type(value).__name__}"
            )
        ms = ttl_ms(expires_in)
        full_key = self._make_key(key)
        if not self._handle.started:
            await self._handle.ensure_connected()
        if ms is None:
            await self._handle.client.set(full_key, value)
        else:
            await self._handle.client.setex(full_key, ms, value)

    async def get(
        self, key: str, renew_for: int | timedelta | None = None
    ) -> bytes | None:
        """Get the value for ``key``, or ``None`` if missing/expired.

        With ``renew_for``, a key that had an expiry gets a fresh
        ``renew_for`` lifetime; a key without expiry is left alone.
        """
        full_key = self._make_key(key)
        renew_ms = ttl_ms(renew_for, "renew_for")
        if not self._handle.started:
            await self._handle.ensure_connected()
        if renew_ms is None:
            return await self._handle.client.get(full_key)
        value, remaining_ms = (
            await self._handle.client.batch(BatchV2().get(full_key).ttl(full_key))
        ).values()
        if value is not None and remaining_ms is not None and remaining_ms >= 0:
            await self._handle.client.expire(full_key, renew_ms)
        return value

    async def delete(self, key: str) -> None:
        """Delete ``key``. A missing key is a no-op."""
        if not self._handle.started:
            await self._handle.ensure_connected()
        await self._handle.client.delete(self._make_key(key))

    async def delete_all(self) -> None:
        """Delete every key in this namespace, including child namespaces.

        Raises:
            ImproperlyConfiguredException: If no namespace was configured.
        """
        if not self.namespace:
            raise ImproperlyConfiguredException(
                "Cannot perform delete operation: No namespace configured"
            )
        if not self._handle.started:
            await self._handle.ensure_connected()
        keys = await self._handle.client.scan(self._prefix)
        for start in range(0, len(keys), _DELETE_CHUNK):
            batch = BatchV2()
            for key in keys[start : start + _DELETE_CHUNK]:
                batch.delete(key)
            (await self._handle.client.batch(batch)).values()

    async def exists(self, key: str) -> bool:
        """Return whether ``key`` exists (via ``TTL``, value not transferred)."""
        if not self._handle.started:
            await self._handle.ensure_connected()
        return await self._handle.client.ttl(self._make_key(key)) != -2

    async def expires_in(self, key: str) -> int | None:
        """Seconds until ``key`` expires (rounded up).

        ``None`` if the key does not exist or has no expiry.
        """
        if not self._handle.started:
            await self._handle.ensure_connected()
        remaining_ms = await self._handle.client.ttl(self._make_key(key))
        if remaining_ms is None or remaining_ms < 0:
            return None
        return math.ceil(remaining_ms / 1000)

    async def close(self) -> None:
        """Close the BEAT client if this store owns it.

        A later operation reconnects an owned client, so a closed store
        can be reused (e.g. across application restarts in tests).
        """
        if self._close_on_exit:
            await self._handle.close()

    async def __aenter__(self) -> BeatStore:
        await self._handle.ensure_connected()
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        await self.close()
