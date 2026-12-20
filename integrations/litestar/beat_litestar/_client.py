"""Shared client construction for the BEAT Litestar adapter."""

from __future__ import annotations

import asyncio
import math
from datetime import timedelta
from typing import Any

from beat_protocol import AsyncClientV2


class ClientHandle:
    """An ``AsyncClientV2`` plus who owns connecting/closing it.

    ``AsyncClientV2()`` starts closed and refuses operations until it has
    dialed (``await AsyncClientV2.connect(...)`` or ``reconnect()``), so
    a client created by the adapter is connected lazily on first use --
    Litestar applications are usually constructed outside an event loop,
    where no connection can be opened yet. A client passed in by the
    user is assumed to be connected already and is not closed unless
    ``handle_client_shutdown=True``.
    """

    __slots__ = ("client", "owns", "started", "_lock")

    def __init__(self, client: AsyncClientV2, *, owns: bool, started: bool) -> None:
        self.client = client
        self.owns = owns
        self.started = started
        self._lock: asyncio.Lock | None = None

    async def ensure_connected(self) -> None:
        if self.started:
            return
        if self._lock is None:
            self._lock = asyncio.Lock()
        async with self._lock:
            if not self.started:
                await self.client.reconnect()
                self.started = True

    async def close(self) -> None:
        if self.owns and self.started:
            self.started = False
            await self.client.close()


def make_handle(
    client: AsyncClientV2 | None,
    *,
    addr: str | None,
    host: str,
    port: int,
    handle_client_shutdown: bool | None,
    client_kwargs: dict[str, Any],
) -> ClientHandle:
    if client is not None:
        if addr is not None or client_kwargs:
            raise ValueError(
                "pass either an existing client or addr/client options, not both"
            )
        return ClientHandle(
            client, owns=bool(handle_client_shutdown), started=True
        )
    client = AsyncClientV2(addr=addr or f"{host}:{port}", **client_kwargs)
    return ClientHandle(
        client,
        owns=True if handle_client_shutdown is None else handle_client_shutdown,
        started=False,
    )


def ttl_ms(expires_in: int | timedelta | None, what: str = "expires_in") -> int | None:
    """Convert a Litestar expiry to BEAT milliseconds.

    ``None`` and ``0`` mean "no expiry" (matching Litestar's
    ``MemoryStore``, where a falsy ``expires_in`` stores no expiry).
    Negative values are rejected instead of silently storing an
    already-expired key. Sub-second timedeltas are rounded up so a
    requested lifetime is never shortened.
    """
    if expires_in is None:
        return None
    if isinstance(expires_in, bool) or not isinstance(expires_in, (int, timedelta)):
        raise TypeError(
            f"{what} must be int seconds, timedelta, or None, "
            f"got {type(expires_in).__name__}"
        )
    seconds = (
        expires_in.total_seconds()
        if isinstance(expires_in, timedelta)
        else float(expires_in)
    )
    if seconds < 0:
        raise ValueError(f"{what} must not be negative, got {expires_in!r}")
    if seconds == 0:
        return None
    return max(1, math.ceil(seconds * 1000))
