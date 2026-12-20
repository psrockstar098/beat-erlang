"""BEAT adapter for Litestar: ``BeatStore`` + ``BeatChannelsBackend``.

BEAT is a Zig realtime library (protocol v2.2.1); this package plugs it
into Litestar's two documented adapter seams -- the ``Store`` ABC
(sessions, response cache, rate limiting) and the ``ChannelsBackend``
ABC (websocket pub/sub with optional history) -- over the zero-dependency
``beat_protocol`` Python SDK.
"""

from .channels import BeatChannelsBackend
from .store import BeatStore

__all__ = ("BeatChannelsBackend", "BeatStore")
__version__ = "0.1.0"
