"""Runnable Litestar app on BEAT: store + channels with history.

Start a BEAT server, then this app:

    ../../zig/zig-out/bin/beat-zig --port 5555 --no-wal
    pip install litestar uvicorn ../../sdk/python .
    BEAT_ADDR=127.0.0.1:5555 uvicorn example:app --port 8000

Then:
    curl localhost:8000/visit          # store round-trip with TTL
    curl -X POST localhost:8000/publish/hello
    websocat ws://localhost:8000/ws/news   # history, then live messages
"""

from __future__ import annotations

import os

from litestar import Litestar, get, post
from litestar.channels import ChannelsPlugin
from litestar.params import FromPath

from beat_litestar import BeatChannelsBackend, BeatStore

ADDR = os.environ.get("BEAT_ADDR", "127.0.0.1:5555")

store = BeatStore.with_client(addr=ADDR)
backend = BeatChannelsBackend.with_client(addr=ADDR, history=100)


@get("/visit")
async def visit() -> dict:
    visits = await store.get("visits", renew_for=3600)
    count = int(visits) + 1 if visits else 1
    await store.set("visits", str(count), expires_in=3600)
    return {"visits": count, "expires_in": await store.expires_in("visits")}


@post("/publish/{message:str}")
async def publish(message: FromPath[str]) -> dict:
    await backend.publish(message.encode(), ["news"])
    return {"published": message}


app = Litestar(
    route_handlers=[visit, publish],
    stores={"default": store},
    plugins=[
        ChannelsPlugin(
            backend,
            channels=["news"],
            create_ws_route_handlers=True,
            ws_handler_base_path="/ws/",
            ws_handler_send_history=100,
        )
    ],
)
