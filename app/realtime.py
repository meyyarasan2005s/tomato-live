"""SSE fan-out. One Redis subscription per process feeds in-memory queues."""
import asyncio
import json
import logging

from . import store

log = logging.getLogger("realtime")


class Hub:
    def __init__(self, redis):
        self.redis = redis
        self.subs: dict[str, set[asyncio.Queue]] = {}
        self.ready = asyncio.Event()

    async def run(self):
        while True:
            conn = None
            try:
                conn = await self.redis.connect()
                await conn.send(("SUBSCRIBE", "events"))
                await conn.read()
                self.ready.set()
                while True:
                    msg = await conn.read()
                    event = json.loads(msg[2])
                    for q in self.subs.get(event["order_id"], ()):
                        if q.full():
                            q.get_nowait()  # slow client: drop oldest, state is re-read anyway
                        q.put_nowait(event["type"])
            except asyncio.CancelledError:
                raise
            except Exception:
                log.exception("subscriber reconnecting")
                await asyncio.sleep(1)
            finally:
                if conn:
                    conn.close()

    async def stream(self, order_id: str, heartbeat: float = 10):
        q: asyncio.Queue = asyncio.Queue(maxsize=50)
        self.subs.setdefault(order_id, set()).add(q)  # subscribe before the snapshot
        try:
            kind, seq = "snapshot", 0
            while True:
                if kind == "ping":
                    yield ": keep-alive\n\n"
                else:
                    o = await self.redis.hgetall("order:" + order_id)
                    view = await store.order_view(self.redis, o)
                    data = {k: view[k] for k in ("id", "status", "rider_id", "rider_location",
                                                 "eta_seconds", "eta_at")}
                    seq += 1
                    yield f"id: {seq}\nevent: {kind}\ndata: {json.dumps(data)}\n\n"
                    if view["status"] in ("DELIVERED", "CANCELLED"):
                        return
                try:
                    kind = await asyncio.wait_for(q.get(), heartbeat)
                except asyncio.TimeoutError:
                    kind = "ping"
        finally:
            self.subs[order_id].discard(q)
            if not self.subs[order_id]:
                del self.subs[order_id]
