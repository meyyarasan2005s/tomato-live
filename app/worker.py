"""Dispatch worker: consumes the Redis stream, expires offers, retries, sweeps riders.

Runs inside the API process by default, or alone with `python -m app.worker`.
Several workers can run at once.
"""
import asyncio
import logging
import os
import time
import uuid

from . import config, scripts
from .redis_client import Redis, RedisError

log = logging.getLogger("worker")
STREAM, GROUP = "dispatch:stream", "dispatchers"


async def dispatch_one(r, order_id: str) -> str:
    return await r.script(
        scripts.DISPATCH, order_id, "off_" + uuid.uuid4().hex, time.time(), config.DISPATCH_RADIUS_M,
        config.OFFLINE_AFTER_S, config.OFFER_TIMEOUT_S, config.DISPATCH_RETRY_S,
        config.BATCH_DETOUR_M, config.SURGE_BATCH_DETOUR_M)


async def ensure_group(r):
    try:
        await r("XGROUP", "CREATE", STREAM, GROUP, "0", "MKSTREAM")
    except RedisError as e:
        if "BUSYGROUP" not in str(e):
            raise


async def _handle(r, entries):
    for entry in entries or []:
        entry_id, fields = entry
        if fields:
            data = dict(zip(fields[::2], fields[1::2]))
            await dispatch_one(r, data["order_id"])
        await r.pipeline([("XACK", STREAM, GROUP, entry_id), ("XDEL", STREAM, entry_id)])


async def consume(r, name: str):
    while True:
        try:
            reply = await r("XREADGROUP", "GROUP", GROUP, name, "COUNT", 50, "BLOCK", 500, "STREAMS", STREAM, ">")
            for _, entries in reply or []:
                await _handle(r, entries)
        except asyncio.CancelledError:
            raise
        except Exception as e:
            log.exception("consume failed")
            if "NOGROUP" in str(e):
                await ensure_group(r)
            await asyncio.sleep(1)


async def timers(r, name: str):
    tick = 0
    while True:
        try:
            now = time.time()
            for offer_id in await r("ZRANGEBYSCORE", "offers:expiry", "-inf", now, "LIMIT", 0, 200):
                await r.script(scripts.RELEASE_OFFER, offer_id, "expired", now, "")
            await r.script(scripts.PROMOTE_DELAYED, now)
            if tick % 10 == 0:
                await r.script(scripts.SWEEP_OFFLINE, now - config.OFFLINE_AFTER_S,
                               int(config.REASSIGN_ON_OFFLINE))
            if tick % 50 == 0:  # reclaim work left unacknowledged by a crashed worker
                claimed = await r("XAUTOCLAIM", STREAM, GROUP, name, 10000, "0-0", "COUNT", 100)
                await _handle(r, claimed[1])
            tick += 1
        except asyncio.CancelledError:
            raise
        except Exception:
            log.exception("timer tick failed")
        await asyncio.sleep(0.1)


async def start(r) -> list[asyncio.Task]:
    await ensure_group(r)
    name = f"w-{os.getpid()}-{uuid.uuid4().hex[:6]}"
    return [asyncio.create_task(consume(r, name)), asyncio.create_task(timers(r, name))]


async def main():
    logging.basicConfig(level=logging.INFO)
    await asyncio.gather(*await start(Redis(config.REDIS_URL)))


if __name__ == "__main__":
    asyncio.run(main())
