#!/usr/bin/env python3
"""Load simulator (G2): moving riders, orders, payments, offers, delivery, and checks.

  python scripts/simulate.py --url http://localhost:8000 --riders 100 --orders 200
  python scripts/simulate.py --riders 100 --orders 300 --duration 120   # the graded load
Needs ENABLE_EVAL=true on the server.
"""
import argparse
import asyncio
import hashlib
import hmac
import json
import random
import sys
import time
import uuid
from datetime import datetime

import httpx2 as httpx

p = argparse.ArgumentParser()
p.add_argument("--url", default="http://localhost:8000")
p.add_argument("--riders", type=int, default=100)
p.add_argument("--orders", type=int, default=200)
p.add_argument("--duration", type=float, default=60, help="seconds over which orders arrive")
p.add_argument("--speed", type=float, default=150, help="rider metres per second (sped up)")
p.add_argument("--ignore-rate", type=float, default=0.02, help="share of offers left to time out")
p.add_argument("--secret", default="whsec_aiopen_r2_test")
p.add_argument("--settle", type=float, default=180, help="max extra seconds to finish deliveries")
a = p.parse_args()

CENTER = (12.9716, 77.5946)
winners: dict[str, set] = {}
skipped: set = set()
held: dict[str, set] = {}
peak: dict[str, int] = {}
done: set = set()
created: list = []
errors: list = []


def auth(actor):
    return {"Authorization": f"Bearer {actor['token']}"}


async def call(c, method, path, ok=(200, 201), **kw):
    res = await c.request(method, path, **kw)
    if res.status_code not in ok:
        errors.append(f"{method} {path} -> {res.status_code} {res.text[:200]}")
    return res


async def rider_loop(c, rider, stop):
    rid = rider["id"]
    pos = [CENTER[0] + random.uniform(-.015, .015), CENTER[1] + random.uniform(-.015, .015)]
    held[rid] = set()
    last_ping, last = 0.0, time.time()
    ignored: set = set()
    while not stop.is_set():
        await asyncio.sleep(random.uniform(.8, 1.2))
        now = time.time()
        step, last = a.speed * (now - last), now
        stops = (await call(c, "GET", f"/api/riders/{rid}/route", headers=auth(rider))).json().get("stops", [])
        arrived = None
        if stops:
            target = stops[0]
            dy, dx = target["lat"] - pos[0], target["lng"] - pos[1]
            dist = (dy**2 + dx**2) ** .5 * 111320
            if dist <= step:
                pos, arrived = [target["lat"], target["lng"]], target
            else:
                pos = [pos[0] + dy * step / dist, pos[1] + dx * step / dist]
        if now - last_ping >= 5 or arrived:
            await call(c, "POST", f"/api/riders/{rid}/location", headers=auth(rider),
                       json={"lat": pos[0], "lng": pos[1]})
            last_ping = now
        if arrived:
            to = "PICKED_UP" if arrived["type"] == "pickup" else "DELIVERED"
            res = await call(c, "POST", f"/api/orders/{arrived['order_id']}/status", headers=auth(rider),
                             json={"status": to})
            if to == "DELIVERED" and res.status_code == 200:
                held[rid].discard(arrived["order_id"])
                done.add(arrived["order_id"])
        offers = (await call(c, "GET", f"/api/riders/{rid}/offers", headers=auth(rider))).json()["offers"]
        for offer in offers:
            if offer["offer_id"] in ignored:
                continue
            if random.random() < a.ignore_rate:
                ignored.add(offer["offer_id"])
                skipped.add(offer["offer_id"])
                continue
            res = await call(c, "POST", f"/api/riders/{rid}/offers/{offer['offer_id']}/accept",
                             ok=(200, 410), headers=auth(rider))
            if res.status_code == 200:
                winners.setdefault(offer["order_id"], set()).add(rid)
                held[rid].add(offer["order_id"])
                peak[rid] = max(peak.get(rid, 0), len(held[rid]))


async def one_order(c, customer, restaurant):
    res = await call(c, "POST", "/api/orders", headers=auth(customer) | {"Idempotency-Key": uuid.uuid4().hex},
                     json={"restaurant_id": restaurant["id"], "items": [{"name": "thali", "qty": 1, "price": 180}],
                           "drop": {"lat": CENTER[0] + random.uniform(-.015, .015),
                                    "lng": CENTER[1] + random.uniform(-.015, .015)}})
    if res.status_code != 201:
        return
    order = res.json()
    created.append((order["id"], customer))
    raw = json.dumps({"id": "evt_" + uuid.uuid4().hex, "type": "payment.succeeded",
                      "data": {"order_id": order["id"], "amount": order["total"]}})
    ts = int(time.time())
    sig = hmac.new(a.secret.encode(), f"{ts}.{raw}".encode(), hashlib.sha256).hexdigest()
    await call(c, "POST", "/api/payments/webhook", content=raw, headers={"X-Signature": f"t={ts},v1={sig}"})
    for status in ("ACCEPTED", "READY"):
        await asyncio.sleep(random.uniform(.2, 2))
        await call(c, "POST", f"/api/orders/{order['id']}/status", headers=auth(restaurant), json={"status": status})


async def main():
    limits = httpx.Limits(max_connections=100, max_keepalive_connections=100)
    async with httpx.AsyncClient(base_url=a.url, timeout=30, limits=limits, trust_env=False) as c:
        res = await c.post("/api/eval/actors", json={
            "riders": a.riders, "restaurants": 20, "customers": 50,
            "near": {"lat": CENTER[0], "lng": CENTER[1]}, "rider_capacity": 2})
        res.raise_for_status()
        actors = res.json()
        stop, start = asyncio.Event(), time.time()
        riders = [asyncio.create_task(rider_loop(c, r, stop)) for r in actors["riders"]]
        jobs = []
        for _ in range(a.orders):
            jobs.append(asyncio.create_task(one_order(
                c, random.choice(actors["customers"]), random.choice(actors["restaurants"]))))
            await asyncio.sleep(a.duration / a.orders)
        await asyncio.gather(*jobs)
        deadline = time.time() + a.settle
        while len(done) < len(created) and time.time() < deadline:
            await asyncio.sleep(1)
            print(f"\rassigned {len(winners)}/{len(created)}  delivered {len(done)}", end="", flush=True)
        stop.set()
        await asyncio.gather(*riders)

        waits = []
        for order_id, customer in created:
            t = (await c.get(f"/api/orders/{order_id}", headers=auth(customer))).json()["timeline"]
            if "assigned_at" in t:
                waits.append((datetime.fromisoformat(t["assigned_at"])
                              - datetime.fromisoformat(t["ready_at"])).total_seconds())
    waits.sort()
    double = sum(len(v) > 1 for v in winners.values())
    over = sum(n > 2 for n in peak.values())
    print(f"\norders created {len(created)}, assigned {len(winners)}, delivered {len(done)} "
          f"in {time.time() - start:.0f}s")
    print(f"offers deliberately left to time out: {len(skipped)}")
    if waits:
        print(f"ready->assigned seconds: p50 {waits[len(waits) // 2]:.1f}  "
              f"p95 {waits[int(len(waits) * .95)]:.1f}  max {waits[-1]:.1f}")
    print(f"double assignments: {double}   riders over capacity: {over}   unexpected errors: {len(errors)}")
    for e in errors[:5]:
        print("  ", e)
    sys.exit(1 if double or over or errors else 0)


asyncio.run(main())
