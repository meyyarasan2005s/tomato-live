"""Reads that assemble an order or rider into API shape."""
import json
import time
from datetime import datetime, timezone

from . import geo

STAMPS = ("created_at", "paid_at", "accepted_at", "ready_at", "assigned_at",
          "picked_up_at", "delivered_at", "cancelled_at")


def iso(ts) -> str | None:
    return datetime.fromtimestamp(float(ts), timezone.utc).isoformat() if ts else None


async def rider_state(r, rider_id: str):
    seen, pos, speed = await r.pipeline([
        ("ZSCORE", "riders:seen", rider_id),
        ("GEOPOS", "riders:geo", rider_id),
        ("HGET", "user:" + rider_id, "speed"),
    ])
    if seen is None or not pos or pos[0] is None:
        return None
    return {"lat": float(pos[0][1]), "lng": float(pos[0][0]), "last_seen": float(seen),
            "speed": float(speed or geo.DEFAULT_SPEED_MPS)}


async def rider_orders(r, rider_id: str) -> list[dict]:
    ids = await r("SMEMBERS", f"rider:{rider_id}:assigned")
    return [o for o in [await r.hgetall("order:" + i) for i in ids] if o]


async def order_view(r, o: dict) -> dict:
    now = time.time()
    rider, pos, speed, batch = None, None, geo.DEFAULT_SPEED_MPS, None
    if o.get("rider_id") and o["status"] in ("READY", "PICKED_UP", "ACCEPTED"):
        rider = await rider_state(r, o["rider_id"])
        if rider:
            pos, speed = (rider["lat"], rider["lng"]), rider["speed"]
            batch = await rider_orders(r, o["rider_id"])
    eta = geo.eta_seconds(o, now, pos, speed, batch)
    return {
        "id": o["id"],
        "status": o["status"],
        "total": float(o["total"]),
        "payment_status": o["payment_status"],
        "customer_id": o["customer_id"],
        "restaurant_id": o["restaurant_id"],
        "rider_id": o.get("rider_id"),
        "items": json.loads(o["items"]),
        "pickup": {"lat": float(o["pick_lat"]), "lng": float(o["pick_lng"])},
        "drop": {"lat": float(o["drop_lat"]), "lng": float(o["drop_lng"])},
        "rider_location": {"lat": pos[0], "lng": pos[1], "updated_at": iso(rider["last_seen"])} if rider else None,
        "eta_seconds": eta,
        "eta_at": iso(now + eta) if eta else None,
        "timeline": {k: iso(o[k]) for k in STAMPS if o.get(k)},
    }
