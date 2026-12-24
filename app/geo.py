"""Distance, route and ETA maths (straight line x road factor; no maps API)."""
from math import asin, cos, radians, sin, sqrt

ROAD_FACTOR = 1.3
DEFAULT_SPEED_MPS = 5.5  # ~20 km/h
HANDOVER_S = 120
PREP_S = 600
ASSIGN_S = 60


def meters(a: tuple, b: tuple) -> float:
    (la1, lo1), (la2, lo2) = a, b
    la1, lo1, la2, lo2 = map(radians, (la1, lo1, la2, lo2))
    h = sin((la2 - la1) / 2) ** 2 + cos(la1) * cos(la2) * sin((lo2 - lo1) / 2) ** 2
    return 2 * 6371000 * asin(sqrt(h))


def travel_s(a: tuple, b: tuple, speed: float = DEFAULT_SPEED_MPS) -> float:
    return meters(a, b) * ROAD_FACTOR / speed


def pickup(o: dict) -> tuple:
    return float(o["pick_lat"]), float(o["pick_lng"])


def drop(o: dict) -> tuple:
    return float(o["drop_lat"]), float(o["drop_lng"])


def plan_route(start: tuple, orders: list[dict]) -> list[dict]:
    """Greedy nearest-stop route: an order's drop unlocks once it is picked up."""
    todo = [("pickup" if o["status"] != "PICKED_UP" else "drop", o) for o in orders]
    here, stops = start, []
    while todo:
        # finish all pickups first (they share a restaurant when batched), then drops
        pool = [s for s in todo if s[0] == "pickup"] or todo
        kind, o = min(pool, key=lambda s: meters(here, pickup(s[1]) if s[0] == "pickup" else drop(s[1])))
        todo.remove((kind, o))
        here = pickup(o) if kind == "pickup" else drop(o)
        stops.append({"type": kind, "order_id": o["id"], "lat": here[0], "lng": here[1]})
        if kind == "pickup":
            todo.append(("drop", o))
    return stops


def eta_seconds(order: dict, now: float, rider_pos=None, speed=DEFAULT_SPEED_MPS, rider_orders=None):
    status = order["status"]
    if status == "DELIVERED":
        return 0
    if status == "CANCELLED":
        return None
    speed = min(max(speed, 2.5), 11.0)
    ride = travel_s(pickup(order), drop(order), speed)
    if order.get("rider_id") and rider_pos:
        here, total, last = rider_pos, 0.0, None
        for stop in plan_route(rider_pos, rider_orders or [order]):
            point = (stop["lat"], stop["lng"])
            total += travel_s(here, point, speed)
            # one handover per place, so a batched pickup is not counted twice
            if point != last:
                total += HANDOVER_S / 2
            here, last = point, point
            if stop["order_id"] == order["id"] and stop["type"] == "drop":
                break
        return round(total)
    if status == "PICKED_UP":
        return round(ride)
    prep_left = 0.0
    if status != "READY":
        prep_left = max(PREP_S - (now - float(order.get("accepted_at") or now)), 60)
    return round(prep_left + ASSIGN_S + HANDOVER_S + ride)
