"""Rule-based delay classification from recorded timestamps (no guessing)."""
import time

from . import geo

LIMITS = {"PAYMENT_PENDING": 120, "RESTAURANT_SLOW_TO_ACCEPT": 120, "KITCHEN_DELAY": 900,
          "NO_RIDER_AVAILABLE": 90, "RIDER_SLOW_TO_PICKUP": 600}
TEXT = {
    "PAYMENT_PENDING": "payment has not been confirmed",
    "RESTAURANT_SLOW_TO_ACCEPT": "the restaurant was slow to accept the order",
    "KITCHEN_DELAY": "the kitchen is taking longer than usual to prepare the food",
    "NO_RIDER_AVAILABLE": "no nearby rider was free",
    "RIDER_OFFERS_TIMED_OUT": "riders who were offered the order did not accept it in time",
    "RIDER_SLOW_TO_PICKUP": "the rider is taking long to collect the food",
    "SLOW_DELIVERY": "the ride to you is taking longer than expected",
    "RIDER_OFFLINE": "we lost contact with the rider",
}


def promised_at(o: dict) -> float:
    ride = geo.travel_s(geo.pickup(o), geo.drop(o))
    return float(o["created_at"]) + geo.PREP_S + geo.ASSIGN_S + geo.HANDOVER_S + ride + 300


def classify(o: dict, now: float | None = None) -> dict:
    now = now or time.time()
    end = float(o.get("delivered_at") or o.get("cancelled_at") or now)

    def stage(start, stop):
        if not o.get(start):
            return 0.0
        return float(o.get(stop) or end) - float(o[start])

    factors = {}

    def over(code, seconds, limit=None):
        excess = seconds - (LIMITS[code] if limit is None else limit)
        if excess > 0:
            factors[code] = round(excess)

    over("PAYMENT_PENDING", stage("created_at", "paid_at"))
    over("RESTAURANT_SLOW_TO_ACCEPT", stage("paid_at", "accepted_at"))
    over("KITCHEN_DELAY", stage("accepted_at", "ready_at"))
    waiting = stage("ready_at", "assigned_at")
    timeouts, misses = int(o.get("offer_timeouts", 0)), int(o.get("no_rider_count", 0))
    code = "RIDER_OFFERS_TIMED_OUT" if timeouts and timeouts * 30 >= misses * 2 else "NO_RIDER_AVAILABLE"
    over(code, waiting, LIMITS["NO_RIDER_AVAILABLE"])
    over("RIDER_SLOW_TO_PICKUP", stage("assigned_at", "picked_up_at"))
    over("SLOW_DELIVERY", stage("picked_up_at", "delivered_at"),
         geo.travel_s(geo.pickup(o), geo.drop(o)) + 600)
    if o.get("rider_went_offline") and o["status"] in ("READY", "PICKED_UP"):
        factors["RIDER_OFFLINE"] = max(factors.values(), default=0) + 1

    primary = max(factors, key=factors.get) if factors else "ON_TRACK"
    return {"order_id": o["id"], "status": o["status"], "late": end > promised_at(o),
            "promised_by": promised_at(o), "reason": primary, "overrun_seconds": factors}
