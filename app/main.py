"""HTTP layer. `uvicorn app.main:app`"""
import asyncio
import contextlib
import hashlib
import json
import logging
import math
import random
import secrets
import time
import uuid

from pydantic import ValidationError
from starlette.applications import Starlette
from starlette.exceptions import HTTPException
from starlette.responses import HTMLResponse, JSONResponse, StreamingResponse
from starlette.routing import Route

from . import auth, config, delays, geo, openapi, schemas, scripts, store, support, worker
from .errors import ApiError
from .realtime import Hub
from .redis_client import Redis

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
r = Redis(config.REDIS_URL)
hub = Hub(r)
MAX_BODY = 64 * 1024


async def raw_body(request) -> bytes:
    body = b""
    async for chunk in request.stream():
        body += chunk
        if len(body) > MAX_BODY:
            raise ApiError(413, "PAYLOAD_TOO_LARGE", "Body too large")
    return body


def parse(model, raw: bytes):
    try:
        return model.model_validate_json(raw or b"{}")
    except ValidationError as e:
        details = [{"field": ".".join(map(str, x["loc"])), "message": x["msg"]} for x in e.errors()]
        raise ApiError(400, "VALIDATION_ERROR", "Invalid request body", details)


async def body(request, model):
    return parse(model, await raw_body(request))


async def limit(bucket: str, who: str, maximum: int, window: int):
    if not config.RATE_LIMIT_ENABLED:
        return
    slot = int(time.time() // window)
    if await r.script(scripts.RATE, f"rl:{bucket}:{who}:{slot}", window) > maximum:
        retry = window - int(time.time()) % window
        raise ApiError(429, "RATE_LIMITED", "Too many requests", headers={"Retry-After": str(retry)})


def client_ip(request) -> str:
    return request.client.host if request.client else "unknown"


async def create_user(role, name="", location=None, capacity=2, **extra) -> str:
    uid = f"{role[:4]}_{uuid.uuid4().hex[:12]}"
    fields = {"role": role, "name": name, **extra}
    if location:
        fields |= {"lat": location[0], "lng": location[1]}
    if role == "rider":
        fields["capacity"] = capacity
    await r("HSET", "user:" + uid, *[x for kv in fields.items() for x in kv])
    return uid


# ---------- auth ----------
async def register(request):
    await limit("auth", client_ip(request), 30, 60)
    data = await body(request, schemas.Register)
    if data.role == "restaurant" and not data.location:
        raise ApiError(400, "VALIDATION_ERROR", "Restaurants need a location")
    email_key = "email:" + data.email.lower()
    if not await r("SET", email_key, "pending", "NX", "EX", 60):
        raise ApiError(409, "EMAIL_TAKEN", "Email already registered")
    hashed = await asyncio.to_thread(auth.hash_password, data.password)
    loc = (data.location.lat, data.location.lng) if data.location else None
    uid = await create_user(data.role, data.name, loc, data.capacity, password=hashed)
    await r("SET", email_key, uid)
    return JSONResponse({"id": uid, "role": data.role, "token": auth.issue(uid, data.role)}, 201)


async def login(request):
    await limit("auth", client_ip(request), 30, 60)
    data = await body(request, schemas.Login)
    uid = await r("GET", "email:" + data.email.lower())
    user = await r.hgetall("user:" + uid) if uid else {}
    if not user or not await asyncio.to_thread(auth.verify_password, data.password, user["password"]):
        raise ApiError(401, "BAD_CREDENTIALS", "Wrong email or password")
    return JSONResponse({"id": uid, "role": user["role"], "token": auth.issue(uid, user["role"])})


# ---------- orders ----------
async def load_order(order_id: str, user: dict) -> dict:
    o = await r.hgetall("order:" + order_id)
    if not o:
        raise ApiError(404, "ORDER_NOT_FOUND", "No such order")
    owner = {"customer": "customer_id", "restaurant": "restaurant_id", "rider": "rider_id"}.get(user["role"])
    if owner and o.get(owner) != user["id"]:
        raise ApiError(403, "FORBIDDEN", "Not your order")
    return o


async def create_order(request):
    user = auth.authenticate(request, "customer")
    await limit("orders", user["id"], 600, 60)
    key = request.headers.get("idempotency-key", "")
    if not 0 < len(key) <= 200:
        raise ApiError(400, "IDEMPOTENCY_KEY_REQUIRED", "Send an Idempotency-Key header (1-200 chars)")
    data = await body(request, schemas.CreateOrder)
    restaurant = await r.hgetall("user:" + data.restaurant_id)
    if restaurant.get("role") != "restaurant":
        raise ApiError(404, "RESTAURANT_NOT_FOUND", "No such restaurant")
    pick = float(restaurant["lat"]), float(restaurant["lng"])
    if data.drop:
        dest = data.drop.lat, data.drop.lng
    else:
        me = await r.hgetall("user:" + user["id"])
        dest = (float(me["lat"]), float(me["lng"])) if "lat" in me else pick
    if geo.meters(pick, dest) > 30000:
        raise ApiError(422, "OUT_OF_RANGE", "Delivery address is too far from the restaurant")
    order_id = "ord_" + uuid.uuid4().hex[:16]
    fields = {
        "id": order_id, "customer_id": user["id"], "restaurant_id": data.restaurant_id, "status": "PLACED",
        "payment_status": "PENDING", "total": round(sum(i.price * i.qty for i in data.items), 2),
        "items": json.dumps([i.model_dump() for i in data.items]),
        "pick_lat": pick[0], "pick_lng": pick[1], "drop_lat": dest[0], "drop_lng": dest[1],
        "created_at": time.time(),
    }
    digest = hashlib.sha256(data.model_dump_json().encode()).hexdigest()
    outcome, order_id = await r.script(
        scripts.CREATE_ORDER, f"idem:{user['id']}:{key}", digest, order_id,
        *[x for kv in fields.items() for x in kv])
    if outcome == "CONFLICT":
        raise ApiError(409, "IDEMPOTENCY_KEY_REUSED", "This key was used with a different request")
    view = await store.order_view(r, await r.hgetall("order:" + order_id))
    headers = {"Idempotent-Replayed": "true"} if outcome == "REPLAY" else None
    return JSONResponse(view, 201, headers=headers)


async def get_order(request):
    user = auth.authenticate(request)
    o = await load_order(request.path_params["id"], user)
    return JSONResponse(await store.order_view(r, o))


async def set_status(request):
    user = auth.authenticate(request)
    data = await body(request, schemas.StatusChange)
    order_id = request.path_params["id"]
    result = await r.script(scripts.TRANSITION, order_id, data.status, time.time(), user["role"], user["id"])
    if result == "NOT_FOUND":
        raise ApiError(404, "ORDER_NOT_FOUND", "No such order")
    if result == "FORBIDDEN":
        raise ApiError(403, "FORBIDDEN", f"You cannot set this order to {data.status}")
    if result.startswith("ILLEGAL:"):
        raise ApiError(409, "ILLEGAL_TRANSITION", f"Cannot go from {result[8:]} to {data.status}")
    if result != "OK":
        message = {"PAYMENT_REQUIRED": "Payment has not succeeded", "NO_RIDER": "No rider assigned yet",
                   "TOO_LATE_TO_CANCEL": "Customers can cancel only before the restaurant accepts"}[result]
        raise ApiError(409, result, message)
    return JSONResponse(await store.order_view(r, await r.hgetall("order:" + order_id)))


async def track(request):
    user = auth.authenticate(request)
    order_id = request.path_params["id"]
    await load_order(order_id, user)
    return StreamingResponse(hub.stream(order_id), media_type="text/event-stream",
                             headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"})


# ---------- riders ----------
def rider_self(request, *extra_roles) -> str:
    user = auth.authenticate(request, "rider", *extra_roles)
    rider_id = request.path_params["id"]
    if user["role"] == "rider" and user["id"] != rider_id:
        raise ApiError(403, "FORBIDDEN", "Riders can only act for themselves")
    return rider_id


async def ping(request):
    rider_id = rider_self(request)
    await limit("ping", rider_id, 60, 10)
    point = await body(request, schemas.Point)
    now = time.time()
    seen, pos, speed, _, _, assigned = await r.pipeline([
        ("ZSCORE", "riders:seen", rider_id),
        ("GEOPOS", "riders:geo", rider_id),
        ("HGET", "user:" + rider_id, "speed"),
        ("GEOADD", "riders:geo", point.lng, point.lat, rider_id),
        ("ZADD", "riders:seen", now, rider_id),
        ("SMEMBERS", f"rider:{rider_id}:assigned"),
    ])
    if seen and pos and pos[0] and 1 <= now - float(seen) <= 30:
        moved = geo.meters((float(pos[0][1]), float(pos[0][0])), (point.lat, point.lng))
        sample = moved / (now - float(seen))
        if 1 <= sample <= 20:  # ignore standing still and GPS jumps
            smooth = 0.7 * float(speed or geo.DEFAULT_SPEED_MPS) + 0.3 * sample
            await r("HSET", "user:" + rider_id, "speed", round(smooth, 2))
    if assigned:
        await r.pipeline([("PUBLISH", "events", json.dumps({"order_id": i, "type": "location"}))
                          for i in assigned])
    return JSONResponse({"ok": True})


async def offers(request):
    rider_id = rider_self(request, "admin")
    out, now = [], time.time()
    for offer_id in await r("SMEMBERS", f"rider:{rider_id}:offers"):
        o = await r.hgetall("offer:" + offer_id)
        if o.get("status") == "pending" and float(o["expires_at"]) > now:
            out.append({"offer_id": offer_id, "order_id": o["order_id"],
                        "expires_at": store.iso(o["expires_at"])})
    return JSONResponse({"offers": out})


async def accept(request):
    rider_id = rider_self(request)
    offer_id = request.path_params["offer_id"]
    result, order_id = await r.script(scripts.ACCEPT, offer_id, rider_id, time.time())
    if result == "NOT_FOUND":
        raise ApiError(404, "OFFER_NOT_FOUND", "No such offer for this rider")
    if result == "EXPIRED":
        raise ApiError(410, "OFFER_EXPIRED", "Offer is no longer available")
    return JSONResponse({"offer_id": offer_id, "order_id": order_id, "rider_id": rider_id, "status": "accepted"})


async def reject(request):
    rider_id = rider_self(request)
    result = await r.script(scripts.RELEASE_OFFER, request.path_params["offer_id"], "rejected",
                            time.time(), rider_id)
    if result == "NOT_FOUND":
        raise ApiError(404, "OFFER_NOT_FOUND", "No such offer for this rider")
    if result == "GONE":
        raise ApiError(410, "OFFER_EXPIRED", "Offer is no longer available")
    return JSONResponse({"status": "rejected"})


async def route(request):
    rider_id = rider_self(request, "admin")
    held = await store.rider_orders(r, rider_id)
    pos = await store.rider_state(r, rider_id)
    if not held:
        return JSONResponse({"stops": []})
    start = (pos["lat"], pos["lng"]) if pos else geo.pickup(held[0])
    return JSONResponse({"stops": geo.plan_route(start, held)})


# ---------- payments ----------
async def webhook(request):
    raw = await raw_body(request)
    auth.verify_webhook(request.headers.get("x-signature", ""), raw)
    event = parse(schemas.Webhook, raw)
    if event.type != "payment.succeeded":
        return JSONResponse({"received": True, "ignored": True})
    result = await r.script(scripts.PAYMENT, event.id, event.data.order_id, event.data.amount,
                            time.time(), int(config.AUTO_ACCEPT_ON_PAYMENT))
    if result == "NOT_FOUND":
        raise ApiError(404, "ORDER_NOT_FOUND", "No such order")
    if result == "AMOUNT_MISMATCH":
        raise ApiError(422, "AMOUNT_MISMATCH", "Amount does not match the order total")
    return JSONResponse({"received": True, "duplicate": result != "OK"})


# ---------- support and ops ----------
async def ask(request):
    user = auth.authenticate(request, "customer", "admin")
    await limit("support", user["id"], 30, 60)
    data = await body(request, schemas.Ask)
    return JSONResponse(await support.ask(r, user, data.question, data.order_id))


async def ops_delays(request):
    auth.authenticate(request, "admin")
    rows, counts = [], {}
    for order_id in await r("ZREVRANGE", "orders:all", 0, 499):
        o = await r.hgetall("order:" + order_id)
        d = delays.classify(o)
        if d["reason"] != "ON_TRACK":
            counts[d["reason"]] = counts.get(d["reason"], 0) + 1
            d["promised_by"] = store.iso(d["promised_by"])
            rows.append(d)
    return JSONResponse({"counts": counts, "orders": rows})


async def ops_overview(request):
    auth.authenticate(request, "admin")
    online, waiting, queued, delayed = await r.pipeline([
        ("ZCARD", "riders:seen"), ("ZCARD", "orders:waiting"),
        ("XLEN", "dispatch:stream"), ("ZCARD", "dispatch:delayed")])
    violations, cursor = [], "0"
    while True:
        cursor, keys = await r("SCAN", cursor, "MATCH", "rider:*:slots", "COUNT", 500)
        for key in keys:
            rider_id = key.split(":")[1]
            held, cap = await r.pipeline([("SCARD", key), ("HGET", "user:" + rider_id, "capacity")])
            if held > int(cap or 0):
                violations.append({"rider_id": rider_id, "held": held, "capacity": int(cap or 0)})
        if cursor == "0":
            break
    return JSONResponse({"riders_online": online, "orders_waiting": waiting, "queue_depth": queued,
                         "retry_scheduled": delayed, "surge": waiting > max(online, 1),
                         "capacity_violations": violations})


# ---------- eval hooks ----------
async def eval_actors(request):
    if not config.ENABLE_EVAL:
        raise ApiError(404, "NOT_FOUND", "Not found")
    data = await body(request, schemas.Actors)

    def jitter(max_m=300):
        d, a = random.random() * max_m / 111320, random.random() * 2 * math.pi
        return data.near.lat + d * math.cos(a), data.near.lng + d * math.sin(a)

    out = {"riders": [], "restaurants": [], "customers": []}
    for group, role, count in (("riders", "rider", data.riders), ("restaurants", "restaurant", data.restaurants),
                               ("customers", "customer", data.customers)):
        for _ in range(count):
            loc = None if role == "rider" else jitter()
            uid = await create_user(role, "eval", loc, data.rider_capacity)
            item = {"id": uid, "token": auth.issue(uid, role)}
            if role == "rider":
                item["capacity"] = data.rider_capacity
            out[group].append(item)
    return JSONResponse(out, 201)


# ---------- system ----------
async def health(request):
    await r("PING")
    return JSONResponse({"ok": True})


async def openapi_json(request):
    return JSONResponse(openapi.document())


async def docs(request):
    return HTMLResponse(openapi.DOCS_HTML)


async def on_api_error(request, exc):
    return JSONResponse(exc.body(), exc.status, headers=exc.headers)


async def on_http_error(request, exc):
    code = {404: "NOT_FOUND", 405: "METHOD_NOT_ALLOWED"}.get(exc.status_code, "HTTP_ERROR")
    return JSONResponse(ApiError(exc.status_code, code, exc.detail).body(), exc.status_code)


async def on_crash(request, exc):
    return JSONResponse(ApiError(500, "INTERNAL_ERROR", "Something went wrong").body(), 500)


DEMO_PASSWORD = "demo-pass-123"


async def seed_demo():
    """One public login per non-admin role, recreated at startup if Redis lost its data."""
    for role in ("customer", "restaurant", "rider"):
        key = f"email:{role}@demo.tomato"
        if not await r("GET", key):
            uid = await create_user(role, "demo", (12.9716, 77.5946) if role == "restaurant" else None,
                                    password=auth.hash_password(DEMO_PASSWORD))
            await r("SET", key, uid, "NX")


@contextlib.asynccontextmanager
async def lifespan(app):
    secret = config.JWT_SECRET
    if not secret:  # share one random secret between processes through Redis
        await r("SET", "config:jwt_secret", secrets.token_hex(32), "NX")
        secret = await r("GET", "config:jwt_secret")
    auth.init_secret(secret)
    if config.ADMIN_EMAIL and config.ADMIN_PASSWORD:
        key = "email:" + config.ADMIN_EMAIL.lower()
        if not await r("GET", key):
            uid = await create_user("admin", password=auth.hash_password(config.ADMIN_PASSWORD))
            await r("SET", key, uid, "NX")
    if config.SEED_DEMO:
        await seed_demo()
    tasks = [asyncio.create_task(hub.run())]
    await asyncio.wait_for(hub.ready.wait(), 10)
    if config.RUN_WORKER:
        tasks += await worker.start(r)
    try:
        yield
    finally:
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        await r.close()


app = Starlette(
    lifespan=lifespan,
    exception_handlers={ApiError: on_api_error, HTTPException: on_http_error, Exception: on_crash},
    routes=[
        Route("/api/auth/register", register, methods=["POST"]),
        Route("/api/auth/login", login, methods=["POST"]),
        Route("/api/orders", create_order, methods=["POST"]),
        Route("/api/orders/{id}", get_order),
        Route("/api/orders/{id}/status", set_status, methods=["POST"]),
        Route("/api/orders/{id}/track", track),
        Route("/api/riders/{id}/location", ping, methods=["POST"]),
        Route("/api/riders/{id}/offers", offers),
        Route("/api/riders/{id}/offers/{offer_id}/accept", accept, methods=["POST"]),
        Route("/api/riders/{id}/offers/{offer_id}/reject", reject, methods=["POST"]),
        Route("/api/riders/{id}/route", route),
        Route("/api/payments/webhook", webhook, methods=["POST"]),
        Route("/api/support/ask", ask, methods=["POST"]),
        Route("/api/ops/delays", ops_delays),
        Route("/api/ops/overview", ops_overview),
        Route("/api/eval/actors", eval_actors, methods=["POST"]),
        Route("/healthz", health),
        Route("/openapi.json", openapi_json),
        Route("/docs", docs),
    ],
)
