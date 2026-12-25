import json
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor


def parallel(fn, items, workers=30):
    with ThreadPoolExecutor(workers) as pool:
        return list(pool.map(fn, items))


def code(res):
    return res.json()["error"]["code"]


def test_auth_roles_validation_and_error_shape(client, world):
    w = world()
    assert code(client.post("/api/orders", json={})) == "UNAUTHENTICATED"
    assert code(client.post("/api/orders", headers=w.auth(w.riders[0]), json={})) == "FORBIDDEN"
    res = client.post("/api/orders", headers=w.auth(w.customers[0]) | {"Idempotency-Key": "x"}, content="{bad")
    assert res.status_code == 400 and code(res) == "VALIDATION_ERROR"
    assert code(client.get("/nope")) == "NOT_FOUND"
    res = client.post(f"/api/riders/{w.riders[0]['id']}/location", headers=w.auth(w.riders[1]),
                      json={"lat": 1, "lng": 1})
    assert res.status_code == 403
    email = f"{uuid.uuid4().hex}@x.io"
    body = {"email": email, "password": "password123", "role": "customer"}
    assert client.post("/api/auth/register", json=body).status_code == 201
    assert code(client.post("/api/auth/register", json=body)) == "EMAIL_TAKEN"
    assert client.post("/api/auth/login", json=body).json()["token"]
    assert client.post("/api/auth/register", json=body | {"role": "admin"}).status_code == 400
    assert client.get("/openapi.json").json()["paths"]["/api/orders"]
    assert "swagger" in client.get("/docs").text


def test_concurrent_idempotent_creation(world):
    w = world()
    ids = parallel(lambda _: w.order(key="same")["id"], range(30))
    assert len(set(ids)) == 1
    res = w.c.post("/api/orders", headers=w.auth(w.customers[0]) | {"Idempotency-Key": "same"},
                   json={"restaurant_id": w.restaurants[0]["id"]})
    assert res.status_code == 409


def test_state_machine(world):
    w = world()
    o = w.order()
    assert o["status"] == "PLACED" and o["total"] == 180
    assert code(w.status(o, "ACCEPTED")) == "PAYMENT_REQUIRED"
    assert code(w.status(o, "DELIVERED", w.riders[0])) == "FORBIDDEN"
    w.pay(o)
    assert code(w.status(o, "READY")) == "ILLEGAL_TRANSITION"
    assert w.status(o, "ACCEPTED").status_code == 200
    assert code(w.status(o, "ACCEPTED")) == "ILLEGAL_TRANSITION"
    assert code(w.status(o, "CANCELLED", w.customers[0])) == "TOO_LATE_TO_CANCEL"
    res = w.status(o, "CANCELLED")
    assert res.json()["status"] == "CANCELLED" and res.json()["payment_status"] == "REFUND_PENDING"
    assert code(w.status(o, "READY")) == "ILLEGAL_TRANSITION"


def test_webhook_forged_stale_replayed(world):
    w = world()
    o = w.order()
    assert w.pay(o, secret="wrong").status_code == 401
    assert w.pay(o, ts=int(time.time()) - 3600).status_code == 401
    assert w.c.post("/api/payments/webhook", content="{}").status_code == 401
    assert w.pay(o, amount=1).status_code == 422
    assert w.get(o)["payment_status"] == "PENDING"
    results = parallel(lambda _: w.pay(o, event_id="evt_same_" + o["id"]).json()["duplicate"], range(20))
    assert results.count(False) == 1
    assert w.get(o)["payment_status"] == "PAID"


def test_nearest_first_then_timeout_and_late_accept(world):
    w = world()
    near, far = w.riders
    w.ping(near, 100)
    w.ping(far, 900)
    o = w.ready()
    first = w.wait_offers(near)[0]
    assert not w.offers(far)
    second = w.wait_offers(far)[0]  # after the 1.5 s window
    late = w.accept(near, first)
    assert late.status_code == 410 and code(late) == "OFFER_EXPIRED"
    assert w.accept(far, second).status_code == 200
    assert w.accept(far, second).status_code == 200  # retry is harmless
    assert w.get(o)["rider_id"] == far["id"]


def test_out_of_radius_and_offline_riders_get_nothing(world):
    w = world()
    far, silent = w.riders
    w.ping(far, 8000)
    w.ping(silent, 50)
    time.sleep(4.5)  # past OFFLINE_AFTER_S
    w.ping(far, 8000)
    w.ready()
    time.sleep(1)
    assert not w.offers(far) and not w.offers(silent)


def test_capacity_under_parallel_ready(world):
    w = world(riders=1, capacity=2)
    rider = w.riders[0]
    w.ping(rider)
    orders = parallel(lambda _: w.ready(), range(10))
    offers = w.wait_offers(rider, 2)
    assert len(offers) == 2
    assert all(r.status_code == 200 for r in parallel(lambda f: w.accept(rider, f), offers))
    time.sleep(1)
    assert not w.offers(rider)
    assert sum(w.get(o)["rider_id"] == rider["id"] for o in orders) == 2


def test_race_never_two_riders(world):
    """Many riders accept everything repeatedly while three workers dispatch."""
    w = world(riders=20, capacity=2)
    for i, r in enumerate(w.riders):
        w.ping(r, i * 10)
    orders = parallel(lambda _: w.ready(), range(30))
    won: dict[str, set] = {}
    lock = threading.Lock()

    def grab(rider):
        for offer in w.offers(rider):
            for res in parallel(lambda _: w.accept(rider, offer), range(3), 3):
                if res.status_code == 200:
                    with lock:
                        won.setdefault(offer["order_id"], set()).add(rider["id"])

    end = time.time() + 20
    while time.time() < end and len(won) < 30:
        for r in w.riders:
            w.ping(r)
        parallel(grab, w.riders, 20)
    assert len(won) == 30
    assert all(len(v) == 1 for v in won.values())
    for rider in w.riders:
        assert sum(rider["id"] in v for v in won.values()) <= 2
    assert {w.get(o)["rider_id"] for o in orders} <= {r["id"] for r in w.riders}


def test_tracking_stream_and_delivery(world):
    w = world(riders=1)
    rider, customer = w.riders[0], w.customers[0]
    w.ping(rider, 700)
    o = w.ready()
    events = []

    def listen():
        with w.c.stream("GET", f"/api/orders/{o['id']}/track?token={customer['token']}") as res:
            kind = None
            for line in res.iter_lines():
                if line.startswith("event: "):
                    kind = line[7:]
                elif line.startswith("data: "):
                    events.append((kind, json.loads(line[6:])))

    t = threading.Thread(target=listen, daemon=True)
    t.start()
    assert w.accept(rider, w.wait_offers(rider)[0]).status_code == 200
    for north in (500, 300, 0):
        w.ping(rider, north)
        time.sleep(0.2)
    assert w.status(o, "PICKED_UP", rider).status_code == 200
    assert w.status(o, "DELIVERED", rider).status_code == 200
    t.join(10)
    assert not t.is_alive(), "stream should close after delivery"
    kinds = [k for k, _ in events]
    assert kinds[0] == "snapshot" and "assigned" in kinds and "location" in kinds
    etas = [d["eta_seconds"] for k, d in events if k == "location"]
    assert etas[-1] < etas[0]
    assert events[-1][1]["status"] == "DELIVERED" and events[-1][1]["eta_seconds"] == 0


def test_support_is_grounded_and_scoped(world):
    w = world(customers=2)
    o = w.order()
    ask = lambda who, q: w.c.post("/api/support/ask", headers=w.auth(who), json={"question": q, "order_id": o["id"]})
    res = ask(w.customers[0], "why is it late?").json()
    assert res["status"] == "PLACED" and "waiting for the restaurant" in res["answer"]
    assert {c["tool"] for c in res["tool_calls"]} == {"get_order", "get_delay_analysis"}
    assert "delivered" not in res["answer"]
    assert ask(w.customers[1], "where is my order").status_code == 404


def test_llm_reply_is_checked():
    from app import support
    assert support.grounded("Your order is being prepared.", "ACCEPTED")
    assert not support.grounded("Good news, it has been delivered!", "ACCEPTED")
    assert not support.grounded("It's on the way.", "READY")


def test_rate_limit(client, world):
    w = world()
    me = w.customers[0]
    codes = [client.post("/api/support/ask", headers=w.auth(me), json={"question": "hi"}).status_code
             for _ in range(65)]
    assert 429 in codes


def test_admin_ops(client, world):
    token = client.post("/api/auth/login", json={"email": "admin@test.io", "password": "admin-pass-123"}).json()["token"]
    head = {"Authorization": f"Bearer {token}"}
    assert client.get("/api/ops/overview", headers=head).json()["capacity_violations"] == []
    assert "counts" in client.get("/api/ops/delays", headers=head).json()


def test_nan_amount_rejected(world):
    w = world()
    o = w.order()
    assert w.pay(o, amount=float("nan")).status_code == 400
    assert w.get(o)["payment_status"] == "PENDING"


def test_llm_tool_loop(monkeypatch):
    """Stubbed model: asks for a tool, then answers from the result."""
    import asyncio

    from app import support

    replies = [{"content": [{"type": "tool_use", "id": "t1", "name": "get_order", "input": {"order_id": "o1"}}]},
               {"content": [{"type": "text", "text": "Your order is being prepared."}]}]
    sent = []
    monkeypatch.setattr(support, "_post", lambda p: sent.append(json.dumps(p)) or replies.pop(0))

    class Box:
        async def run(self, name, args):
            return {"status": "ACCEPTED"}

    assert asyncio.run(support.llm_answer(Box(), "where?", "o1")) == "Your order is being prepared."
    assert "tool_result" in sent[1] and "ACCEPTED" in sent[1]


def test_demo_logins(client):
    for role in ("customer", "restaurant", "rider"):
        res = client.post("/api/auth/login", json={"email": f"{role}@demo.tomato", "password": "demo-pass-123"})
        assert res.status_code == 200 and res.json()["role"] == role
