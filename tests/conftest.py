"""Boots a real redis-server, the API and two extra dispatch workers."""
import hashlib
import hmac
import json
import os
import socket
import subprocess
import sys
import time
import uuid
from pathlib import Path

import httpx2 as httpx
import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
SECRET = "whsec_aiopen_r2_test"


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


@pytest.fixture(scope="session")
def base_url(tmp_path_factory):
    rport, port = free_port(), free_port()
    env = os.environ | {
        "REDIS_URL": f"redis://127.0.0.1:{rport}/0", "ENABLE_EVAL": "true", "JWT_SECRET": "t" * 40,
        "OFFER_TIMEOUT_S": "1.5", "OFFLINE_AFTER_S": "4", "DISPATCH_RETRY_S": "0.3",
        "ADMIN_EMAIL": "admin@test.io", "ADMIN_PASSWORD": "admin-pass-123",
        "WEBHOOK_SECRET": SECRET, "ANTHROPIC_API_KEY": "", "NO_PROXY": "127.0.0.1,localhost",
    }
    procs = [subprocess.Popen(["redis-server", "--port", str(rport), "--save", "", "--appendonly", "no",
                               "--dir", str(tmp_path_factory.mktemp("redis"))], stdout=subprocess.DEVNULL)]
    url = f"http://127.0.0.1:{port}"
    try:
        for _ in range(100):
            try:
                socket.create_connection(("127.0.0.1", rport), 0.1).close()
                break
            except OSError:
                time.sleep(0.05)
        procs.append(subprocess.Popen([sys.executable, "-m", "uvicorn", "app.main:app", "--port", str(port),
                                       "--log-level", "warning"], cwd=ROOT, env=env))
        procs += [subprocess.Popen([sys.executable, "-m", "app.worker"], cwd=ROOT, env=env) for _ in range(2)]
        for _ in range(200):
            try:
                if httpx.get(url + "/healthz", trust_env=False).status_code == 200:
                    break
            except httpx.HTTPError:
                time.sleep(0.05)
        else:
            raise RuntimeError("server did not start")
        yield url
    finally:
        for p in reversed(procs):
            p.terminate()
        for p in procs:
            p.wait(timeout=10)


class World:
    """A set of actors at their own spot on the map, so tests do not interfere."""
    counter = 0

    def __init__(self, client, riders=2, restaurants=1, customers=1, capacity=2):
        World.counter += 1
        self.c = client
        self.lat, self.lng = 12.0 + World.counter * 0.5, 77.6
        res = client.post("/api/eval/actors", json={
            "riders": riders, "restaurants": restaurants, "customers": customers,
            "near": {"lat": self.lat, "lng": self.lng}, "rider_capacity": capacity})
        assert res.status_code == 201, res.text
        data = res.json()
        self.riders, self.restaurants, self.customers = data["riders"], data["restaurants"], data["customers"]

    @staticmethod
    def auth(actor):
        return {"Authorization": f"Bearer {actor['token']}"}

    def ping(self, rider, north_m=0):
        res = self.c.post(f"/api/riders/{rider['id']}/location", headers=self.auth(rider),
                          json={"lat": self.lat + north_m / 111320, "lng": self.lng})
        assert res.status_code == 200, res.text

    def order(self, key=None, **extra):
        res = self.c.post("/api/orders", headers=self.auth(self.customers[0]) | {
            "Idempotency-Key": key or uuid.uuid4().hex},
            json={"restaurant_id": self.restaurants[0]["id"], "items": [{"name": "dosa", "qty": 2, "price": 90}]} | extra)
        assert res.status_code == 201, res.text
        return res.json()

    def pay(self, order, event_id=None, amount=None, secret=SECRET, ts=None):
        raw = json.dumps({"id": event_id or "evt_" + uuid.uuid4().hex, "type": "payment.succeeded",
                          "data": {"order_id": order["id"], "amount": order["total"] if amount is None else amount}})
        ts = int(time.time()) if ts is None else ts
        sig = hmac.new(secret.encode(), f"{ts}.{raw}".encode(), hashlib.sha256).hexdigest()
        return self.c.post("/api/payments/webhook", content=raw, headers={"X-Signature": f"t={ts},v1={sig}"})

    def status(self, order, status, actor=None):
        return self.c.post(f"/api/orders/{order['id']}/status", json={"status": status},
                           headers=self.auth(actor or self.restaurants[0]))

    def ready(self):
        o = self.order()
        assert self.pay(o).status_code == 200
        assert self.status(o, "ACCEPTED").status_code == 200
        assert self.status(o, "READY").status_code == 200
        return o

    def offers(self, rider):
        return self.c.get(f"/api/riders/{rider['id']}/offers", headers=self.auth(rider)).json()["offers"]

    def wait_offers(self, rider, n=1, timeout=5):
        end = time.time() + timeout
        while time.time() < end:
            found = self.offers(rider)
            if len(found) >= n:
                return found
            time.sleep(0.05)
        raise AssertionError("no offer arrived")

    def accept(self, rider, offer):
        return self.c.post(f"/api/riders/{rider['id']}/offers/{offer['offer_id']}/accept", headers=self.auth(rider))

    def get(self, order):
        return self.c.get(f"/api/orders/{order['id']}", headers=self.auth(self.customers[0])).json()


@pytest.fixture(scope="session")
def client(base_url):
    with httpx.Client(base_url=base_url, timeout=15, trust_env=False) as c:
        yield c


@pytest.fixture
def world(client):
    return lambda **kw: World(client, **kw)
