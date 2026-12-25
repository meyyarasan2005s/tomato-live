# Tomato Live: order dispatch and live tracking backend

Python (Starlette) + Redis. One deployable; the dispatch worker is a queue consumer that
runs inside the API process or separately. API docs: `/docs` (spec at `/openapi.json`).

**Live API:** https://tomato-live-j7ef.onrender.com/docs (free plan: the first request may take about a minute)

**Live test:** 100 riders, 200 orders: all delivered, 0 double assignments, 0 riders over capacity, assignment p95 3.3 s.

## Run

```bash
docker compose up --build          # http://localhost:8000/docs
```

Without Docker (needs a local Redis):

```bash
pip install -r requirements-dev.txt
ENABLE_EVAL=true uvicorn app.main:app --port 8000
pytest -q                                                   # starts its own Redis
python scripts/simulate.py --riders 100 --orders 200        # G2
python scripts/simulate.py --riders 100 --orders 300 --duration 120
```

## Test logins

Password for all three: `demo-pass-123` (public demo data, created when `SEED_DEMO` is on).

| Role | Email |
|---|---|
| Customer | `customer@demo.tomato` |
| Restaurant | `restaurant@demo.tomato` |
| Rider | `rider@demo.tomato` |

Use `POST /api/auth/login`, then paste the token into **Authorize** on `/docs`.
The admin account comes from `ADMIN_EMAIL` and `ADMIN_PASSWORD`. Example settings: `.env.example`.

## Feature status

| Item | Status |
|---|---|
| M1 auth and roles, M2 order states, M3 rider locations | Done, automated tests |
| M4 dispatch, M5 live tracking, M6 payment webhook | Done, automated tests |
| M7 support assistant | Rules-based without an API key; the model path is tested only with a stub |
| G1 race tests, G2 simulator | Done |
| Batching, surge-aware, rate limiting | Done (basic) |
| Frontend | Not built (optional) |

## AI usage log

| Who | What |
|---|---|
| Claude (Anthropic) | Wrote the application code, tests, simulator, deployment files and documentation from the problem statement, and ran the tests and load runs |
| Author | Set up Docker and ran the app locally, published the repository, deployed it on Render and ran a 200-order simulation against the live server, with step-by-step guidance from Claude |

## Architecture

See also [ARCHITECTURE.md](ARCHITECTURE.md) for the data model and trade-offs.

```mermaid
flowchart LR
  C[Customer / Restaurant / Rider] -->|HTTP| API
  P[Payment provider] -->|signed webhook| API
  API -->|Lua: validate + write + XADD| R[(Redis)]
  R -->|dispatch:stream| W[Dispatch worker]
  W -->|Lua: pick rider + reserve + offer| R
  R -->|pub/sub| RT[SSE gateway] --> C
```

| Module | Contents |
|---|---|
| `app/main.py` | HTTP routes, roles, errors |
| `app/scripts.py` | every atomic state change (Lua) |
| `app/worker.py` | queue consumer, offer expiry, retries, offline sweep |
| `app/realtime.py` | SSE fan-out |
| `app/geo.py`, `app/delays.py` | ETA, routes, delay classification |
| `app/support.py` | support assistant and its tools |

The HTTP request never dispatches. Marking an order READY adds it to a Redis Stream in the
same script as the status change, so an order cannot be READY and missing from the queue.
A crashed worker's unacknowledged entries are reclaimed with `XAUTOCLAIM`.

## Walkthrough answers

**How is double assignment prevented?** Offering and accepting are Lua scripts, which Redis
runs one at a time. The offer script refuses an order that already has a rider or a pending
offer, and reserves a capacity slot in `rider:{id}:slots` before the offer exists. So there is
at most one live offer per order, and `held + offered <= capacity` for every rider. Accept
re-checks that the offer is pending, unexpired and still the order's current offer. This holds
with any number of API processes and workers; the tests run three.

**What if a rider accepts after the timeout?** They get `410 OFFER_EXPIRED`. The deadline is
checked inside the accept script, so it does not matter whether the expiry timer has run yet.
If it has not, accept itself releases the slot and requeues the order. Retrying a successful
accept returns 200 again.

**How do location writes scale?** One ping is one round trip: `GEOADD`, `ZADD` (last seen) and
a few reads, with no disk-backed row per ping. Only the latest position is kept. 100 riders is
20 pings/s; 10,000 riders would be 2,000/s. Beyond one Redis node, shard by city
(`riders:geo:{city}`). The scripts currently build keys at run time, so Redis Cluster would
also need hash-tagged keys declared per city.

**Offline riders:** dispatch ignores anyone silent for 60 s even before the sweeper removes them.

## API

Auth is `Authorization: Bearer <JWT>`. Errors are always
`{"error": {"code", "message", "details"?}}`.

`POST /api/orders` body (the restaurant sets no menu, so item prices come from the client, a mock):

```json
{"restaurant_id": "rest_...", "items": [{"name": "dosa", "qty": 2, "price": 90}],
 "drop": {"lat": 12.97, "lng": 77.59}}
```

`items` and `drop` are optional (default: one item at 100; the customer's location, else the
restaurant's). Reusing an `Idempotency-Key` with the same body returns the same order with
`Idempotent-Replayed: true`; with a different body, 409.

`POST /api/orders/:id/status` takes `{"status": "..."}`.

| Transition | Who |
|---|---|
| PLACED → ACCEPTED (only after payment) | restaurant |
| ACCEPTED → READY | restaurant |
| READY → PICKED_UP → DELIVERED | assigned rider |
| PLACED → CANCELLED | customer, restaurant |
| ACCEPTED / READY → CANCELLED | restaurant |

Admin may perform any legal transition. A paid order that is cancelled becomes `REFUND_PENDING`.

Other endpoints: `/api/auth/register`, `/api/auth/login`, offer `reject`,
`/api/riders/:id/route`, `/api/ops/delays`, `/api/ops/overview`.

### Tracking (SSE)

`GET /api/orders/:id/track` with a Bearer header, or `?token=` for browser `EventSource`.
Events: `snapshot`, `status`, `offer`, `assigned`, `location`. Each `data` is
`{id, status, rider_id, rider_location, eta_seconds, eta_at}`. Comment heartbeats every 10 s;
the stream closes after DELIVERED or CANCELLED.

ETA is straight-line distance × 1.3 at the rider's smoothed speed (default 20 km/h), plus
handover and remaining preparation time, following the planned route for batched orders.

### Payment webhook

`X-Signature: t=<unix>,v1=<hex HMAC-SHA256(secret, "<t>.<raw body>")>`. Bad or older than
300 s: 401. A repeated event id: 200 with `"duplicate": true` and no effect. Wrong amount: 422.

### AI support (M7)

`POST /api/support/ask` `{"question": "why is it late?", "order_id": "optional"}`.
Facts come only from three tools (`list_my_orders`, `get_order`, `get_delay_analysis`) scoped to
the caller; `tool_calls` in the response shows what ran. With `ANTHROPIC_API_KEY` set, a model
drives the tools, and a reply claiming a different status is replaced by the templated one.
That check is keyword-based. Without a key, a deterministic router calls the same tools.
Delay reasons for ops are rule-based from timestamps (`app/delays.py`).

## Bonus

- **Batching:** a rider already holding a not-yet-picked-up order from the same restaurant, with
  drops within 2 km, is preferred if at most 500 m farther than the nearest free rider.
- **Surge-aware:** when waiting orders outnumber online riders, that allowance grows to 1500 m.
- **Rate limiting:** per user on orders, pings and support; per IP on auth. 429 + `Retry-After`.

## Configuration

| Variable | Default |
|---|---|
| `REDIS_URL` | `redis://127.0.0.1:6379/0` (`rediss://` works) |
| `JWT_SECRET` | random, stored in Redis |
| `WEBHOOK_SECRET` | `whsec_aiopen_r2_test` |
| `ENABLE_EVAL` | `false`. When true, anyone can mint test actors |
| `SEED_DEMO` | same as `ENABLE_EVAL` |
| `ADMIN_EMAIL`, `ADMIN_PASSWORD` | unset (no admin) |
| `OFFER_TIMEOUT_S` / `OFFLINE_AFTER_S` | 30 / 60 |
| `DISPATCH_RADIUS_M` | 5000 |
| `RUN_WORKER` | true (set false and run `python -m app.worker` separately) |
| `REASSIGN_ON_OFFLINE` | false: true requeues a silent rider's not-yet-picked-up orders |
| `AUTO_ACCEPT_ON_PAYMENT` | false: true skips the restaurant's accept step |
| `RATE_LIMIT_ENABLED` | true |
| `ANTHROPIC_API_KEY`, `ANTHROPIC_MODEL` | unset, `claude-haiku-5-5` |

## Measured

100 riders, 300 orders over 120 s, one API process on 2 CPUs, default 30 s offer window:
300 assigned and delivered, 0 double assignments, 0 riders over capacity. Ready→assigned
p50 0.6 s, p95 1.1 s, max 61 s (7 offers were deliberately left to time out).

## Limits

- Redis is the only datastore. Use AOF persistence and `noeviction`; a production system would
  keep orders and payments in Postgres.
- Riders use straight-line distance, not road routing.
- A small built-in Redis client (`app/redis_client.py`) is used instead of `redis-py`.
