# Architecture

## Diagram

```mermaid
flowchart LR
  C[Customer / Restaurant / Rider] -->|HTTP| API
  P[Payment provider] -->|signed webhook| API
  API -->|Lua: validate, write, enqueue| R[(Redis)]
  R -->|dispatch:stream| W[Dispatch worker]
  W -->|Lua: pick rider, reserve, offer| R
  R -->|pub/sub| RT[SSE gateway] --> C
```

One deployable holds the API, SSE gateway and worker. The worker can also run on its own
(`RUN_WORKER=false`, then `python -m app.worker`). Dispatch never runs inside an HTTP request.

## Order states

```
PLACED -> ACCEPTED -> READY -> PICKED_UP -> DELIVERED
   \________\__________\-> CANCELLED
```

## Data model (Redis)

| Key | Type | Holds |
|---|---|---|
| `user:{id}`, `email:{address}` | hash, string | profile, login lookup |
| `order:{id}` | hash | status, total, payment status, rider, timestamps |
| `order:{id}:tried` | set | riders already offered in this round |
| `offer:{id}` | hash | pending, accepted, expired, rejected or cancelled |
| `offers:expiry` | sorted set | offer deadlines |
| `rider:{id}:slots` | set | orders using capacity (offered or assigned) |
| `rider:{id}:assigned`, `rider:{id}:offers` | set | accepted orders, pending offers |
| `riders:geo`, `riders:seen` | geo, sorted set | position and last ping of online riders |
| `dispatch:stream`, `dispatch:delayed` | stream, sorted set | work queue, retries |
| `orders:waiting`, `orders:all`, `customer:{id}:orders` | sorted set | indexes |
| `webhook:{event_id}` | string | processed payment events |

## Correctness

Every check-then-write (create, status change, offer, accept, release, payment) is one Lua
script, so Redis runs it atomically across any number of API processes and workers.

## Trade-offs

| Choice | Gain | Cost |
|---|---|---|
| Redis as the only datastore | atomic scripts, one service to run | weak durability; orders and payments belong in Postgres in production |
| Redis Streams as the queue | status change and enqueue happen together | ties the queue to the datastore |
| SSE, not WebSocket | simple one-way stream, browser reconnects | no client-to-server messages |
| Straight-line distance x 1.3 | no map provider | ETAs ignore roads and traffic |
| Small built-in Redis client | few dependencies | less tested than `redis-py` |
| Single Redis node | keys can be built inside scripts | Redis Cluster would need hash-tagged keys per city |
