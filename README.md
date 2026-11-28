# RailRush — Concurrency-Safe Flash Booking Engine

Tatkal/BookMyShow-style ticket booking backend that guarantees **zero
overselling** under massive concurrent load. The hard problem: *N* seats,
thousands of simultaneous requests, strict correctness (never sell the same
seat twice) and fairness (first-come first-served) — without falling apart.

## Architecture

```
          ┌──────────┐    202 Accepted (requestId)
Client ──▶│   API    │──────────────────────────────────┐
          │ Express  │                                  │
          └────┬─────┘                                  ▼
               │ produce booking.requested         ┌─────────┐
               ▼           key=eventId             │ Client  │
          ┌──────────┐  ──────────────────────▶    │   WS    │
          │  Kafka   │ (per-event FIFO order)      │ listener│
          └────┬─────┘                             └────▲────┘
               │ consume                                │ position/ready
               ▼                                        │
         ┌───────────┐  reserveOrQueue (Lua, atomic)    │
         │  Worker   │──────────────▶ ┌───────────────┐ │
         └─────┬─────┘                │     Redis     │ │  pub/sub
               │  INSERT booking HELD │ available_sea │─┘  queue-updates
               ▼  FOR UPDATE SKIP     │ queue:{evt}   │
         ┌───────────┐    LOCKED      │ hold:{evt}:{s}│ EX=300s
         │ Postgres  │                └───────┬───────┘
         │ events    │                        │
         │ seats     │                   __keyevent__:expired
         │ bookings  │                        │
         └───────────┘                        ▼
                                        ┌──────────┐
                                        │ Sweeper  │
                                        │ release+ │
                                        │ promote  │
                                        └──────────┘
```

## Correctness model (the whole point)

The classic race:

> Request A reads `available = 1`, Request B reads `available = 1`,
> both decrement and book → **oversell**.

We eliminate it in one place: [`RESERVE_OR_QUEUE`](src/redis/scripts.js) is
a Lua script run by Redis single-threaded. In one atomic step it either:

1. `DECR available_seats:{eventId}` → reservation granted, or
2. `ZADD queue:{eventId} <arrivalMs> <userId>` → waiter enqueued.

No interleaving is possible. A second Lua script, `RELEASE_AND_PROMOTE`,
atomically returns a seat to inventory **or** promotes the earliest waiter
— so a freed seat never leaks into limbo.

Correctness is verified by [tests/concurrency.test.js](tests/concurrency.test.js):
**1000 concurrent requests × 10 seats, repeated 5× per run**, asserting
exactly 10 HELD rows, zero duplicate `seat_id`, Redis counter never negative.

## Component map (what each bullet in the CV maps to)

| Claim | Code |
|---|---|
| Kafka ordered intake | `src/routes/booking.js` (publish, key=eventId) → `src/kafka/consumer.js` |
| Atomic decrement via Lua | `src/redis/scripts.js:RESERVE_OR_QUEUE` |
| 1000-vs-10 concurrency proof | `tests/concurrency.test.js` |
| FIFO virtual queue | `queue:{eventId}` sorted set, score = arrival ms |
| TTL hold → auto-release | `hold:{eventId}:{seatId} EX=300` + `src/services/expirySweeper.js` |
| Reassign on expiry | `src/redis/scripts.js:RELEASE_AND_PROMOTE` |
| Live queue position | `src/ws/server.js` + Redis pub/sub `queue-updates:{eventId}` |
| Durable source of truth | Postgres `seats` / `bookings` + `FOR UPDATE SKIP LOCKED` |
| Container stack | `Dockerfile` + `docker-compose.yml` (4 app services + infra) |
| Autoscaling | `k8s/hpa.yaml` on api/ws/worker |
| CI | `.github/workflows/ci.yml` runs full Jest including concurrency on every push |

## Quick start

```bash
cd railrush
docker-compose up -d           # kafka + zookeeper + redis + postgres + 4 app services
docker-compose exec api npm run seed   # creates 1 event with 10 seats, prints SEED_EVENT_ID
curl -X POST http://localhost:3000/book/1 \
  -H 'content-type: application/json' \
  -d '{"userId":"alice"}'
# → 202 { requestId, status: "ACCEPTED" }
curl http://localhost:3000/queue/1     # { availableSeats: 9, queueLength: 0 }
```

## Running the concurrency proof locally

Infra only (no app services), then Jest against it:

```bash
docker-compose up -d redis postgres
npm install
npm run migrate
npm test
# ↑ runs the 1000-vs-10 test 5× by default (set REPEAT=20 for CI hammering)
```

## Load test (end-to-end, through Kafka)

```bash
docker-compose up -d
docker-compose exec api npm run seed
node scripts/loadtest.js --event 1 --n 1000
# prints { held: 10, queued: 990, p99: … }
```

## Kubernetes (minikube / kind)

```bash
docker build -t railrush:local .
minikube image load railrush:local
kubectl apply -f k8s/
kubectl get hpa -w
# then run the load test against the api Service and watch pods scale
```

## Endpoints

| Method | Path | Body / Headers | Returns |
|---|---|---|---|
| GET | `/health` | — | `{ status, checks }` |
| POST | `/book/:eventId` | `{userId}` | `202 {requestId}` (Kafka path) |
| POST | `/book-sync/:eventId` | `{userId}` | `201 HELD` or `409 QUEUED` (bypasses Kafka, used by load test) |
| POST | `/confirm/:requestId` | — | upgrades HELD → CONFIRMED (seat BOOKED) |
| GET | `/booking/:requestId` | — | the Postgres row |
| GET | `/queue/:eventId` | — | `{availableSeats, queueLength}` |
| GET | `/queue/:eventId/rank/:userId` | — | `{rank}` or null |
| WS | `ws://ws:3001` | send `{type:"subscribe",eventId,userId}` | pushes `{type:"position", rank, availableSeats}` on every change |

## Design notes

**Why key Kafka by `eventId`?** Fairness: all requests for one event hit one
partition → one consumer → strict arrival order. Different events still
parallelize across partitions. If you cared only about throughput and not
fairness, keying by `requestId` would spread load but let a user who
arrived later jump ahead. Redis Lua still guarantees correctness either
way — Kafka ordering is purely the fairness mechanism.

**Why `FOR UPDATE SKIP LOCKED` on seat selection?** Multiple workers can
run `handleBookingRequest` in parallel after Redis says "yes". Without
`SKIP LOCKED`, they'd queue on the same row in Postgres and serialize.
With it, each worker grabs a different `AVAILABLE` row on the first try.

**Why a TTL key for holds (not just `held_until` in Postgres)?** Redis
keyspace notifications give us an event-driven release (sub-second) with
no polling. The `held_until` column is still the Postgres source of truth
if Redis is cold-started — a cron reconciliation is a straightforward
follow-up.

**Known trade-offs.** Per-event Kafka partitioning serializes a single
event's worker throughput — fine for the target scale (one Tatkal window
per event), but if a *single* event needed millions of concurrent requests
you'd shard the atomic counter across `available_seats:{eventId}:{shard}`
and reconcile.
