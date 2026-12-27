# Tomato Live — Architecture & Design

## 1. System Architecture Diagram

```mermaid
flowchart LR
    Client["Customers / Restaurants / Riders"] -->|"HTTPS + JWT / HMAC"| API["FastAPI Order & Location API"]
    API -->|"ACID Transactions & FOR UPDATE Locks"| PG[("PostgreSQL 16 (Neon)")]
    API -->|"XADD stream:dispatch (maxlen ~5000)"| Redis[("Redis 7 (GEO, ZSET, Streams, Pub/Sub)")]
    API -->|"PSUBSCRIBE order:events:* (1 shared conn)"| Hub["OrderPubSubHub -> asyncio.Queue"]
    Hub -->|"SSE GET /api/orders/:id/track"| Client

    Worker["Async Dispatch Worker (in-process or standalone)"] -->|"XREADGROUP + XAUTOCLAIM"| Redis
    Worker -->|"GEOSEARCH riders:geo + last_seen >= now-60s"| Redis
    Worker -->|"SKIP LOCKED candidate selection & 30s offers"| PG
    Worker -->|"30s expiry sweep & 60s offline reaper"| Redis

    API -->|"Read-only toolkit"| AI["AI Support (OpenAI tool-calling + deterministic fallback)"]
    AI --> PG
    AI --> Redis
```

### Runtime Topology
- **Single Modular Deployable:** The API server, async dispatch worker (`app/worker/dispatcher.py`), 30-second offer expiry sweeper, and 60-second offline rider reaper run cleanly inside one deployable (`RUN_WORKER_IN_PROCESS=true` via FastAPI `lifespan` for Zoho Catalyst AppSail), or can be split into separate API and `python3 -m app.worker.main` processes for multi-replica horizontal scaling.
- **Non-Blocking Dispatch:** Transitioning an order to `READY` commits to PostgreSQL first and pushes an event to Redis Stream `stream:dispatch` (`XADD ... MAXLEN ~ 5000`). HTTP handlers never block waiting on rider matching.

---

## 2. Data Model

### PostgreSQL Schema (`alembic/versions/0001_initial_schema.py` & `0002_order_timeline_and_indexes.py`)

| Table | Purpose | Key Columns & Constraints |
| :--- | :--- | :--- |
| **`actors`** | Base identity & RBAC role | `id` (UUID PK), `role` (`customer \| restaurant \| rider \| admin`), `name` |
| **`restaurants`** | Storefront coordinates | `id` (PK/FK $\rightarrow$ `actors.id`), `name`, `lat`, `lng` |
| **`riders`** | Capacity & online state | `id` (PK/FK $\rightarrow$ `actors.id`), `capacity` (`>= 1`), `active_orders_count` (`CHECK 0 <= active_orders_count <= capacity`), `is_online`, `last_lat`, `last_lng`, `last_ping_at` |
| **`orders`** | Order lifecycle & pricing | `id` (UUID PK), `customer_id`, `restaurant_id`, `assigned_rider_id`, `status` (`PLACED \| ACCEPTED \| READY \| PICKED_UP \| DELIVERED \| CANCELLED`), `payment_status` (`PENDING \| SUCCEEDED \| FAILED`), `dispatch_status` (`NONE \| QUEUED \| OFFERED \| ASSIGNED \| EXHAUSTED`), `items` (JSONB), `total` (`>= 0`), `delivery_lat`, `delivery_lng`, `surge_multiplier`, `eta_seconds`, `cancellation_reason`, lifecycle timestamps |
| **`dispatch_offers`** | 30-second rider offers | `id` (PK), `order_id`, `rider_id`, `status` (`PENDING \| ACCEPTED \| EXPIRED \| REJECTED \| CANCELLED`), `distance_meters`, `batch_order_id`, `expires_at`. **Partial Unique Index:** `uq_one_pending_offer_per_order` on `(order_id) WHERE status = 'PENDING'` |
| **`payment_events`** | Webhook idempotency log | `id` (PK), `external_event_id` (`UNIQUE`), `order_id`, `event_type`, `amount`, `signature_timestamp` |
| **`idempotency_keys`** | Safe `POST /api/orders` retries | `id` (PK), `UNIQUE(actor_id, endpoint, idempotency_key)`, `request_hash`, `state` (`IN_PROGRESS \| COMPLETED`), `response_status`, `response_body` |
| **`order_events`** | Immutable audit timeline | `id` (PK), `order_id`, `event_type`, `actor_id`, `actor_role`, `from_status`, `to_status`, `details` (JSONB), `created_at` |

### Redis Data Structures
- **`riders:geo` (GEO):** Stores `(lng, lat, rider_id)` for sub-millisecond `GEOSEARCH` across expanding radii (`3km -> 6km -> 15km -> 50km`).
- **`riders:last_seen` (ZSET):** Unix epoch timestamp per `rider_id`. Both dispatch reads and a 2s reaper enforce the 60s offline cutoff (`score >= now - 60`).
- **`stream:dispatch` (Stream):** Consumer group `dispatchers` with `XAUTOCLAIM` recovery and `MAXLEN ~ 5000` trimming.
- **`dispatch:offer_expiries` (ZSET):** Scored by `expires_at` epoch; polled every `0.5s` for 30s timeout failover.
- **`dispatch:retry_backoff` (ZSET):** Holds overflow `READY` orders (e.g., 300 orders vs. 200 rider slots) for `1.5s` backoff retries until capacity frees up.
- **`rider:active_orders:{rider_id}` (SET):** Fast lookup for assigned orders during 5s GPS pings.
- **`order:events:{order_id}` (Pub/Sub):** Consumed by a single shared `PSUBSCRIBE order:events:*` connection (`OrderPubSubHub`) fanning out to in-memory `asyncio.Queue`s per SSE subscriber.

---

## 3. Concurrency, Race Safety & Scaling Mechanics

### Preventing Double-Assignment
1. **At Offer Time:** Partial unique index `uq_one_pending_offer_per_order` makes it physically impossible for two riders to hold concurrent `PENDING` offers for the same `order_id`.
2. **At Accept Time (`POST /api/riders/:id/offers/:offerId/accept`):** Acquires PostgreSQL `FOR UPDATE` row locks in a strict global lock order (**`riders` $\rightarrow$ `orders` $\rightarrow$ `dispatch_offers`**) to eliminate deadlocks, and verifies `offer.status == 'PENDING'`, `offer.expires_at > now()`, `order.status == 'READY'`, `order.assigned_rider_id IS NULL`, and `rider.active_orders_count < rider.capacity`.
3. **Capacity Safety Net:** Database `CHECK (active_orders_count >= 0 AND active_orders_count <= capacity)` guarantees a rider can never exceed capacity even under extreme parallel races.
4. **Preventing Lock Convoys:** During 300-order parallel dispatch bursts, `dispatch_order` uses `SELECT ... FOR UPDATE SKIP LOCKED` on candidate `Rider` rows so concurrent worker tasks immediately move to the next free rider instead of stalling behind one busy rider row.

### Late Accept After 30s Timeout
- If the background expiry sweeper runs first, `offer.status` transitions `PENDING -> EXPIRED` (`WHERE status = 'PENDING'`) and re-enqueues `order_id` to `stream:dispatch`; the late `/accept` sees `EXPIRED` and returns `409 OFFER_NOT_PENDING`.
- If `/accept` acquires the lock first after `expires_at <= now()`, `/accept` itself marks `offer.status = 'EXPIRED'`, commits, removes `offer.id` from `dispatch:offer_expiries`, re-enqueues `order_id`, and returns `409 OFFER_EXPIRED`.

### Scaling 5-Second Location Ingestion
- Redis `BlockingConnectionPool` is capped at `max_connections=15` to stay safely within free-tier Redis limits while queueing parallel bursts cleanly.
- Each `POST /api/riders/:id/location` updates `riders:geo` + `riders:last_seen` in a single Redis pipeline, updates the rider's Postgres coordinates, and pushes Haversine ETAs to `order:events:{order_id}` via Pub/Sub.
- SSE subscribers share **one** Redis `PSUBSCRIBE` socket (`OrderPubSubHub`), so 500 concurrent customer tracking streams open **0** additional Redis connections.

---

## 4. Key Trade-Offs

| Decision | Chosen Approach | Alternative | Rationale |
| :--- | :--- | :--- | :--- |
| **Queue & Spatial Store** | Redis Streams + Redis GEO | RabbitMQ/Celery + PostGIS | Single operational dependency, sub-ms spatial reads, native `asyncio`, and zero Celery broker overhead. |
| **Realtime Protocol** | SSE + Shared `PSUBSCRIBE` Hub | WebSockets | Matches `GET /api/orders/:id/track (SSE)`, works cleanly through proxies/AppSail, auto-reconnects, and uses 1 shared Redis Pub/Sub connection. |
| **State Machine vs. Dispatch** | Keep `order.status` strictly `PLACED -> ACCEPTED -> READY -> PICKED_UP -> DELIVERED`; track assignment in `dispatch_status` | Add `ASSIGNED` to `order.status` | Prevents breaking strict M2 assertions expecting `order.status == "READY"` before `PICKED_UP`. |
| **Worker Deployment** | In-process `lifespan` worker (`RUN_WORKER_IN_PROCESS=true`) with standalone mode supported | Mandatory separate worker container | Runs out of the box on single-service PaaS (Zoho Catalyst AppSail) while remaining multi-worker safe via Redis consumer groups + Postgres locks. |
| **AI Support Grounding** | Read-only `OrderSupportToolkit` + optional OpenAI tool loop + deterministic fallback | Unbounded LLM prompt | Guarantees `POST /api/support/ask` never hallucinates order states even in offline/no-API-key test environments. |
