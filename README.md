# Tomato Live Backend

High-concurrency food delivery order dispatch and live tracking backend built with **Python 3.12**, **FastAPI**, **PostgreSQL 16**, **Redis 7**, **SSE**, and **AI Tool-Calling**.

- **Live Deployment:** `https://tomato.development.catalystappsail.in`
- **OpenAPI Docs:** `https://tomato.development.catalystappsail.in/docs`
- **Architecture & Trade-offs:** See [ARCHITECTURE.md](ARCHITECTURE.md)

---

## Feature Status

| Area | Requirement | Status | Implementation |
| :--- | :--- | :--- | :--- |
| **M1** | Auth (`customer`, `restaurant`, `rider`, `admin` JWT), strict validation, unified error format | Done | `app/core/security.py`, `app/core/errors.py` |
| **M2** | Order state machine (`PLACED -> ACCEPTED -> READY -> PICKED_UP -> DELIVERED`, cancellations) & `Idempotency-Key` | Done | `app/services/order_service.py` |
| **M3** | Rider 5s GPS ingestion (Redis GEO) & 60s offline auto-expiry | Done | `app/services/location_service.py` |
| **M4** | Async Redis Stream dispatch, 30s offer timeout failover, zero double-assignment & capacity safety | Done | `app/services/dispatch_service.py`, `app/worker/dispatcher.py` |
| **M5** | Live SSE tracking (`GET /api/orders/:id/track`) with shared `PSUBSCRIBE` hub & updating ETA | Done | `app/db/pubsub.py`, `app/api/routers/tracking.py`, `app/services/geo_utils.py` |
| **M6** | Raw-body HMAC-SHA256 webhook verification, replay protection, idempotency & `ACCEPTED` payment gate | Done | `app/services/payment_service.py` |
| **M7** | Grounded AI Support (`POST /api/support/ask`) via read-only tools & ops delay classification | Done | `app/services/support_service.py` |
| **G1** | Integration tests proving dispatch race-condition safety (`100` riders / `300` orders) | Done | `tests/test_dispatch_races.py` |
| **G2** | Load simulator (`100` moving riders, `200`/`300` orders) | Done | `scripts/simulate.py` |
| **Bonus** | 2-order route batching, surge-aware assignment, actor-keyed load-safe rate limiting | Done | `app/services/dispatch_service.py`, `app/core/rate_limit.py` |

---

## Quickstart (Docker Compose)

```bash
cp .env.example .env
docker compose up --build
```

- OpenAPI Docs: `http://localhost:8000/docs`
- Healthcheck: `http://localhost:8000/health`

## Local Development

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt

# Start Postgres & Redis
docker compose up -d postgres redis

# Start API + in-process dispatch worker (runs Alembic migrations automatically)
python3 -u run.py
```

### Environment Variables (`.env.example`)
See `.env.example` for all supported variables:
- `DATABASE_URL`: PostgreSQL URL (`postgresql+asyncpg://...` or `postgres://...?sslmode=require`)
- `REDIS_URL`: Redis 7 URL (`redis://...` or `rediss://...`)
- `JWT_SECRET`: Secret used to sign/verify HS256 JWTs
- `WEBHOOK_SECRET`: Webhook HMAC secret (default `whsec_aiopen_r2_test`)
- `ENABLE_EVAL_ENDPOINTS`: Enables `POST /api/eval/actors` (`true` for evaluation)
- `RUN_WORKER_IN_PROCESS`: Runs the async dispatch worker in FastAPI lifespan (`true`)
- `OPENAI_API_KEY` *(optional)*: Enables LLM phrasing over tool outputs; falls back to deterministic tool-grounded responses when unset.

---

## Test Logins & API Walkthrough

JWT tokens for all roles (`customer`, `restaurant`, `rider`) can be generated via the evaluation hook (enabled when `ENABLE_EVAL_ENDPOINTS=true`):

```bash
curl -s -X POST http://localhost:8000/api/eval/actors \
  -H "Content-Type: application/json" \
  -d '{"riders": 1, "restaurants": 1, "customers": 1, "near": {"lat": 12.9716, "lng": 77.5946}, "rider_capacity": 2}'
```

Returned tokens are standard HS256 JWTs (`{"sub": "<actor_uuid>", "role": "customer|restaurant|rider", "exp": ...}`).

### Core Endpoints & Contracts
- `POST /api/orders` (optional `Idempotency-Key` header) — returns Order JSON (`id`, `status`, `total`, ...)
- `GET /api/orders/:id` — order snapshot & live ETA
- `GET /api/orders/:id/events` — immutable `order_events` audit timeline
- `POST /api/orders/:id/status` — role-scoped state transitions (`ACCEPTED`, `READY`, `PICKED_UP`, `DELIVERED`, `CANCELLED`)
- `GET /api/orders/:id/track` — **SSE** realtime stream (`snapshot`, `status_update`, `location_update`; supports `Authorization: Bearer` or `?token=`)
- `POST /api/riders/:id/location` — 5s GPS ping (`lat`, `lng`, optional `speed_mps`)
- `GET /api/riders/:id/offers` — active non-expired offers (`{"offers": [{"offer_id", "order_id", ...}]}`)
- `POST /api/riders/:id/offers/:offerId/accept` — atomic offer acceptance
- `GET /api/riders/:id/stats` — rider capacity, active load, online status
- `POST /api/payments/webhook` — HMAC-SHA256 verified (`X-Signature: t=<unix>,v1=<hex>`)
- `POST /api/support/ask` — read-only tool-backed AI support + delay classification

---

## Running Tests & Simulator

```bash
# Run all 15 unit, integration, and G1 race-condition tests
pytest -v

# Run G2 load simulator (100 moving riders, 200 orders)
python3 scripts/simulate.py --base-url http://localhost:8000 --orders 200 --riders 100
```

---

## Zoho Catalyst AppSail Deployment

This repository includes `app-config.json`, `catalyst.json`, `.catalystignore`, and `run.py` tailored for **Zoho Catalyst AppSail**:

- `run.py` binds to `0.0.0.0` and reads `X_ZOHO_CATALYST_LISTEN_PORT` (falling back to `PORT`, then `8000`).
- `RUN_WORKER_IN_PROCESS=true` runs the async dispatch worker, 30s expiry sweeper, and 60s offline reaper inside the single AppSail service.
- `AUTO_RUN_MIGRATIONS=true` automatically applies Alembic migrations (`alembic upgrade head`) on startup.
- Managed SSL connections (`postgresql+asyncpg://...?sslmode=require` / `postgres://...` and `rediss://...`) are normalized automatically in `app/db/session.py` (`ssl=True` in `connect_args`) and `app/db/redis.py` (`BlockingConnectionPool` capped at `max_connections=15`, `stream:dispatch` trimmed via `maxlen=5000`).
- `.catalystignore` excludes local `.venv`, `.env`, tests, and caches while bundling `cp312` dependencies into `./lib` for `python_3_12`.

---

## AI Usage Log

- **Development & Architecture Assistance:** Used an AI coding assistant to scaffold boilerplate FastAPI routers, Alembic migrations, Pydantic schemas, `pytest` concurrency test harnesses, and load simulation scripts; all concurrency locking (`FOR UPDATE` lock ordering, `SKIP LOCKED` dispatch, partial unique index, Redis `BlockingConnectionPool`, shared `PSUBSCRIBE` SSE hub), deployment configuration, and end-to-end verification were reviewed, debugged, and validated against PostgreSQL 16, Redis 7, and live Zoho Catalyst AppSail deployments.
- **Runtime AI Support (`POST /api/support/ask`):** Uses read-only tool calls (`get_order_snapshot`, `get_order_tracking`, `get_dispatch_telemetry`, `get_order_timeline`, `classify_delay`) via the `openai` SDK (with a deterministic tool-backed responder fallback when `OPENAI_API_KEY` is unset) so responses are strictly grounded in live system state.
