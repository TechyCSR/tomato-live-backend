# Tomato Live Backend

High-concurrency food delivery order dispatch and live tracking backend built with **Python 3.12**, **FastAPI**, **PostgreSQL 16**, **Redis 7**, **SSE**, and **AI Tool-Calling**.

## Architecture

- **Order API (`app/api/routers/`)**: Role-based JWT auth (`customer`, `restaurant`, `rider`, `admin`), unified JSON error envelope, idempotent order creation (`Idempotency-Key`), and HMAC-SHA256 webhook verification.
- **Async Dispatch Worker (`app/worker/`)**: Driven by Redis Streams (`stream:dispatch`), Redis GEO (`riders:geo`), 30-second offer expiry sweeps (`dispatch:offer_expiries`), backoff retries for surge queues, and 60-second offline rider reaping. Runs in-process via FastAPI lifespan by default (`RUN_WORKER_IN_PROCESS=true`) or standalone via `python3 -m app.worker.main`.
- **Location & Live Tracking (`app/services/location_service.py`, `app/db/pubsub.py`, `app/api/routers/tracking.py`)**: High-frequency 5s GPS ingestion into Redis GEO + `riders:last_seen` ZSET, real-time Haversine ETA updates, and a single shared Redis `PSUBSCRIBE order:events:*` Pub/Sub hub fanning out to in-memory `asyncio.Queue`s per SSE subscriber.
- **Audit Timeline & Rider Stats (`app/models/domain.py`, `alembic/versions/0002_order_timeline_and_indexes.py`)**: Immutable `order_events` timeline (`GET /api/orders/:id/events`) and rider capacity/load stats (`GET /api/riders/:id/stats`).
- **AI Support (`app/services/support_service.py`)**: `POST /api/support/ask` executes read-only Postgres/Redis tools (`get_order_snapshot`, `get_order_tracking`, `get_dispatch_telemetry`, `get_order_timeline`, `classify_delay`) so responses never hallucinate order state.

## Quickstart (Docker Compose)

```bash
cp .env.example .env
docker compose up --build
```

- OpenAPI Docs: `http://localhost:8000/docs`
- Healthcheck: `http://localhost:8000/health`

## Local Development & Running Tests

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt

# Start Postgres & Redis
docker compose up -d postgres redis

# Run migrations & API server
python3 -u run.py
```

### Run Integration & G1 Race-Condition Tests

```bash
pytest -v
```

### Run G2 Load Simulator (100 Riders, 200 Orders)

```bash
python3 scripts/simulate.py --base-url http://localhost:8000 --orders 200 --riders 100
```

## Zoho Catalyst AppSail Deployment

This repository includes `app-config.json` and `run.py` tailored for **Zoho Catalyst AppSail**:

- `run.py` binds to `0.0.0.0` and reads `X_ZOHO_CATALYST_LISTEN_PORT` (falling back to `PORT`, then `8000`).
- `RUN_WORKER_IN_PROCESS=true` keeps the async dispatch worker, offer expiry sweeper, and offline reaper running inside the single AppSail service.
- `AUTO_RUN_MIGRATIONS=true` automatically applies Alembic migrations (`alembic upgrade head`) on startup.
- Managed SSL connections (`postgresql+asyncpg://...?sslmode=require` / `postgres://...` and `rediss://...`) are normalized automatically in `app/db/session.py` (`ssl=True` in `connect_args`) and `app/db/redis.py` (`BlockingConnectionPool` capped at `max_connections=15`, `stream:dispatch` trimmed via `maxlen=5000`).
- `.catalystignore` excludes local `.venv`, `.env`, tests, and caches while bundling `cp312` dependencies into `./lib` for `python_3_12`.

### Deploy Steps

1. Provision external managed PostgreSQL 16 and Redis 7 instances.
2. Configure environment variables in AppSail (or `app-config.json`):
   - `DATABASE_URL` (`postgresql+asyncpg://...` or `postgres://...?sslmode=require`)
   - `REDIS_URL` (`rediss://...` or `redis://...`)
   - `JWT_SECRET` (strong random secret)
   - `WEBHOOK_SECRET` (`whsec_aiopen_r2_test` for eval, or production webhook secret)
   - `ENABLE_EVAL_ENDPOINTS` (`true` for evaluation, `false` in production)
   - `OPENAI_API_KEY` (optional; deterministic tool-backed responder is used when unset)
3. Deploy via Catalyst CLI:
   ```bash
   catalyst deploy
   ```
