import hashlib
import hmac
import json
import time
from collections.abc import AsyncGenerator
from typing import Any
from uuid import UUID

import httpx
import pytest_asyncio

from app.core.config import get_settings
from app.db.migrations import run_migrations
from app.db.pubsub import close_pubsub_hub
from app.db.redis import close_redis, get_redis
from app.db.session import close_db, get_session_factory
from app.main import create_app


def sign_webhook(body_dict: dict[str, Any], timestamp: int | None = None, secret: str | None = None) -> tuple[bytes, str]:
    """Generate raw JSON bytes and valid X-Signature header for webhook tests."""
    settings = get_settings()
    sec = secret or settings.webhook_secret
    ts = int(time.time()) if timestamp is None else timestamp
    raw = json.dumps(body_dict, separators=(",", ":")).encode("utf-8")
    sig = hmac.new(sec.encode("utf-8"), f"{ts}.".encode("utf-8") + raw, hashlib.sha256).hexdigest()
    return raw, f"t={ts},v1={sig}"


@pytest_asyncio.fixture(scope="session", autouse=True)
async def setup_database():
    await run_migrations()
    yield
    await close_pubsub_hub()
    await close_redis()
    await close_db()


@pytest_asyncio.fixture
async def client() -> AsyncGenerator[httpx.AsyncClient, None]:
    """Provide an AsyncClient wired directly to the FastAPI app without in-process worker."""
    settings = get_settings()
    orig_worker = settings.run_worker_in_process
    orig_mig = settings.auto_run_migrations
    settings.run_worker_in_process = False
    settings.auto_run_migrations = False

    app = create_app()
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as ac:
        yield ac

    settings.run_worker_in_process = orig_worker
    settings.auto_run_migrations = orig_mig


@pytest_asyncio.fixture
async def db_session():
    factory = get_session_factory()
    async with factory() as session:
        yield session


@pytest_asyncio.fixture(autouse=True)
async def clean_redis_geo():
    """Keep Redis GEO / ZSET / Stream keys isolated across tests."""
    redis = get_redis()
    await redis.flushdb()
    yield


async def seed_actors(
    client: httpx.AsyncClient,
    riders: int = 2,
    restaurants: int = 1,
    customers: int = 1,
    lat: float = 12.9716,
    lng: float = 77.5946,
    rider_capacity: int = 2,
) -> dict[str, Any]:
    resp = await client.post(
        "/api/eval/actors",
        json={
            "riders": riders,
            "restaurants": restaurants,
            "customers": customers,
            "near": {"lat": lat, "lng": lng},
            "rider_capacity": rider_capacity,
        },
    )
    assert resp.status_code == 200, resp.text
    return resp.json()


async def create_paid_order(
    client: httpx.AsyncClient,
    customer_token: str,
    restaurant_id: str | UUID,
    total: float = 25.0,
    idempotency_key: str | None = None,
) -> dict[str, Any]:
    headers = {"Authorization": f"Bearer {customer_token}"}
    if idempotency_key:
        headers["Idempotency-Key"] = idempotency_key
    resp = await client.post(
        "/api/orders",
        headers=headers,
        json={
            "restaurant_id": str(restaurant_id),
            "items": [{"name": "Masala Dosa", "quantity": 1, "unit_price": total}],
            "delivery_location": {"lat": 12.9816, "lng": 77.6046},
        },
    )
    assert resp.status_code == 201, resp.text
    order = resp.json()

    raw, sig = sign_webhook(
        {
            "id": f"evt_{order['id']}",
            "type": "payment.succeeded",
            "data": {"order_id": order["id"], "amount": total},
        }
    )
    wh_resp = await client.post(
        "/api/payments/webhook",
        content=raw,
        headers={"X-Signature": sig, "Content-Type": "application/json"},
    )
    assert wh_resp.status_code == 200, wh_resp.text
    return order
