import ssl
from typing import Any

import redis.asyncio as aioredis

from app.core.config import get_settings

# Canonical Redis keys
RIDERS_GEO_KEY = "riders:geo"
RIDERS_LAST_SEEN_KEY = "riders:last_seen"
DISPATCH_STREAM_KEY = "stream:dispatch"
DISPATCH_GROUP_NAME = "dispatchers"
OFFER_EXPIRIES_ZSET_KEY = "dispatch:offer_expiries"
RETRY_BACKOFF_ZSET_KEY = "dispatch:retry_backoff"


def rider_active_orders_key(rider_id: str) -> str:
    return f"rider:active_orders:{rider_id}"


def order_events_channel(order_id: str) -> str:
    return f"order:events:{order_id}"


_redis_client: aioredis.Redis | None = None


def get_redis() -> aioredis.Redis:
    """Return lazily initialized async Redis client backed by BlockingConnectionPool (max 15)."""
    global _redis_client
    if _redis_client is None:
        settings = get_settings()
        kwargs: dict[str, Any] = {
            "decode_responses": True,
            "health_check_interval": 30,
            "socket_keepalive": True,
            "max_connections": 15,
            "timeout": 10.0,
        }
        if settings.redis_url.startswith("rediss://") and settings.redis_ssl_insecure:
            kwargs["ssl_cert_reqs"] = ssl.CERT_NONE
        pool = aioredis.BlockingConnectionPool.from_url(settings.redis_url, **kwargs)
        _redis_client = aioredis.Redis(connection_pool=pool)
    return _redis_client


async def close_redis() -> None:
    """Close Redis connection pool on shutdown."""
    global _redis_client
    if _redis_client is not None:
        await _redis_client.aclose()
        _redis_client = None
