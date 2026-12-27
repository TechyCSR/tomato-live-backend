import json
import time
from datetime import datetime, timezone
from uuid import UUID

from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import get_settings
from app.core.errors import AppError
from app.db.redis import (
    RIDERS_GEO_KEY,
    RIDERS_LAST_SEEN_KEY,
    get_redis,
    order_events_channel,
    rider_active_orders_key,
)
from app.models.domain import Order, OrderStatus, Rider
from app.schemas.contracts import RiderLocationRequest, RiderLocationResponse
from app.services.geo_utils import compute_eta_seconds


async def ingest_rider_location(
    db: AsyncSession,
    rider_id: UUID,
    payload: RiderLocationRequest,
) -> RiderLocationResponse:
    """Record high-frequency GPS ping in Redis GEO/ZSET, update DB, and fan out live ETA."""
    now = datetime.now(timezone.utc)
    now_ts = time.time()
    settings = get_settings()
    redis = get_redis()

    res = await db.execute(
        update(Rider)
        .where(Rider.id == rider_id)
        .values(
            is_online=True,
            last_lat=payload.lat,
            last_lng=payload.lng,
            last_ping_at=now,
        )
        .returning(Rider.id)
    )
    if res.scalar_one_or_none() is None:
        await db.rollback()
        raise AppError(404, "RIDER_NOT_FOUND", f"Rider {rider_id} not found")

    # Update Redis GEO and heartbeat timestamp atomically in a pipeline
    pipe = redis.pipeline()
    pipe.geoadd(RIDERS_GEO_KEY, (payload.lng, payload.lat, str(rider_id)))
    pipe.zadd(RIDERS_LAST_SEEN_KEY, {str(rider_id): now_ts})
    await pipe.execute()

    # Find active orders assigned to this rider (Redis set first, DB fallback)
    active_key = rider_active_orders_key(str(rider_id))
    active_order_ids = await redis.smembers(active_key)

    orders_res = await db.execute(
        select(Order).where(
            Order.assigned_rider_id == rider_id,
            Order.status.in_([OrderStatus.READY.value, OrderStatus.PICKED_UP.value]),
        )
    )
    active_orders = list(orders_res.scalars().all())

    if active_orders:
        speed = payload.speed_mps if payload.speed_mps and payload.speed_mps > 0 else settings.default_rider_speed_mps
        # Sync Redis cache set
        actual_ids = {str(o.id) for o in active_orders}
        if actual_ids != active_order_ids:
            sync_pipe = redis.pipeline()
            sync_pipe.delete(active_key)
            sync_pipe.sadd(active_key, *actual_ids)
            await sync_pipe.execute()

        active_orders.sort(key=lambda o: o.assigned_at or o.created_at)
        for idx, order in enumerate(active_orders):
            extra_leg = 180 * idx
            eta_sec = compute_eta_seconds(
                rider_lat=payload.lat,
                rider_lng=payload.lng,
                restaurant_lat=order.restaurant.lat,
                restaurant_lng=order.restaurant.lng,
                delivery_lat=order.delivery_lat,
                delivery_lng=order.delivery_lng,
                order_status=order.status,
                speed_mps=speed,
                pickup_dwell_seconds=settings.pickup_dwell_seconds,
                extra_leg_seconds=extra_leg,
            )
            order.eta_seconds = eta_sec
            event_payload = {
                "type": "location_update",
                "order_id": str(order.id),
                "status": order.status,
                "dispatch_status": order.dispatch_status,
                "rider_id": str(rider_id),
                "rider_location": {"lat": payload.lat, "lng": payload.lng},
                "eta_seconds": eta_sec,
                "timestamp": now.isoformat(),
            }
            await redis.publish(order_events_channel(str(order.id)), json.dumps(event_payload))
    elif active_order_ids:
        await redis.delete(active_key)

    await db.commit()

    return RiderLocationResponse(
        rider_id=rider_id,
        is_online=True,
        lat=payload.lat,
        lng=payload.lng,
        last_ping_at=now,
        active_orders_updated=len(active_orders),
    )


async def get_rider_live_state(rider_id: UUID) -> dict:
    """Return live Redis coordinates & online status respecting the 60-second offline cutoff."""
    settings = get_settings()
    redis = get_redis()
    cutoff = time.time() - settings.rider_offline_seconds

    pipe = redis.pipeline()
    pipe.zscore(RIDERS_LAST_SEEN_KEY, str(rider_id))
    pipe.geopos(RIDERS_GEO_KEY, str(rider_id))
    last_seen_score, geopos = await pipe.execute()

    if last_seen_score is None or float(last_seen_score) < cutoff:
        return {"is_online": False, "lat": None, "lng": None, "last_seen": last_seen_score}

    coords = geopos[0] if geopos and geopos[0] else None
    if not coords:
        return {"is_online": False, "lat": None, "lng": None, "last_seen": last_seen_score}

    return {
        "is_online": True,
        "lng": float(coords[0]),
        "lat": float(coords[1]),
        "last_seen": float(last_seen_score),
    }


async def reap_offline_riders(db: AsyncSession) -> int:
    """Mark riders silent for >60s as offline in Redis and Postgres."""
    settings = get_settings()
    redis = get_redis()
    cutoff = time.time() - settings.rider_offline_seconds

    stale_ids = await redis.zrangebyscore(RIDERS_LAST_SEEN_KEY, "-inf", cutoff)
    if stale_ids:
        pipe = redis.pipeline()
        pipe.zrem(RIDERS_LAST_SEEN_KEY, *stale_ids)
        pipe.zrem(RIDERS_GEO_KEY, *stale_ids)
        await pipe.execute()

        uuids = []
        for sid in stale_ids:
            try:
                uuids.append(UUID(sid))
            except ValueError:
                continue
        if uuids:
            await db.execute(
                update(Rider)
                .where(Rider.id.in_(uuids), Rider.is_online.is_(True))
                .values(is_online=False)
            )
            await db.commit()
        return len(uuids)

    return 0
