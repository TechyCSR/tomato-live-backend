import json
import time
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from uuid import UUID

from sqlalchemy import func, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import get_settings
from app.core.errors import AppError
from app.db.redis import (
    DISPATCH_STREAM_KEY,
    OFFER_EXPIRIES_ZSET_KEY,
    RETRY_BACKOFF_ZSET_KEY,
    RIDERS_GEO_KEY,
    RIDERS_LAST_SEEN_KEY,
    get_redis,
    order_events_channel,
    rider_active_orders_key,
)
from app.models.domain import (
    DispatchOffer,
    DispatchStatus,
    OfferStatus,
    Order,
    OrderEvent,
    OrderStatus,
    Rider,
)
from app.schemas.contracts import (
    AcceptOfferResponse,
    LatLng,
    OrderResponse,
    RiderOfferItem,
    RiderOffersResponse,
    RiderStatsResponse,
)
from app.services.geo_utils import (
    compute_batch_detour_meters,
    compute_eta_seconds,
    haversine_meters,
)


def serialize_order(order: Order) -> OrderResponse:
    """Serialize ORM Order into strict API OrderResponse (always includes id, status, total)."""
    return OrderResponse(
        id=order.id,
        customer_id=order.customer_id,
        restaurant_id=order.restaurant_id,
        assigned_rider_id=order.assigned_rider_id,
        status=order.status,
        payment_status=order.payment_status,
        dispatch_status=order.dispatch_status,
        items=order.items or [],
        total=float(order.total),
        delivery_location=LatLng(lat=order.delivery_lat, lng=order.delivery_lng),
        surge_multiplier=float(order.surge_multiplier),
        eta_seconds=order.eta_seconds,
        cancellation_reason=order.cancellation_reason,
        created_at=order.created_at,
        paid_at=order.paid_at,
        accepted_at=order.accepted_at,
        ready_at=order.ready_at,
        assigned_at=order.assigned_at,
        picked_up_at=order.picked_up_at,
        delivered_at=order.delivered_at,
        cancelled_at=order.cancelled_at,
    )


async def compute_surge_multiplier(db: AsyncSession) -> Decimal:
    """Compute surge multiplier (1.00 - 2.00) from live READY queue vs free rider capacity."""
    ready_count = (
        await db.execute(
            select(func.count())
            .select_from(Order)
            .where(
                Order.status == OrderStatus.READY.value,
                Order.assigned_rider_id.is_(None),
            )
        )
    ).scalar_one()

    free_slots = (
        await db.execute(
            select(func.coalesce(func.sum(Rider.capacity - Rider.active_orders_count), 0))
            .where(Rider.is_online.is_(True), Rider.active_orders_count < Rider.capacity)
        )
    ).scalar_one()

    if free_slots <= 0:
        return Decimal("2.00") if ready_count > 0 else Decimal("1.00")

    ratio = ready_count / max(int(free_slots), 1)
    if ratio <= 0.5:
        return Decimal("1.00")
    mult = min(2.0, 1.0 + (ratio - 0.5) * 0.5)
    return Decimal(f"{mult:.2f}")


async def enqueue_order_for_dispatch(order_id: UUID, attempt: int = 1) -> None:
    """Push an order onto the Redis Stream (trimmed to ~5000 entries) for async worker dispatch."""
    redis = get_redis()
    await redis.xadd(
        DISPATCH_STREAM_KEY,
        {
            "order_id": str(order_id),
            "attempt": str(attempt),
            "enqueued_at": str(time.time()),
        },
        maxlen=5000,
        approximate=True,
    )


async def _find_geo_candidates(
    restaurant_lat: float,
    restaurant_lng: float,
    radii_km: list[float],
    offline_seconds: int,
) -> list[tuple[UUID, float, float, float]]:
    """
    Query Redis GEO across expanding radii and filter out riders silent for >60s.
    Returns list of (rider_id, distance_meters, rider_lat, rider_lng) sorted by distance.
    """
    redis = get_redis()
    cutoff = time.time() - offline_seconds
    seen: dict[str, tuple[UUID, float, float, float]] = {}

    for radius_km in radii_km:
        results = await redis.geosearch(
            RIDERS_GEO_KEY,
            longitude=restaurant_lng,
            latitude=restaurant_lat,
            radius=radius_km,
            unit="km",
            sort="ASC",
            count=250,
            withdist=True,
            withcoord=True,
        )
        if not results:
            continue

        rider_ids = [str(item[0]) for item in results]
        pipe = redis.pipeline()
        for rid in rider_ids:
            pipe.zscore(RIDERS_LAST_SEEN_KEY, rid)
        scores = await pipe.execute()

        for item, score in zip(results, scores):
            rid_str = str(item[0])
            if rid_str in seen:
                continue
            if score is None or float(score) < cutoff:
                continue
            dist_km = float(item[1])
            coords = item[2]
            try:
                rid_uuid = UUID(rid_str)
            except ValueError:
                continue
            seen[rid_str] = (
                rid_uuid,
                dist_km * 1000.0,
                float(coords[1]),
                float(coords[0]),
            )

        if len(seen) >= 100:
            break

    return sorted(seen.values(), key=lambda x: x[1])


async def dispatch_order(db: AsyncSession, order_id: UUID) -> bool:
    """
    Attempt to create a 30-second dispatch offer for the nearest eligible online rider.
    Supports batching up to 2 orders per route when capacity >= 2.
    Returns True if an offer was created or order already handled, False if scheduled for backoff retry.
    """
    settings = get_settings()
    redis = get_redis()
    now = datetime.now(timezone.utc)

    # Quick pre-check
    order_res = await db.execute(select(Order).where(Order.id == order_id))
    order = order_res.scalar_one_or_none()
    if order is None:
        return True
    if order.status != OrderStatus.READY.value or order.assigned_rider_id is not None:
        return True

    # Check if a live pending offer already exists
    pending_res = await db.execute(
        select(DispatchOffer).where(
            DispatchOffer.order_id == order_id,
            DispatchOffer.status == OfferStatus.PENDING.value,
        )
    )
    existing_pending = pending_res.scalar_one_or_none()
    if existing_pending is not None:
        if existing_pending.expires_at > now:
            return True
        # Expired offer not yet swept; expire it right here
        existing_pending.status = OfferStatus.EXPIRED.value
        existing_pending.responded_at = now
        await db.commit()

    # Riders already offered this order recently in this cycle
    tried_res = await db.execute(
        select(DispatchOffer.rider_id).where(
            DispatchOffer.order_id == order_id,
            DispatchOffer.status.in_([OfferStatus.EXPIRED.value, OfferStatus.REJECTED.value]),
        )
    )
    already_tried = {row[0] for row in tried_res.all()}

    geo_candidates = await _find_geo_candidates(
        restaurant_lat=order.restaurant.lat,
        restaurant_lng=order.restaurant.lng,
        radii_km=settings.search_radii_km,
        offline_seconds=settings.rider_offline_seconds,
    )

    if not geo_candidates:
        await _schedule_retry(order_id, delay_seconds=1.5)
        return False

    candidate_ids = [c[0] for c in geo_candidates]
    rider_rows = (
        await db.execute(
            select(Rider).where(
                Rider.id.in_(candidate_ids),
                Rider.active_orders_count < Rider.capacity,
            )
        )
    ).scalars().all()
    riders_by_id = {r.id: r for r in rider_rows}

    # Count active pending offers per candidate rider to avoid thundering-herd offer flooding
    pending_counts_res = await db.execute(
        select(DispatchOffer.rider_id, func.count(DispatchOffer.id))
        .where(
            DispatchOffer.rider_id.in_(candidate_ids),
            DispatchOffer.status == OfferStatus.PENDING.value,
            DispatchOffer.expires_at > now,
        )
        .group_by(DispatchOffer.rider_id)
    )
    pending_counts = {row[0]: int(row[1]) for row in pending_counts_res.all()}

    # Pre-fetch active orders of candidates with active_orders_count > 0 for batching check
    busy_rider_ids = [r.id for r in rider_rows if r.active_orders_count > 0]
    active_orders_by_rider: dict[UUID, list[Order]] = {}
    if busy_rider_ids:
        active_res = await db.execute(
            select(Order).where(
                Order.assigned_rider_id.in_(busy_rider_ids),
                Order.status.in_([OrderStatus.READY.value, OrderStatus.PICKED_UP.value]),
            )
        )
        for ao in active_res.scalars().all():
            if ao.assigned_rider_id:
                active_orders_by_rider.setdefault(ao.assigned_rider_id, []).append(ao)

    # Filter & score eligible riders (track fallback candidates if all online free riders already tried)
    scored_candidates: list[tuple[float, UUID, float, UUID | None]] = []
    fallback_candidates: list[tuple[float, UUID, float, UUID | None]] = []
    for rid, dist_m, r_lat, r_lng in geo_candidates:
        rider = riders_by_id.get(rid)
        if rider is None:
            continue
        p_count = pending_counts.get(rid, 0)
        if (rider.active_orders_count + p_count) >= rider.capacity:
            continue

        batch_order_id: UUID | None = None
        score = dist_m
        if rider.active_orders_count > 0:
            existing_orders = active_orders_by_rider.get(rid, [])
            if existing_orders:
                first_order = existing_orders[0]
                detour_m = compute_batch_detour_meters(
                    rider_lat=r_lat,
                    rider_lng=r_lng,
                    existing_dest_lat=first_order.delivery_lat,
                    existing_dest_lng=first_order.delivery_lng,
                    new_rest_lat=order.restaurant.lat,
                    new_rest_lng=order.restaurant.lng,
                    new_dest_lat=order.delivery_lat,
                    new_dest_lng=order.delivery_lng,
                )
                if detour_m > settings.batch_max_detour_km * 1000.0:
                    continue
                batch_order_id = first_order.id
                # Prefer completely idle riders first unless batched rider is significantly closer
                score = dist_m + detour_m + 500.0

        candidate_tuple = (score, rid, dist_m, batch_order_id)
        if rid in already_tried:
            fallback_candidates.append(candidate_tuple)
        else:
            scored_candidates.append(candidate_tuple)

    if not scored_candidates and fallback_candidates:
        # All eligible riders were already offered once; allow re-offer after cooldown
        latest_resp = (
            await db.execute(
                select(func.max(DispatchOffer.responded_at)).where(
                    DispatchOffer.order_id == order_id,
                    DispatchOffer.status.in_([OfferStatus.EXPIRED.value, OfferStatus.REJECTED.value]),
                )
            )
        ).scalar_one_or_none()
        if latest_resp is not None and (now - latest_resp).total_seconds() >= 5.0:
            scored_candidates = fallback_candidates

    if not scored_candidates:
        await _schedule_retry(order_id, delay_seconds=1.5)
        return False

    scored_candidates.sort(key=lambda x: x[0])

    # Try candidates in best-score order using strict global lock ordering: riders -> orders -> dispatch_offers
    # First pass uses skip_locked=True to avoid lock convoys under 300-order parallel bursts;
    # if all candidates were momentarily locked by concurrent workers, fall back to a blocking pass.
    for use_skip_locked in (True, False):
        for _, chosen_rid, dist_m, batch_order_id in scored_candidates:
            try:
                rider_stmt = select(Rider).where(Rider.id == chosen_rid)
                rider_stmt = rider_stmt.with_for_update(skip_locked=True) if use_skip_locked else rider_stmt.with_for_update()
                locked_rider = (await db.execute(rider_stmt)).scalar_one_or_none()
                if locked_rider is None:
                    await db.rollback()
                    continue

                locked_order = (
                    await db.execute(
                        select(Order).where(Order.id == order_id).with_for_update()
                    )
                ).scalar_one_or_none()

                if locked_order is None or locked_order.status != OrderStatus.READY.value or locked_order.assigned_rider_id is not None:
                    await db.rollback()
                    return True

                current_pending = (
                    await db.execute(
                        select(func.count())
                        .select_from(DispatchOffer)
                        .where(
                            DispatchOffer.rider_id == chosen_rid,
                            DispatchOffer.status == OfferStatus.PENDING.value,
                            DispatchOffer.expires_at > now,
                        )
                    )
                ).scalar_one()

                if (locked_rider.active_orders_count + int(current_pending)) >= locked_rider.capacity:
                    await db.rollback()
                    continue

                expires_at = now + timedelta(seconds=settings.offer_ttl_seconds)
                offer = DispatchOffer(
                    order_id=order_id,
                    rider_id=chosen_rid,
                    status=OfferStatus.PENDING.value,
                    distance_meters=dist_m,
                    batch_order_id=batch_order_id,
                    created_at=now,
                    expires_at=expires_at,
                )
                db.add(offer)
                locked_order.dispatch_status = DispatchStatus.OFFERED.value
                await db.commit()

                # Schedule 30s expiry check & remove from retry backoff
                pipe = redis.pipeline()
                pipe.zadd(OFFER_EXPIRIES_ZSET_KEY, {str(offer.id): expires_at.timestamp()})
                pipe.zrem(RETRY_BACKOFF_ZSET_KEY, str(order_id))
                await pipe.execute()

                await redis.publish(
                    order_events_channel(str(order_id)),
                    json.dumps(
                        {
                            "type": "dispatch_offered",
                            "order_id": str(order_id),
                            "offer_id": str(offer.id),
                            "rider_id": str(chosen_rid),
                            "expires_at": expires_at.isoformat(),
                        }
                    ),
                )
                return True
            except IntegrityError:
                # Another concurrent dispatcher already created a PENDING offer for this order
                await db.rollback()
                return True

    await _schedule_retry(order_id, delay_seconds=1.5)
    return False


async def _schedule_retry(order_id: UUID, delay_seconds: float = 1.5) -> None:
    redis = get_redis()
    await redis.zadd(RETRY_BACKOFF_ZSET_KEY, {str(order_id): time.time() + delay_seconds})


async def list_rider_offers(db: AsyncSession, rider_id: UUID) -> RiderOffersResponse:
    """Return active, non-expired pending offers for a rider."""
    now = datetime.now(timezone.utc)
    res = await db.execute(
        select(DispatchOffer, Order)
        .join(Order, Order.id == DispatchOffer.order_id)
        .where(
            DispatchOffer.rider_id == rider_id,
            DispatchOffer.status == OfferStatus.PENDING.value,
            DispatchOffer.expires_at > now,
            Order.status == OrderStatus.READY.value,
            Order.assigned_rider_id.is_(None),
        )
        .order_by(DispatchOffer.created_at.asc())
    )
    items: list[RiderOfferItem] = []
    for offer, order in res.all():
        items.append(
            RiderOfferItem(
                offer_id=offer.id,
                order_id=offer.order_id,
                expires_at=offer.expires_at,
                distance_meters=offer.distance_meters,
                restaurant_location=LatLng(
                    lat=order.restaurant.lat, lng=order.restaurant.lng
                ),
                delivery_location=LatLng(
                    lat=order.delivery_lat, lng=order.delivery_lng
                ),
            )
        )
    return RiderOffersResponse(offers=items)


async def accept_offer(
    db: AsyncSession,
    rider_id: UUID,
    offer_id: UUID,
) -> AcceptOfferResponse:
    """
    Atomically accept a pending dispatch offer under strict lock ordering:
    riders -> orders -> dispatch_offers.
    Guarantees zero double-assignments and zero rider capacity violations.
    """
    settings = get_settings()
    redis = get_redis()
    now = datetime.now(timezone.utc)

    # Non-locking lookup to get order_id & verify existence before ordered locking
    lookup = (
        await db.execute(select(DispatchOffer).where(DispatchOffer.id == offer_id))
    ).scalar_one_or_none()
    if lookup is None:
        raise AppError(404, "OFFER_NOT_FOUND", f"Offer {offer_id} not found")
    if lookup.rider_id != rider_id:
        raise AppError(403, "FORBIDDEN", "Offer does not belong to this rider")

    # Acquire locks in global order: riders -> orders -> dispatch_offers
    rider = (
        await db.execute(select(Rider).where(Rider.id == rider_id).with_for_update())
    ).scalar_one_or_none()
    if rider is None:
        await db.rollback()
        raise AppError(404, "RIDER_NOT_FOUND", f"Rider {rider_id} not found")

    order = (
        await db.execute(select(Order).where(Order.id == lookup.order_id).with_for_update())
    ).scalar_one_or_none()
    if order is None:
        await db.rollback()
        raise AppError(404, "ORDER_NOT_FOUND", "Order for offer not found")

    offer = (
        await db.execute(
            select(DispatchOffer).where(DispatchOffer.id == offer_id).with_for_update()
        )
    ).scalar_one()

    offer_status = offer.status
    if offer_status != OfferStatus.PENDING.value:
        await db.rollback()
        raise AppError(
            409,
            "OFFER_NOT_PENDING",
            f"Offer cannot be accepted in status '{offer_status}'",
        )

    if offer.expires_at <= now:
        offer.status = OfferStatus.EXPIRED.value
        offer.responded_at = now
        await db.commit()
        await redis.zrem(OFFER_EXPIRIES_ZSET_KEY, str(offer.id))
        await enqueue_order_for_dispatch(order.id)
        raise AppError(409, "OFFER_EXPIRED", "Offer has already expired")

    if order.status != OrderStatus.READY.value or order.assigned_rider_id is not None:
        offer.status = OfferStatus.CANCELLED.value
        offer.responded_at = now
        await db.commit()
        raise AppError(
            409,
            "ORDER_ALREADY_ASSIGNED",
            "Order is no longer available for assignment",
        )

    rider_capacity = rider.capacity
    if rider.active_orders_count >= rider_capacity:
        await db.rollback()
        raise AppError(
            409,
            "CAPACITY_EXCEEDED",
            f"Rider has reached maximum capacity ({rider_capacity})",
        )

    # Atomic assignment
    offer.status = OfferStatus.ACCEPTED.value
    offer.responded_at = now
    order.assigned_rider_id = rider.id
    order.dispatch_status = DispatchStatus.ASSIGNED.value
    order.assigned_at = now
    rider.active_orders_count += 1
    db.add(
        OrderEvent(
            order_id=order.id,
            event_type="RIDER_ASSIGNED",
            actor_id=rider.id,
            actor_role="rider",
            from_status=order.status,
            to_status=order.status,
            details={
                "offer_id": str(offer.id),
                "batch_order_id": str(offer.batch_order_id) if offer.batch_order_id else None,
            },
            created_at=now,
        )
    )

    # Compute initial ETA if rider has a known coordinate
    if rider.last_lat is not None and rider.last_lng is not None:
        extra_leg = 180 if rider.active_orders_count > 1 else 0
        order.eta_seconds = compute_eta_seconds(
            rider_lat=rider.last_lat,
            rider_lng=rider.last_lng,
            restaurant_lat=order.restaurant.lat,
            restaurant_lng=order.restaurant.lng,
            delivery_lat=order.delivery_lat,
            delivery_lng=order.delivery_lng,
            order_status=order.status,
            speed_mps=settings.default_rider_speed_mps,
            pickup_dwell_seconds=settings.pickup_dwell_seconds,
            extra_leg_seconds=extra_leg,
        )

    await db.commit()

    # Post-commit Redis updates & live tracking event
    pipe = redis.pipeline()
    pipe.zrem(OFFER_EXPIRIES_ZSET_KEY, str(offer.id))
    pipe.zrem(RETRY_BACKOFF_ZSET_KEY, str(order.id))
    pipe.sadd(rider_active_orders_key(str(rider.id)), str(order.id))
    await pipe.execute()

    await redis.publish(
        order_events_channel(str(order.id)),
        json.dumps(
            {
                "type": "status_update",
                "order_id": str(order.id),
                "status": order.status,
                "dispatch_status": order.dispatch_status,
                "assigned_rider_id": str(rider.id),
                "rider_location": (
                    {"lat": rider.last_lat, "lng": rider.last_lng}
                    if rider.last_lat is not None and rider.last_lng is not None
                    else None
                ),
                "eta_seconds": order.eta_seconds,
                "timestamp": now.isoformat(),
            }
        ),
    )

    return AcceptOfferResponse(
        offer_id=offer.id,
        order_id=order.id,
        status=offer.status,
        order=serialize_order(order),
    )


async def get_rider_stats(db: AsyncSession, rider_id: UUID) -> RiderStatsResponse:
    """Return current capacity, active order count, and online status for a rider."""
    rider = (
        await db.execute(select(Rider).where(Rider.id == rider_id))
    ).scalar_one_or_none()
    if rider is None:
        raise AppError(404, "RIDER_NOT_FOUND", f"Rider {rider_id} not found")
    return RiderStatsResponse(
        rider_id=rider.id,
        capacity=rider.capacity,
        active_orders_count=rider.active_orders_count,
        is_online=rider.is_online,
        last_ping_at=rider.last_ping_at,
    )


async def reject_offer(db: AsyncSession, rider_id: UUID, offer_id: UUID) -> dict[str, str]:
    """Allow a rider to explicitly reject a pending offer, triggering immediate re-dispatch."""
    redis = get_redis()
    now = datetime.now(timezone.utc)

    res = await db.execute(
        select(DispatchOffer).where(DispatchOffer.id == offer_id).with_for_update()
    )
    offer = res.scalar_one_or_none()
    if offer is None:
        raise AppError(404, "OFFER_NOT_FOUND", f"Offer {offer_id} not found")
    if offer.rider_id != rider_id:
        raise AppError(403, "FORBIDDEN", "Offer does not belong to this rider")
    offer_status = offer.status
    if offer_status != OfferStatus.PENDING.value:
        await db.rollback()
        raise AppError(409, "OFFER_NOT_PENDING", f"Offer is already {offer_status}")

    offer.status = OfferStatus.REJECTED.value
    offer.responded_at = now
    order_id = offer.order_id
    await db.commit()

    await redis.zrem(OFFER_EXPIRIES_ZSET_KEY, str(offer.id))
    await enqueue_order_for_dispatch(order_id)
    return {"offer_id": str(offer.id), "status": OfferStatus.REJECTED.value}


async def expire_due_offers(db: AsyncSession, include_db_fallback: bool = False) -> int:
    """Expire timed-out PENDING offers (30s TTL) and re-enqueue their orders."""
    redis = get_redis()
    now = datetime.now(timezone.utc)
    now_ts = time.time()

    due_ids = list(await redis.zrangebyscore(OFFER_EXPIRIES_ZSET_KEY, "-inf", now_ts))
    if not due_ids or include_db_fallback:
        fallback_res = await db.execute(
            select(DispatchOffer.id)
            .where(
                DispatchOffer.status == OfferStatus.PENDING.value,
                DispatchOffer.expires_at <= now,
            )
            .limit(100)
        )
        seen = set(due_ids)
        for row in fallback_res.all():
            s = str(row[0])
            if s not in seen:
                due_ids.append(s)
                seen.add(s)
        if not due_ids:
            return 0

    offer_uuids: list[UUID] = []
    for raw_id in due_ids:
        try:
            offer_uuids.append(UUID(raw_id))
        except ValueError:
            await redis.zrem(OFFER_EXPIRIES_ZSET_KEY, raw_id)

    if not offer_uuids:
        return 0

    upd = await db.execute(
        update(DispatchOffer)
        .where(
            DispatchOffer.id.in_(offer_uuids),
            DispatchOffer.status == OfferStatus.PENDING.value,
            DispatchOffer.expires_at <= now,
        )
        .values(status=OfferStatus.EXPIRED.value, responded_at=now)
        .returning(DispatchOffer.id, DispatchOffer.order_id)
    )
    expired_rows = upd.all()
    await db.commit()

    await redis.zrem(OFFER_EXPIRIES_ZSET_KEY, *[str(uid) for uid in offer_uuids])

    for _, order_id in expired_rows:
        await enqueue_order_for_dispatch(order_id)

    return len(expired_rows)
