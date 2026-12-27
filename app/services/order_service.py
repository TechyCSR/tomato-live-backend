import hashlib
import json
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any
from uuid import UUID

from sqlalchemy import select, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.errors import AppError
from app.core.security import ActorContext, Role
from app.db.redis import (
    RETRY_BACKOFF_ZSET_KEY,
    get_redis,
    order_events_channel,
    rider_active_orders_key,
)
from app.models.domain import (
    Actor,
    DispatchOffer,
    DispatchStatus,
    IdempotencyKey,
    OfferStatus,
    Order,
    OrderEvent,
    OrderStatus,
    PaymentStatus,
    Restaurant,
    Rider,
)
from app.schemas.contracts import (
    CreateOrderRequest,
    OrderEventItem,
    OrderEventsResponse,
    OrderResponse,
)
from app.services.dispatch_service import (
    compute_surge_multiplier,
    enqueue_order_for_dispatch,
    serialize_order,
)
from app.services.location_service import get_rider_live_state


LEGAL_TRANSITIONS: dict[str, set[str]] = {
    OrderStatus.PLACED.value: {OrderStatus.ACCEPTED.value, OrderStatus.CANCELLED.value},
    OrderStatus.ACCEPTED.value: {OrderStatus.READY.value, OrderStatus.CANCELLED.value},
    OrderStatus.READY.value: {OrderStatus.PICKED_UP.value, OrderStatus.CANCELLED.value},
    OrderStatus.PICKED_UP.value: {OrderStatus.DELIVERED.value},
    OrderStatus.DELIVERED.value: set(),
    OrderStatus.CANCELLED.value: set(),
}


def _compute_items_total(items: list[dict[str, Any]], explicit_total: Decimal | None) -> Decimal:
    if explicit_total is not None:
        return explicit_total.quantize(Decimal("0.01"))
    total = Decimal("0.00")
    for item in items:
        qty_raw = item.get("quantity") if item.get("quantity") is not None else item.get("qty", 1)
        price_raw = (
            item.get("unit_price")
            if item.get("unit_price") is not None
            else item.get("price", 0)
        )
        total += Decimal(str(qty_raw)) * Decimal(str(price_raw))
    return total.quantize(Decimal("0.01"))


def _canonical_request_hash(payload: CreateOrderRequest, customer_id: UUID) -> str:
    canonical = {
        "customer_id": str(customer_id),
        "restaurant_id": str(payload.restaurant_id),
        "items": payload.items,
        "total": str(payload.total) if payload.total is not None else None,
        "delivery_location": (
            {"lat": payload.delivery_location.lat, "lng": payload.delivery_location.lng}
            if payload.delivery_location
            else None
        ),
        "delivery_lat": payload.delivery_lat,
        "delivery_lng": payload.delivery_lng,
    }
    encoded = json.dumps(canonical, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


async def create_order(
    db: AsyncSession,
    actor: ActorContext,
    payload: CreateOrderRequest,
    idempotency_key: str | None = None,
) -> tuple[OrderResponse, int]:
    """Create a new order in PLACED state with optional Idempotency-Key deduplication."""
    customer_id = (
        payload.customer_id
        if actor.role == Role.ADMIN and payload.customer_id is not None
        else actor.actor_id
    )
    req_hash = _canonical_request_hash(payload, customer_id)

    idem_row_id: UUID | None = None
    if idempotency_key:
        idem_stmt = (
            pg_insert(IdempotencyKey)
            .values(
                actor_id=actor.actor_id,
                endpoint="POST:/api/orders",
                idempotency_key=idempotency_key,
                request_hash=req_hash,
                state="IN_PROGRESS",
            )
            .on_conflict_do_nothing(
                index_elements=["actor_id", "endpoint", "idempotency_key"]
            )
            .returning(IdempotencyKey.id)
        )
        idem_row_id = (await db.execute(idem_stmt)).scalar_one_or_none()
        if idem_row_id is None:
            existing = (
                await db.execute(
                    select(IdempotencyKey).where(
                        IdempotencyKey.actor_id == actor.actor_id,
                        IdempotencyKey.endpoint == "POST:/api/orders",
                        IdempotencyKey.idempotency_key == idempotency_key,
                    )
                )
            ).scalar_one_or_none()
            if existing is not None:
                ex_hash = existing.request_hash
                ex_state = existing.state
                ex_body = existing.response_body
                ex_status = existing.response_status
                if ex_hash != req_hash:
                    await db.rollback()
                    raise AppError(
                        422,
                        "IDEMPOTENCY_PAYLOAD_MISMATCH",
                        "Idempotency-Key reused with a different request payload",
                    )
                if ex_state == "COMPLETED" and ex_body is not None:
                    await db.rollback()
                    return (
                        OrderResponse.model_validate(ex_body),
                        ex_status or 201,
                    )
                await db.rollback()
                raise AppError(
                    409,
                    "IDEMPOTENCY_IN_PROGRESS",
                    "A request with this Idempotency-Key is currently in progress",
                )

    # Verify restaurant & customer exist
    restaurant = (
        await db.execute(select(Restaurant).where(Restaurant.id == payload.restaurant_id))
    ).scalar_one_or_none()
    if restaurant is None:
        await db.rollback()
        raise AppError(
            404, "RESTAURANT_NOT_FOUND", f"Restaurant {payload.restaurant_id} not found"
        )

    customer = (
        await db.execute(select(Actor).where(Actor.id == customer_id))
    ).scalar_one_or_none()
    if customer is None:
        await db.rollback()
        raise AppError(404, "CUSTOMER_NOT_FOUND", f"Customer {customer_id} not found")

    items = payload.items if payload.items is not None else [
        {"name": "Order Total", "quantity": 1, "unit_price": float(payload.total or 0)}
    ]
    total = _compute_items_total(items, payload.total)

    if payload.delivery_location is not None:
        del_lat = payload.delivery_location.lat
        del_lng = payload.delivery_location.lng
    elif payload.delivery_lat is not None and payload.delivery_lng is not None:
        del_lat = payload.delivery_lat
        del_lng = payload.delivery_lng
    else:
        # Sensible fallback near restaurant if minimal order payload omits delivery coordinates
        del_lat = restaurant.lat + 0.01
        del_lng = restaurant.lng + 0.01

    surge = await compute_surge_multiplier(db)
    order = Order(
        customer_id=customer_id,
        restaurant_id=restaurant.id,
        status=OrderStatus.PLACED.value,
        payment_status=PaymentStatus.PENDING.value,
        dispatch_status=DispatchStatus.NONE.value,
        items=items,
        total=total,
        delivery_lat=del_lat,
        delivery_lng=del_lng,
        surge_multiplier=surge,
    )
    db.add(order)
    await db.flush()
    db.add(
        OrderEvent(
            order_id=order.id,
            event_type="ORDER_PLACED",
            actor_id=actor.actor_id,
            actor_role=actor.role.value,
            from_status=None,
            to_status=OrderStatus.PLACED.value,
            details={"surge_multiplier": float(surge)},
        )
    )
    await db.refresh(order)

    order_resp = serialize_order(order)
    if idem_row_id is not None:
        await db.execute(
            update(IdempotencyKey)
            .where(IdempotencyKey.id == idem_row_id)
            .values(
                state="COMPLETED",
                response_status=201,
                response_body=order_resp.model_dump(mode="json"),
            )
        )

    await db.commit()
    return order_resp, 201


def _assert_order_read_access(order: Order, actor: ActorContext) -> None:
    if actor.role == Role.ADMIN:
        return
    if actor.role == Role.CUSTOMER and order.customer_id == actor.actor_id:
        return
    if actor.role == Role.RESTAURANT and order.restaurant_id == actor.actor_id:
        return
    if actor.role == Role.RIDER and order.assigned_rider_id == actor.actor_id:
        return
    raise AppError(403, "FORBIDDEN", "You do not have access to this order")


async def get_order_for_actor(
    db: AsyncSession,
    order_id: UUID,
    actor: ActorContext,
) -> OrderResponse:
    """Fetch order details enforcing role-based ownership."""
    order = (
        await db.execute(select(Order).where(Order.id == order_id))
    ).scalar_one_or_none()
    if order is None:
        raise AppError(404, "ORDER_NOT_FOUND", f"Order {order_id} not found")
    _assert_order_read_access(order, actor)
    return serialize_order(order)


async def get_order_events_for_actor(
    db: AsyncSession,
    order_id: UUID,
    actor: ActorContext,
) -> OrderEventsResponse:
    """Return chronological audit timeline for an authorized order."""
    order = (
        await db.execute(select(Order).where(Order.id == order_id))
    ).scalar_one_or_none()
    if order is None:
        raise AppError(404, "ORDER_NOT_FOUND", f"Order {order_id} not found")
    _assert_order_read_access(order, actor)

    rows = (
        await db.execute(
            select(OrderEvent)
            .where(OrderEvent.order_id == order_id)
            .order_by(OrderEvent.created_at.asc())
        )
    ).scalars().all()
    return OrderEventsResponse(
        order_id=order_id,
        events=[
            OrderEventItem(
                id=r.id,
                order_id=r.order_id,
                event_type=r.event_type,
                actor_id=r.actor_id,
                actor_role=r.actor_role,
                from_status=r.from_status,
                to_status=r.to_status,
                details=r.details or {},
                created_at=r.created_at,
            )
            for r in rows
        ],
    )


async def get_tracking_snapshot(
    db: AsyncSession,
    order_id: UUID,
    actor: ActorContext,
) -> dict[str, Any]:
    """Authorize and return the current live tracking snapshot for SSE initialization."""
    order = (
        await db.execute(select(Order).where(Order.id == order_id))
    ).scalar_one_or_none()
    if order is None:
        raise AppError(404, "ORDER_NOT_FOUND", f"Order {order_id} not found")
    _assert_order_read_access(order, actor)

    rider_location = None
    rider_online = False
    if order.assigned_rider_id is not None:
        live = await get_rider_live_state(order.assigned_rider_id)
        rider_online = live["is_online"]
        if live["lat"] is not None and live["lng"] is not None:
            rider_location = {"lat": live["lat"], "lng": live["lng"]}

    return {
        "type": "snapshot",
        "order_id": str(order.id),
        "status": order.status,
        "payment_status": order.payment_status,
        "dispatch_status": order.dispatch_status,
        "assigned_rider_id": str(order.assigned_rider_id) if order.assigned_rider_id else None,
        "rider_online": rider_online,
        "rider_location": rider_location,
        "restaurant_location": {"lat": order.restaurant.lat, "lng": order.restaurant.lng},
        "delivery_location": {"lat": order.delivery_lat, "lng": order.delivery_lng},
        "eta_seconds": order.eta_seconds,
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }


async def transition_order_status(
    db: AsyncSession,
    order_id: UUID,
    target_status: OrderStatus,
    actor: ActorContext,
    reason: str | None = None,
) -> OrderResponse:
    """
    Validate role permission, enforce the order state machine + payment guard,
    release rider capacity on completion/cancellation, and enqueue READY orders.
    """
    now = datetime.now(timezone.utc)
    redis = get_redis()

    # Pre-read assigned_rider_id to preserve global lock ordering: riders -> orders -> dispatch_offers
    pre_row = (
        await db.execute(select(Order.assigned_rider_id).where(Order.id == order_id))
    ).one_or_none()
    if pre_row is None:
        raise AppError(404, "ORDER_NOT_FOUND", f"Order {order_id} not found")

    pre_rider_id = pre_row[0]
    locked_rider: Rider | None = None
    if pre_rider_id is not None:
        locked_rider = (
            await db.execute(select(Rider).where(Rider.id == pre_rider_id).with_for_update())
        ).scalar_one_or_none()

    order = (
        await db.execute(select(Order).where(Order.id == order_id).with_for_update())
    ).scalar_one_or_none()
    if order is None:
        await db.rollback()
        raise AppError(404, "ORDER_NOT_FOUND", f"Order {order_id} not found")

    # If a rider was assigned concurrently between pre-read and order lock, re-lock cleanly
    if order.assigned_rider_id is not None and order.assigned_rider_id != pre_rider_id:
        new_rider_id = order.assigned_rider_id
        await db.rollback()
        locked_rider = (
            await db.execute(
                select(Rider).where(Rider.id == new_rider_id).with_for_update()
            )
        ).scalar_one_or_none()
        order = (
            await db.execute(select(Order).where(Order.id == order_id).with_for_update())
        ).scalar_one()

    current = order.status
    target = target_status.value
    payment_status_val = order.payment_status

    if target not in LEGAL_TRANSITIONS.get(current, set()):
        await db.rollback()
        raise AppError(
            409,
            "INVALID_STATE_TRANSITION",
            f"Cannot transition order from {current} to {target}",
            details={"current_status": current, "target_status": target},
        )

    # Role-based transition authorization
    _authorize_status_transition(actor, order, current, target)

    # Business preconditions
    if current == OrderStatus.PLACED.value and target == OrderStatus.ACCEPTED.value:
        if payment_status_val != PaymentStatus.SUCCEEDED.value:
            await db.rollback()
            raise AppError(
                409,
                "PAYMENT_REQUIRED",
                "Order cannot be ACCEPTED before payment succeeds",
                details={"payment_status": payment_status_val},
            )
        order.accepted_at = now

    elif target == OrderStatus.READY.value:
        order.ready_at = now
        order.dispatch_status = DispatchStatus.QUEUED.value

    elif target == OrderStatus.PICKED_UP.value:
        if order.assigned_rider_id is None:
            await db.rollback()
            raise AppError(
                409,
                "RIDER_NOT_ASSIGNED",
                "Order cannot be PICKED_UP before a rider is assigned",
            )
        order.picked_up_at = now

    elif target == OrderStatus.DELIVERED.value:
        order.delivered_at = now
        order.eta_seconds = 0
        if locked_rider is not None and locked_rider.active_orders_count > 0:
            locked_rider.active_orders_count -= 1

    elif target == OrderStatus.CANCELLED.value:
        order.cancelled_at = now
        if reason:
            order.cancellation_reason = reason
        await db.execute(
            update(DispatchOffer)
            .where(
                DispatchOffer.order_id == order.id,
                DispatchOffer.status == OfferStatus.PENDING.value,
            )
            .values(status=OfferStatus.CANCELLED.value, responded_at=now)
        )
        if locked_rider is not None and locked_rider.active_orders_count > 0:
            locked_rider.active_orders_count -= 1

    order.status = target
    db.add(
        OrderEvent(
            order_id=order.id,
            event_type="STATUS_CHANGED",
            actor_id=actor.actor_id,
            actor_role=actor.role.value,
            from_status=current,
            to_status=target,
            details={"reason": reason} if reason else {},
            created_at=now,
        )
    )
    await db.commit()

    # Post-commit async dispatch & pub/sub events
    if target == OrderStatus.READY.value:
        await enqueue_order_for_dispatch(order.id)

    if target in (OrderStatus.DELIVERED.value, OrderStatus.CANCELLED.value):
        pipe = redis.pipeline()
        pipe.zrem(RETRY_BACKOFF_ZSET_KEY, str(order.id))
        if order.assigned_rider_id is not None:
            pipe.srem(rider_active_orders_key(str(order.assigned_rider_id)), str(order.id))
        await pipe.execute()

    await redis.publish(
        order_events_channel(str(order.id)),
        json.dumps(
            {
                "type": "status_update",
                "order_id": str(order.id),
                "status": order.status,
                "dispatch_status": order.dispatch_status,
                "assigned_rider_id": (
                    str(order.assigned_rider_id) if order.assigned_rider_id else None
                ),
                "eta_seconds": order.eta_seconds,
                "timestamp": now.isoformat(),
            }
        ),
    )

    return serialize_order(order)


def _authorize_status_transition(
    actor: ActorContext,
    order: Order,
    current: str,
    target: str,
) -> None:
    if actor.role == Role.ADMIN:
        return

    if target in (OrderStatus.ACCEPTED.value, OrderStatus.READY.value):
        if actor.role != Role.RESTAURANT or order.restaurant_id != actor.actor_id:
            raise AppError(
                403,
                "FORBIDDEN",
                f"Only the owning restaurant or admin can transition order to {target}",
            )
        return

    if target in (OrderStatus.PICKED_UP.value, OrderStatus.DELIVERED.value):
        if actor.role != Role.RIDER or order.assigned_rider_id != actor.actor_id:
            raise AppError(
                403,
                "FORBIDDEN",
                f"Only the assigned rider or admin can transition order to {target}",
            )
        return

    if target == OrderStatus.CANCELLED.value:
        if actor.role == Role.CUSTOMER:
            if order.customer_id != actor.actor_id:
                raise AppError(403, "FORBIDDEN", "Cannot cancel another customer's order")
            if current != OrderStatus.PLACED.value:
                raise AppError(
                    403,
                    "FORBIDDEN",
                    "Customers can only cancel orders while in PLACED status",
                )
            return
        if actor.role == Role.RESTAURANT and order.restaurant_id == actor.actor_id:
            return
        raise AppError(403, "FORBIDDEN", "Not permitted to cancel this order")
