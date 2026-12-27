import json
from datetime import datetime, timezone
from typing import Any
from uuid import UUID

from openai import AsyncOpenAI
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import get_settings
from app.core.errors import AppError
from app.core.security import ActorContext, Role
from app.models.domain import DispatchOffer, OfferStatus, Order, OrderEvent, OrderStatus, PaymentStatus, Rider
from app.schemas.contracts import DelayClassification, SupportAskResponse
from app.services.geo_utils import haversine_meters
from app.services.location_service import get_rider_live_state
from app.services.order_service import _assert_order_read_access


class OrderSupportToolkit:
    """Strictly read-only tools backed by authoritative Postgres & Redis state."""

    def __init__(self, db: AsyncSession, order_id: UUID) -> None:
        self.db = db
        self.order_id = order_id
        self.executed_tools: list[str] = []

    async def get_order_snapshot(self) -> dict[str, Any]:
        self.executed_tools.append("get_order_snapshot")
        order = (
            await self.db.execute(select(Order).where(Order.id == self.order_id))
        ).scalar_one_or_none()
        if order is None:
            raise AppError(404, "ORDER_NOT_FOUND", f"Order {self.order_id} not found")
        return {
            "order_id": str(order.id),
            "status": order.status,
            "payment_status": order.payment_status,
            "dispatch_status": order.dispatch_status,
            "total": float(order.total),
            "restaurant_name": order.restaurant.name if order.restaurant else None,
            "assigned_rider_id": str(order.assigned_rider_id) if order.assigned_rider_id else None,
            "eta_seconds": order.eta_seconds,
            "created_at": order.created_at.isoformat(),
            "paid_at": order.paid_at.isoformat() if order.paid_at else None,
            "accepted_at": order.accepted_at.isoformat() if order.accepted_at else None,
            "ready_at": order.ready_at.isoformat() if order.ready_at else None,
            "assigned_at": order.assigned_at.isoformat() if order.assigned_at else None,
            "picked_up_at": order.picked_up_at.isoformat() if order.picked_up_at else None,
            "delivered_at": order.delivered_at.isoformat() if order.delivered_at else None,
            "cancelled_at": order.cancelled_at.isoformat() if order.cancelled_at else None,
        }

    async def get_order_tracking(self) -> dict[str, Any]:
        self.executed_tools.append("get_order_tracking")
        order = (
            await self.db.execute(select(Order).where(Order.id == self.order_id))
        ).scalar_one()

        if order.assigned_rider_id is None:
            return {
                "rider_assigned": False,
                "rider_online": False,
                "rider_location": None,
                "distance_to_restaurant_meters": None,
                "distance_to_delivery_meters": None,
                "eta_seconds": order.eta_seconds,
            }

        live = await get_rider_live_state(order.assigned_rider_id)
        dist_rest = None
        dist_del = None
        if live["lat"] is not None and live["lng"] is not None:
            dist_rest = round(
                haversine_meters(
                    live["lat"], live["lng"], order.restaurant.lat, order.restaurant.lng
                ),
                1,
            )
            dist_del = round(
                haversine_meters(
                    live["lat"], live["lng"], order.delivery_lat, order.delivery_lng
                ),
                1,
            )

        return {
            "rider_assigned": True,
            "rider_id": str(order.assigned_rider_id),
            "rider_online": live["is_online"],
            "rider_location": (
                {"lat": live["lat"], "lng": live["lng"]}
                if live["lat"] is not None and live["lng"] is not None
                else None
            ),
            "distance_to_restaurant_meters": dist_rest,
            "distance_to_delivery_meters": dist_del,
            "eta_seconds": order.eta_seconds,
        }

    async def get_dispatch_telemetry(self) -> dict[str, Any]:
        self.executed_tools.append("get_dispatch_telemetry")
        offers = (
            await self.db.execute(
                select(DispatchOffer).where(DispatchOffer.order_id == self.order_id)
            )
        ).scalars().all()
        counts: dict[str, int] = {}
        for o in offers:
            counts[o.status] = counts.get(o.status, 0) + 1

        online_free_riders = (
            await self.db.execute(
                select(func.count())
                .select_from(Rider)
                .where(
                    Rider.is_online.is_(True),
                    Rider.active_orders_count < Rider.capacity,
                )
            )
        ).scalar_one()

        return {
            "total_offers_sent": len(offers),
            "offer_status_breakdown": counts,
            "online_free_riders_count": int(online_free_riders),
        }

    async def get_order_timeline(self) -> list[dict[str, Any]]:
        self.executed_tools.append("get_order_timeline")
        events = (
            await self.db.execute(
                select(OrderEvent)
                .where(OrderEvent.order_id == self.order_id)
                .order_by(OrderEvent.created_at.asc())
            )
        ).scalars().all()
        return [
            {
                "event_type": e.event_type,
                "from_status": e.from_status,
                "to_status": e.to_status,
                "actor_role": e.actor_role,
                "created_at": e.created_at.isoformat(),
            }
            for e in events
        ]

    async def classify_delay(self) -> DelayClassification:
        self.executed_tools.append("classify_delay")
        order = (
            await self.db.execute(select(Order).where(Order.id == self.order_id))
        ).scalar_one()
        now = datetime.now(timezone.utc)

        if order.status == OrderStatus.DELIVERED.value:
            return DelayClassification(
                reason_code="COMPLETED",
                severity="none",
                summary="Order has already been delivered.",
            )
        if order.status == OrderStatus.CANCELLED.value:
            return DelayClassification(
                reason_code="CANCELLED",
                severity="info",
                summary="Order was cancelled.",
            )

        if order.status == OrderStatus.PLACED.value:
            if order.payment_status != PaymentStatus.SUCCEEDED.value:
                return DelayClassification(
                    reason_code="PAYMENT_PENDING",
                    severity="medium",
                    summary=f"Waiting for payment confirmation (payment_status={order.payment_status}).",
                )
            wait_min = (now - (order.paid_at or order.created_at)).total_seconds() / 60.0
            if wait_min > 3.0:
                return DelayClassification(
                    reason_code="RESTAURANT_ACCEPTANCE_DELAY",
                    severity="high",
                    summary=f"Payment succeeded {wait_min:.1f} min ago; waiting for restaurant acceptance.",
                )
            return DelayClassification(
                reason_code="ON_TIME",
                severity="none",
                summary="Order placed and paid; awaiting restaurant acceptance.",
            )

        if order.status == OrderStatus.ACCEPTED.value:
            prep_min = (now - (order.accepted_at or order.created_at)).total_seconds() / 60.0
            if prep_min > 15.0:
                return DelayClassification(
                    reason_code="KITCHEN_PREP_DELAY",
                    severity="high",
                    summary=f"Restaurant has been preparing this order for {prep_min:.1f} min.",
                )
            return DelayClassification(
                reason_code="ON_TIME",
                severity="none",
                summary="Restaurant is currently preparing your food.",
            )

        if order.status == OrderStatus.READY.value and order.assigned_rider_id is None:
            telemetry = await self.get_dispatch_telemetry()
            expired_or_rejected = (
                telemetry["offer_status_breakdown"].get(OfferStatus.EXPIRED.value, 0)
                + telemetry["offer_status_breakdown"].get(OfferStatus.REJECTED.value, 0)
            )
            if telemetry["online_free_riders_count"] == 0:
                return DelayClassification(
                    reason_code="NO_RIDERS_AVAILABLE",
                    severity="high",
                    summary="Food is ready, but no riders with free capacity are currently online.",
                )
            if expired_or_rejected >= 2:
                return DelayClassification(
                    reason_code="DISPATCH_OFFER_CHURN",
                    severity="medium",
                    summary=f"Food is ready; {expired_or_rejected} rider offer(s) expired/rejected and re-dispatching.",
                )
            return DelayClassification(
                reason_code="DISPATCH_IN_PROGRESS",
                severity="low",
                summary="Food is ready and dispatch is assigning the nearest available rider.",
            )

        # Rider is assigned (READY or PICKED_UP)
        if order.assigned_rider_id is not None:
            live = await get_rider_live_state(order.assigned_rider_id)
            if not live["is_online"]:
                return DelayClassification(
                    reason_code="RIDER_OFFLINE",
                    severity="high",
                    summary="Assigned rider has not sent a GPS ping in over 60 seconds.",
                )
            if order.status == OrderStatus.READY.value:
                pickup_wait_min = (now - (order.assigned_at or now)).total_seconds() / 60.0
                if pickup_wait_min > 8.0:
                    return DelayClassification(
                        reason_code="PICKUP_DELAY",
                        severity="medium",
                        summary=f"Rider assigned {pickup_wait_min:.1f} min ago and is en route to restaurant.",
                    )
                return DelayClassification(
                    reason_code="ON_TIME",
                    severity="none",
                    summary="Rider is heading to the restaurant to pick up your order.",
                )
            if order.status == OrderStatus.PICKED_UP.value:
                transit_min = (now - (order.picked_up_at or now)).total_seconds() / 60.0
                if transit_min > 20.0:
                    return DelayClassification(
                        reason_code="TRANSIT_DELAY",
                        severity="medium",
                        summary=f"Order has been in transit for {transit_min:.1f} min.",
                    )
                return DelayClassification(
                    reason_code="ON_TIME",
                    severity="none",
                    summary="Rider has picked up your order and is on the way to you.",
                )

        return DelayClassification(
            reason_code="ON_TIME",
            severity="none",
            summary="Order is progressing normally.",
        )


OPENAI_TOOL_DEFS = [
    {
        "type": "function",
        "function": {
            "name": "get_order_snapshot",
            "description": "Fetch authoritative order status, payment status, timestamps, and ETA.",
            "parameters": {"type": "object", "properties": {}, "required": []},
        },
    },
    {
        "type": "function",
        "function": {
            "name": "get_order_tracking",
            "description": "Fetch live rider GPS coordinates, online status, distances, and ETA.",
            "parameters": {"type": "object", "properties": {}, "required": []},
        },
    },
    {
        "type": "function",
        "function": {
            "name": "get_dispatch_telemetry",
            "description": "Fetch dispatch offer attempt counts and available rider supply.",
            "parameters": {"type": "object", "properties": {}, "required": []},
        },
    },
    {
        "type": "function",
        "function": {
            "name": "classify_delay",
            "description": "Classify the exact operational delay reason and severity.",
            "parameters": {"type": "object", "properties": {}, "required": []},
        },
    },
    {
        "type": "function",
        "function": {
            "name": "get_order_timeline",
            "description": "Fetch immutable chronological state & dispatch audit events for the order.",
            "parameters": {"type": "object", "properties": {}, "required": []},
        },
    },
]


def _deterministic_answer(
    question: str,
    snapshot: dict[str, Any],
    tracking: dict[str, Any],
    delay: DelayClassification,
) -> str:
    """Build a strictly grounded response directly from real tool outputs (never hallucinating)."""
    status = snapshot["status"]
    eta_sec = tracking.get("eta_seconds") or snapshot.get("eta_seconds")
    eta_part = (
        f" Estimated arrival is in ~{max(1, round(eta_sec / 60))} minute(s) ({eta_sec}s)."
        if eta_sec is not None and status not in ("DELIVERED", "CANCELLED")
        else ""
    )

    if status == "DELIVERED":
        return f"Order {snapshot['order_id']} has been DELIVERED (at {snapshot['delivered_at']})."
    if status == "CANCELLED":
        return f"Order {snapshot['order_id']} is CANCELLED ({delay.summary})."

    loc_part = ""
    if tracking.get("rider_assigned"):
        if tracking.get("rider_location"):
            if status == "PICKED_UP":
                loc_part = (
                    f" Your rider is online and {tracking.get('distance_to_delivery_meters')}m"
                    " away from your delivery location."
                )
            else:
                loc_part = (
                    f" Rider is online and {tracking.get('distance_to_restaurant_meters')}m"
                    " away from the restaurant."
                )
        elif not tracking.get("rider_online"):
            loc_part = " Assigned rider is currently offline (no recent GPS ping)."

    return (
        f"Order {snapshot['order_id']} is currently {status} "
        f"(payment: {snapshot['payment_status']}, dispatch: {snapshot['dispatch_status']})."
        f"{loc_part}{eta_part} Status assessment [{delay.reason_code}]: {delay.summary}"
    )


async def answer_support_question(
    db: AsyncSession,
    actor: ActorContext,
    order_id: UUID,
    question: str,
) -> SupportAskResponse:
    """Answer customer/ops questions strictly via read-only tool calls against live order data."""
    order = (
        await db.execute(select(Order).where(Order.id == order_id))
    ).scalar_one_or_none()
    if order is None:
        raise AppError(404, "ORDER_NOT_FOUND", f"Order {order_id} not found")
    _assert_order_read_access(order, actor)

    toolkit = OrderSupportToolkit(db, order_id)

    # Always collect authoritative baseline facts via read-only tools
    snapshot = await toolkit.get_order_snapshot()
    tracking = await toolkit.get_order_tracking()
    delay = await toolkit.classify_delay()

    settings = get_settings()
    answer: str | None = None

    if settings.openai_api_key:
        try:
            answer = await _run_llm_tool_loop(
                api_key=settings.openai_api_key,
                model=settings.openai_model,
                base_url=settings.openai_base_url,
                toolkit=toolkit,
                question=question,
            )
        except Exception:
            # Graceful fallback to deterministic grounded response if external LLM fails
            answer = None

    if not answer:
        answer = _deterministic_answer(question, snapshot, tracking, delay)

    return SupportAskResponse(
        order_id=order_id,
        answer=answer,
        status=snapshot["status"],
        eta_seconds=tracking.get("eta_seconds") or snapshot.get("eta_seconds"),
        delay_classification=delay,
        tool_calls_executed=list(dict.fromkeys(toolkit.executed_tools)),
    )


async def _run_llm_tool_loop(
    api_key: str,
    model: str,
    base_url: str | None,
    toolkit: OrderSupportToolkit,
    question: str,
) -> str:
    client = AsyncOpenAI(api_key=api_key, base_url=base_url or None)
    messages: list[dict[str, Any]] = [
        {
            "role": "system",
            "content": (
                "You are Tomato Live Support. You MUST call the provided read-only tools "
                "before answering. Never invent or guess an order status, ETA, or rider location. "
                "Cite only exact values returned by the tools."
            ),
        },
        {
            "role": "user",
            "content": f"Order ID: {toolkit.order_id}\nQuestion: {question}",
        },
    ]

    for _ in range(4):
        resp = await client.chat.completions.create(
            model=model,
            messages=messages,
            tools=OPENAI_TOOL_DEFS,
            tool_choice="auto",
            temperature=0.0,
        )
        msg = resp.choices[0].message
        if not msg.tool_calls:
            return (msg.content or "").strip()

        messages.append(msg.model_dump(exclude_none=True))
        for tc in msg.tool_calls:
            name = tc.function.name
            if name == "get_order_snapshot":
                result: Any = await toolkit.get_order_snapshot()
            elif name == "get_order_tracking":
                result = await toolkit.get_order_tracking()
            elif name == "get_dispatch_telemetry":
                result = await toolkit.get_dispatch_telemetry()
            elif name == "classify_delay":
                result = (await toolkit.classify_delay()).model_dump()
            elif name == "get_order_timeline":
                result = await toolkit.get_order_timeline()
            else:
                result = {"error": f"Unknown tool {name}"}

            messages.append(
                {
                    "role": "tool",
                    "tool_call_id": tc.id,
                    "content": json.dumps(result),
                }
            )

    return ""
