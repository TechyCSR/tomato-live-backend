import asyncio
import json
import time
from collections.abc import AsyncGenerator
from uuid import UUID

from fastapi import APIRouter, Depends, Request
from fastapi.responses import StreamingResponse
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.security import ActorContext, get_sse_actor
from app.db.redis import get_redis, order_events_channel
from app.db.session import get_db
from app.models.domain import OrderStatus
from app.services.order_service import get_tracking_snapshot

router = APIRouter(prefix="/api/orders", tags=["Live Tracking"])


@router.get("/{order_id}/track")
async def track_order_sse(
    order_id: UUID,
    request: Request,
    actor: ActorContext = Depends(get_sse_actor),
    db: AsyncSession = Depends(get_db),
) -> StreamingResponse:
    """Stream live order status, rider coordinates, and ETA via Server-Sent Events (SSE)."""
    redis = get_redis()
    channel = order_events_channel(str(order_id))

    # Subscribe before reading snapshot to avoid missing an intermediate event
    pubsub = redis.pubsub()
    await pubsub.subscribe(channel)

    try:
        snapshot = await get_tracking_snapshot(db=db, order_id=order_id, actor=actor)
    except Exception:
        await pubsub.unsubscribe(channel)
        await pubsub.aclose()
        raise

    async def event_stream() -> AsyncGenerator[str, None]:
        last_keepalive = time.monotonic()
        try:
            yield f"event: snapshot\ndata: {json.dumps(snapshot)}\n\n"
            if snapshot["status"] in (
                OrderStatus.DELIVERED.value,
                OrderStatus.CANCELLED.value,
            ):
                return

            while True:
                if await request.is_disconnected():
                    break

                msg = await pubsub.get_message(ignore_subscribe_messages=True, timeout=0.2)
                if msg is not None and msg.get("type") == "message":
                    raw_data = msg["data"]
                    try:
                        parsed = json.loads(raw_data)
                        ev_type = parsed.get("type", "update")
                        ev_status = parsed.get("status")
                    except Exception:
                        ev_type = "update"
                        ev_status = None

                    yield f"event: {ev_type}\ndata: {raw_data}\n\n"
                    last_keepalive = time.monotonic()

                    if ev_status in (
                        OrderStatus.DELIVERED.value,
                        OrderStatus.CANCELLED.value,
                    ):
                        break
                else:
                    now_mono = time.monotonic()
                    if now_mono - last_keepalive >= 15.0:
                        yield ": keepalive\n\n"
                        last_keepalive = now_mono
                    await asyncio.sleep(0.05)
        finally:
            await pubsub.unsubscribe(channel)
            await pubsub.aclose()

    return StreamingResponse(
        event_stream(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
    )
