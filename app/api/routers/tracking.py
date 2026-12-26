import asyncio
import json
import time
from collections.abc import AsyncGenerator
from uuid import UUID

from fastapi import APIRouter, Depends, Request
from fastapi.responses import StreamingResponse
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.security import ActorContext, get_sse_actor
from app.db.pubsub import get_pubsub_hub
from app.db.session import get_db, get_session_factory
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
    """Stream live order status, rider coordinates, and ETA via SSE using the shared Pub/Sub hub."""
    hub = get_pubsub_hub()

    async def event_stream() -> AsyncGenerator[str, None]:
        last_keepalive = time.monotonic()
        async with hub.subscribe(str(order_id)) as queue:
            factory = get_session_factory()
            async with factory() as stream_db:
                snapshot = await get_tracking_snapshot(
                    db=stream_db, order_id=order_id, actor=actor
                )
            yield f"event: snapshot\ndata: {json.dumps(snapshot)}\n\n"
            if snapshot["status"] in (
                OrderStatus.DELIVERED.value,
                OrderStatus.CANCELLED.value,
            ):
                return

            while True:
                if await request.is_disconnected():
                    break

                try:
                    raw_data = await asyncio.wait_for(queue.get(), timeout=0.5)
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
                except asyncio.TimeoutError:
                    now_mono = time.monotonic()
                    if now_mono - last_keepalive >= 15.0:
                        yield ": keepalive\n\n"
                        last_keepalive = now_mono

    # Authorize and validate order existence eagerly before returning 200 SSE stream
    await get_tracking_snapshot(db=db, order_id=order_id, actor=actor)

    return StreamingResponse(
        event_stream(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
    )
