from datetime import datetime, timezone
from decimal import Decimal

from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import get_settings
from app.core.errors import AppError
from app.core.security import verify_webhook_signature
from app.models.domain import Order, PaymentEvent, PaymentStatus
from app.schemas.contracts import PaymentWebhookRequest


async def process_payment_webhook(
    db: AsyncSession,
    raw_body: bytes,
    signature_header: str | None,
    payload: PaymentWebhookRequest,
) -> dict[str, bool]:
    """Verify HMAC signature, guard against replays, and idempotently process payment events."""
    settings = get_settings()
    sig_ts = verify_webhook_signature(
        secret=settings.webhook_secret,
        signature_header=signature_header,
        raw_body=raw_body,
        tolerance_seconds=settings.webhook_tolerance_seconds,
    )

    # Lock target order first so concurrent duplicate webhooks serialize cleanly
    order_res = await db.execute(
        select(Order).where(Order.id == payload.data.order_id).with_for_update()
    )
    order = order_res.scalar_one_or_none()
    if order is None:
        raise AppError(404, "ORDER_NOT_FOUND", f"Order {payload.data.order_id} not found")

    if payload.type == "payment.succeeded" and payload.data.amount < order.total:
        raise AppError(
            422,
            "PAYMENT_AMOUNT_MISMATCH",
            "Payment amount is less than order total",
            details={
                "order_total": float(order.total),
                "received_amount": float(payload.data.amount),
            },
        )

    stmt = (
        pg_insert(PaymentEvent)
        .values(
            external_event_id=payload.id,
            order_id=order.id,
            event_type=payload.type,
            amount=Decimal(str(payload.data.amount)),
            signature_timestamp=sig_ts,
            processed_at=datetime.now(timezone.utc),
        )
        .on_conflict_do_nothing(index_elements=["external_event_id"])
        .returning(PaymentEvent.id)
    )
    inserted_id = (await db.execute(stmt)).scalar_one_or_none()
    if inserted_id is None:
        await db.rollback()
        return {"received": True, "duplicate": True}

    now = datetime.now(timezone.utc)
    if payload.type == "payment.succeeded":
        if order.payment_status != PaymentStatus.SUCCEEDED.value:
            order.payment_status = PaymentStatus.SUCCEEDED.value
            order.paid_at = now
    elif payload.type == "payment.failed":
        if order.payment_status == PaymentStatus.PENDING.value:
            order.payment_status = PaymentStatus.FAILED.value

    await db.commit()
    return {"received": True, "duplicate": False}
