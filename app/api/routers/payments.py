import json

from fastapi import APIRouter, Depends, Header, Request
from pydantic import ValidationError
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.errors import AppError
from app.db.session import get_db
from app.schemas.contracts import PaymentWebhookRequest
from app.services.payment_service import process_payment_webhook

router = APIRouter(prefix="/api/payments", tags=["Payments"])


@router.post("/webhook")
async def payment_webhook_endpoint(
    request: Request,
    x_signature: str | None = Header(default=None, alias="X-Signature"),
    db: AsyncSession = Depends(get_db),
) -> dict[str, bool]:
    """
    Verify HMAC-SHA256 webhook signature on exact raw body bytes, reject replays,
    and process payment events idempotently.
    """
    raw_body = await request.body()
    try:
        raw_json = json.loads(raw_body.decode("utf-8"))
        payload = PaymentWebhookRequest.model_validate(raw_json)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise AppError(422, "INVALID_JSON", "Malformed JSON webhook body") from exc
    except ValidationError as exc:
        raise AppError(
            422,
            "VALIDATION_ERROR",
            "Invalid webhook payload structure",
            details={"errors": exc.errors()},
        ) from exc

    return await process_payment_webhook(
        db=db,
        raw_body=raw_body,
        signature_header=x_signature,
        payload=payload,
    )
