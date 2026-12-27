from uuid import UUID

from fastapi import APIRouter, Depends, Header, Response, status
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.security import ActorContext, Role, get_current_actor, require_roles
from app.db.session import get_db
from app.schemas.contracts import (
    CreateOrderRequest,
    OrderEventsResponse,
    OrderResponse,
    OrderStatusUpdateRequest,
)
from app.services.order_service import (
    create_order,
    get_order_events_for_actor,
    get_order_for_actor,
    transition_order_status,
)

router = APIRouter(prefix="/api/orders", tags=["Orders"])


@router.post("", response_model=OrderResponse, status_code=status.HTTP_201_CREATED)
async def create_order_endpoint(
    payload: CreateOrderRequest,
    response: Response,
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
    actor: ActorContext = Depends(require_roles(Role.CUSTOMER, Role.ADMIN)),
    db: AsyncSession = Depends(get_db),
) -> OrderResponse:
    """Create an order in PLACED state with optional Idempotency-Key deduplication."""
    order_resp, status_code = await create_order(
        db=db,
        actor=actor,
        payload=payload,
        idempotency_key=idempotency_key,
    )
    response.status_code = status_code
    return order_resp


@router.get("/{order_id}", response_model=OrderResponse)
async def get_order_endpoint(
    order_id: UUID,
    actor: ActorContext = Depends(get_current_actor),
    db: AsyncSession = Depends(get_db),
) -> OrderResponse:
    """Retrieve order details for authorized actors."""
    return await get_order_for_actor(db=db, order_id=order_id, actor=actor)


@router.get("/{order_id}/events", response_model=OrderEventsResponse)
async def get_order_events_endpoint(
    order_id: UUID,
    actor: ActorContext = Depends(get_current_actor),
    db: AsyncSession = Depends(get_db),
) -> OrderEventsResponse:
    """Retrieve immutable audit timeline events for an order."""
    return await get_order_events_for_actor(db=db, order_id=order_id, actor=actor)


@router.post("/{order_id}/status", response_model=OrderResponse)
async def update_order_status_endpoint(
    order_id: UUID,
    payload: OrderStatusUpdateRequest,
    actor: ActorContext = Depends(get_current_actor),
    db: AsyncSession = Depends(get_db),
) -> OrderResponse:
    """Transition an order along its state machine enforcing roles and payment preconditions."""
    return await transition_order_status(
        db=db,
        order_id=order_id,
        target_status=payload.status,
        actor=actor,
        reason=payload.reason,
    )
