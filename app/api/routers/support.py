from fastapi import APIRouter, Depends
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.security import ActorContext, get_current_actor
from app.db.session import get_db
from app.schemas.contracts import SupportAskRequest, SupportAskResponse
from app.services.support_service import answer_support_question

router = APIRouter(prefix="/api/support", tags=["AI Support"])


@router.post("/ask", response_model=SupportAskResponse)
async def support_ask_endpoint(
    payload: SupportAskRequest,
    actor: ActorContext = Depends(get_current_actor),
    db: AsyncSession = Depends(get_db),
) -> SupportAskResponse:
    """Answer order status and delay questions strictly from live read-only tool calls."""
    return await answer_support_question(
        db=db,
        actor=actor,
        order_id=payload.order_id,
        question=payload.question,
    )
