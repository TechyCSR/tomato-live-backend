from uuid import UUID

from fastapi import APIRouter, Depends
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.errors import AppError
from app.core.security import ActorContext, Role, require_roles
from app.db.session import get_db
from app.schemas.contracts import (
    AcceptOfferResponse,
    RiderLocationRequest,
    RiderLocationResponse,
    RiderOffersResponse,
    RiderStatsResponse,
)
from app.services.dispatch_service import (
    accept_offer,
    get_rider_stats,
    list_rider_offers,
    reject_offer,
)
from app.services.location_service import ingest_rider_location

router = APIRouter(prefix="/api/riders", tags=["Riders & Dispatch"])


def _assert_rider_access(actor: ActorContext, rider_id: UUID) -> None:
    if actor.role == Role.ADMIN:
        return
    if actor.role == Role.RIDER and actor.actor_id == rider_id:
        return
    raise AppError(403, "FORBIDDEN", "Cannot act on behalf of another rider")


@router.get("/{rider_id}/stats", response_model=RiderStatsResponse)
async def get_rider_stats_endpoint(
    rider_id: UUID,
    actor: ActorContext = Depends(require_roles(Role.RIDER, Role.ADMIN)),
    db: AsyncSession = Depends(get_db),
) -> RiderStatsResponse:
    """Return rider capacity, active load, and online heartbeat status."""
    _assert_rider_access(actor, rider_id)
    return await get_rider_stats(db=db, rider_id=rider_id)


@router.post("/{rider_id}/location", response_model=RiderLocationResponse)
async def update_rider_location_endpoint(
    rider_id: UUID,
    payload: RiderLocationRequest,
    actor: ActorContext = Depends(require_roles(Role.RIDER, Role.ADMIN)),
    db: AsyncSession = Depends(get_db),
) -> RiderLocationResponse:
    """Ingest high-frequency rider GPS ping, keep rider online, and push live ETAs."""
    _assert_rider_access(actor, rider_id)
    return await ingest_rider_location(db=db, rider_id=rider_id, payload=payload)


@router.get("/{rider_id}/offers", response_model=RiderOffersResponse)
async def get_rider_offers_endpoint(
    rider_id: UUID,
    actor: ActorContext = Depends(require_roles(Role.RIDER, Role.ADMIN)),
    db: AsyncSession = Depends(get_db),
) -> RiderOffersResponse:
    """List active, non-expired dispatch offers for a rider."""
    _assert_rider_access(actor, rider_id)
    return await list_rider_offers(db=db, rider_id=rider_id)


@router.post("/{rider_id}/offers/{offer_id}/accept", response_model=AcceptOfferResponse)
async def accept_offer_endpoint(
    rider_id: UUID,
    offer_id: UUID,
    actor: ActorContext = Depends(require_roles(Role.RIDER, Role.ADMIN)),
    db: AsyncSession = Depends(get_db),
) -> AcceptOfferResponse:
    """Atomically accept a dispatch offer under capacity and double-assignment locks."""
    _assert_rider_access(actor, rider_id)
    return await accept_offer(db=db, rider_id=rider_id, offer_id=offer_id)


@router.post("/{rider_id}/offers/{offer_id}/reject")
async def reject_offer_endpoint(
    rider_id: UUID,
    offer_id: UUID,
    actor: ActorContext = Depends(require_roles(Role.RIDER, Role.ADMIN)),
    db: AsyncSession = Depends(get_db),
) -> dict[str, str]:
    """Explicitly reject a pending offer so dispatch moves to the next rider immediately."""
    _assert_rider_access(actor, rider_id)
    return await reject_offer(db=db, rider_id=rider_id, offer_id=offer_id)
