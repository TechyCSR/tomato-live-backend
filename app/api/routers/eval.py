import math
import random
from uuid import uuid4

from fastapi import APIRouter, Depends
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import get_settings
from app.core.errors import AppError
from app.core.security import Role, create_access_token
from app.db.session import get_db
from app.models.domain import Actor, Restaurant, Rider
from app.schemas.contracts import (
    EvalActorsRequest,
    EvalActorsResponse,
    EvalCustomerActor,
    EvalRestaurantActor,
    EvalRiderActor,
)

router = APIRouter(prefix="/api/eval", tags=["Evaluation Hooks"])


def _jitter_coords(lat: float, lng: float, max_meters: float = 350.0) -> tuple[float, float]:
    """Place restaurant within a small radius around `near`, clamped to valid WGS84 bounds."""
    r = random.uniform(0.0, max_meters)
    theta = random.uniform(0.0, 2.0 * math.pi)
    d_lat = (r * math.cos(theta)) / 111_320.0
    cos_lat = max(0.1, abs(math.cos(math.radians(lat))))
    d_lng = (r * math.sin(theta)) / (111_320.0 * cos_lat)
    clamped_lat = max(-90.0, min(90.0, lat + d_lat))
    clamped_lng = ((lng + d_lng + 180.0) % 360.0) - 180.0
    return round(clamped_lat, 6), round(clamped_lng, 6)


@router.post("/actors", response_model=EvalActorsResponse)
async def create_eval_actors_endpoint(
    payload: EvalActorsRequest,
    db: AsyncSession = Depends(get_db),
) -> EvalActorsResponse:
    """
    Seed test actors (riders, restaurants, customers) and return JWT tokens.
    Gated behind ENABLE_EVAL_ENDPOINTS=true.
    Riders start offline until their first POST /api/riders/:id/location ping.
    """
    settings = get_settings()
    if not settings.enable_eval_endpoints:
        raise AppError(404, "EVAL_DISABLED", "Evaluation endpoints are disabled")

    riders_out: list[EvalRiderActor] = []
    restaurants_out: list[EvalRestaurantActor] = []
    customers_out: list[EvalCustomerActor] = []

    for i in range(payload.riders):
        rid = uuid4()
        db.add(Actor(id=rid, role=Role.RIDER.value, name=f"eval-rider-{i + 1}"))
        db.add(
            Rider(
                id=rid,
                name=f"eval-rider-{i + 1}",
                capacity=payload.rider_capacity,
                active_orders_count=0,
                is_online=False,
            )
        )
        riders_out.append(
            EvalRiderActor(
                id=rid,
                token=create_access_token(rid, Role.RIDER),
                capacity=payload.rider_capacity,
            )
        )

    for i in range(payload.restaurants):
        rest_id = uuid4()
        r_lat, r_lng = _jitter_coords(payload.near.lat, payload.near.lng)
        db.add(Actor(id=rest_id, role=Role.RESTAURANT.value, name=f"eval-rest-{i + 1}"))
        db.add(
            Restaurant(
                id=rest_id,
                name=f"eval-rest-{i + 1}",
                lat=r_lat,
                lng=r_lng,
            )
        )
        restaurants_out.append(
            EvalRestaurantActor(
                id=rest_id,
                token=create_access_token(rest_id, Role.RESTAURANT),
                lat=r_lat,
                lng=r_lng,
            )
        )

    for i in range(payload.customers):
        cust_id = uuid4()
        db.add(Actor(id=cust_id, role=Role.CUSTOMER.value, name=f"eval-cust-{i + 1}"))
        customers_out.append(
            EvalCustomerActor(
                id=cust_id,
                token=create_access_token(cust_id, Role.CUSTOMER),
            )
        )

    await db.commit()

    return EvalActorsResponse(
        riders=riders_out,
        restaurants=restaurants_out,
        customers=customers_out,
    )
