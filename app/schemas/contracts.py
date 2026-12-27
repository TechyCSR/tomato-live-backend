from datetime import datetime
from decimal import Decimal
from typing import Any
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, model_validator

from app.models.domain import OrderStatus


class LatLng(BaseModel):
    lat: float = Field(..., ge=-90.0, le=90.0)
    lng: float = Field(..., ge=-180.0, le=180.0)


class CreateOrderRequest(BaseModel):
    model_config = ConfigDict(extra="allow")

    restaurant_id: UUID
    customer_id: UUID | None = None
    items: list[dict[str, Any]] | None = None
    total: Decimal | None = Field(default=None, ge=Decimal("0"))
    delivery_location: LatLng | None = None
    delivery_lat: float | None = Field(default=None, ge=-90.0, le=90.0)
    delivery_lng: float | None = Field(default=None, ge=-180.0, le=180.0)

    @model_validator(mode="after")
    def validate_payload(self) -> "CreateOrderRequest":
        if (self.delivery_lat is None) != (self.delivery_lng is None):
            raise ValueError("Both delivery_lat and delivery_lng must be provided together")
        if self.items is not None and len(self.items) == 0 and self.total is None:
            raise ValueError("items cannot be empty when total is not provided")
        if self.items is None and self.total is None:
            raise ValueError("Either items or total must be provided")
        return self


class OrderResponse(BaseModel):
    id: UUID
    customer_id: UUID
    restaurant_id: UUID
    assigned_rider_id: UUID | None = None
    status: str
    payment_status: str
    dispatch_status: str
    items: list[dict[str, Any]]
    total: float
    delivery_location: LatLng
    surge_multiplier: float
    eta_seconds: int | None = None
    cancellation_reason: str | None = None
    created_at: datetime
    paid_at: datetime | None = None
    accepted_at: datetime | None = None
    ready_at: datetime | None = None
    assigned_at: datetime | None = None
    picked_up_at: datetime | None = None
    delivered_at: datetime | None = None
    cancelled_at: datetime | None = None


class OrderStatusUpdateRequest(BaseModel):
    status: OrderStatus
    reason: str | None = Field(default=None, max_length=500)


class OrderEventItem(BaseModel):
    id: UUID
    order_id: UUID
    event_type: str
    actor_id: UUID | None = None
    actor_role: str | None = None
    from_status: str | None = None
    to_status: str | None = None
    details: dict[str, Any] = Field(default_factory=dict)
    created_at: datetime


class OrderEventsResponse(BaseModel):
    order_id: UUID
    events: list[OrderEventItem]


class RiderStatsResponse(BaseModel):
    rider_id: UUID
    capacity: int
    active_orders_count: int
    is_online: bool
    last_ping_at: datetime | None = None


class RiderLocationRequest(BaseModel):
    lat: float = Field(..., ge=-90.0, le=90.0)
    lng: float = Field(..., ge=-180.0, le=180.0)
    speed_mps: float | None = Field(default=None, ge=0.0, le=60.0)


class RiderLocationResponse(BaseModel):
    rider_id: UUID
    is_online: bool
    lat: float
    lng: float
    last_ping_at: datetime
    active_orders_updated: int = 0


class RiderOfferItem(BaseModel):
    offer_id: UUID
    order_id: UUID
    expires_at: datetime
    distance_meters: float | None = None
    restaurant_location: LatLng | None = None
    delivery_location: LatLng | None = None


class RiderOffersResponse(BaseModel):
    offers: list[RiderOfferItem]


class AcceptOfferResponse(BaseModel):
    offer_id: UUID
    order_id: UUID
    status: str
    order: OrderResponse


class PaymentWebhookData(BaseModel):
    order_id: UUID
    amount: Decimal = Field(..., ge=Decimal("0"))


class PaymentWebhookRequest(BaseModel):
    id: str = Field(..., min_length=1, max_length=255)
    type: str = Field(..., min_length=1, max_length=64)
    data: PaymentWebhookData


class SupportAskRequest(BaseModel):
    order_id: UUID
    question: str = Field(..., min_length=1, max_length=1000)


class DelayClassification(BaseModel):
    reason_code: str
    severity: str
    summary: str


class SupportAskResponse(BaseModel):
    order_id: UUID
    answer: str
    status: str
    eta_seconds: int | None = None
    delay_classification: DelayClassification
    tool_calls_executed: list[str]


class EvalActorsRequest(BaseModel):
    riders: int = Field(default=1, ge=0, le=500)
    restaurants: int = Field(default=1, ge=0, le=200)
    customers: int = Field(default=1, ge=0, le=500)
    near: LatLng
    rider_capacity: int = Field(default=2, ge=1, le=10)


class EvalRiderActor(BaseModel):
    id: UUID
    token: str
    capacity: int


class EvalRestaurantActor(BaseModel):
    id: UUID
    token: str
    lat: float
    lng: float


class EvalCustomerActor(BaseModel):
    id: UUID
    token: str


class EvalActorsResponse(BaseModel):
    riders: list[EvalRiderActor]
    restaurants: list[EvalRestaurantActor]
    customers: list[EvalCustomerActor]
