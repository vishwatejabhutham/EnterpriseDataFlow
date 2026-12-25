"""Topic-specific payload contracts and validation helpers."""

from datetime import UTC, datetime
from decimal import Decimal
from enum import StrEnum
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, field_validator

from contracts.envelope import EventEnvelope


class OrderEventType(StrEnum):
    ORDER_CREATED = "ORDER_CREATED"
    ORDER_UPDATED = "ORDER_UPDATED"
    ORDER_CANCELLED = "ORDER_CANCELLED"


class PaymentEventType(StrEnum):
    PAYMENT_SUCCEEDED = "PAYMENT_SUCCEEDED"
    PAYMENT_FAILED = "PAYMENT_FAILED"
    REFUND_CREATED = "REFUND_CREATED"


class ProductEventType(StrEnum):
    PRODUCT_CREATED = "PRODUCT_CREATED"
    PRODUCT_UPDATED = "PRODUCT_UPDATED"


class WebEventType(StrEnum):
    PAGE_VIEWED = "PAGE_VIEWED"
    PRODUCT_VIEWED = "PRODUCT_VIEWED"
    SEARCH_PERFORMED = "SEARCH_PERFORMED"


class CartEventType(StrEnum):
    CART_ITEM_ADDED = "CART_ITEM_ADDED"
    CART_ITEM_REMOVED = "CART_ITEM_REMOVED"
    CHECKOUT_STARTED = "CHECKOUT_STARTED"


class _StrictContractModel(BaseModel):
    """Base model enforcing strict field validation across domain contracts."""

    model_config = ConfigDict(extra="allow", str_strip_whitespace=True)

    @field_validator("currency", check_fields=False)
    @classmethod
    def validate_iso_currency(cls, value: str) -> str:
        upper = value.upper()
        if len(upper) != 3 or not upper.isalpha():
            raise ValueError("currency must be a 3-letter ISO-4217 code (e.g. 'INR', 'USD')")
        return upper


class OrderEventPayload(_StrictContractModel):
    """Contract for `commerce.orders` topic payloads."""

    order_id: str = Field(..., min_length=1)
    customer_id: str = Field(..., min_length=1)
    order_status: str = Field(..., min_length=1)
    currency: str
    total_amount: Decimal = Field(..., ge=0)
    item_count: int = Field(default=1, ge=1)
    updated_at: datetime | None = None


class PaymentEventPayload(_StrictContractModel):
    """Contract for `payments.events` topic payloads."""

    payment_id: str = Field(..., min_length=1)
    order_id: str | None = None
    payment_method: str = Field(..., min_length=1)
    payment_status: str = Field(..., min_length=1)
    currency: str
    amount: Decimal = Field(..., ge=0)
    failure_reason: str | None = None


class ProductEventPayload(_StrictContractModel):
    """Contract for `commerce.products` topic payloads."""

    product_id: str = Field(..., min_length=1)
    title: str = Field(..., min_length=1)
    category: str = Field(..., min_length=1)
    currency: str
    price: Decimal = Field(..., ge=0)
    inventory_quantity: int = Field(..., ge=0)
    status: str = Field(default="active")


class WebEventPayload(_StrictContractModel):
    """Contract for `web.events` topic payloads."""

    session_id: str = Field(..., min_length=1)
    anonymous_id: str = Field(..., min_length=1)
    customer_id: str | None = None
    page_url: str = Field(..., min_length=1)
    product_id: str | None = None
    search_query: str | None = None


class CartEventPayload(_StrictContractModel):
    """Contract for `cart.events` topic payloads."""

    cart_id: str = Field(..., min_length=1)
    session_id: str = Field(..., min_length=1)
    customer_id: str | None = None
    product_id: str | None = None
    quantity: int = Field(default=1, ge=1)
    currency: str = Field(default="INR")
    unit_price: Decimal = Field(default=Decimal("0.00"), ge=0)


class DeadLetterEvent(BaseModel):
    """Contract for `dead-letter.events` capturing rejected messages and diagnostics."""

    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)

    original_event_id: str | None = None
    source_topic: str = Field(..., min_length=1)
    failure_reason: str = Field(..., min_length=1)
    failed_at: datetime = Field(default_factory=lambda: datetime.now(UTC))
    raw_payload: Any


TOPIC_CONTRACT_MAP: dict[str, tuple[type[StrEnum], type[BaseModel]]] = {
    "commerce.orders": (OrderEventType, OrderEventPayload),
    "payments.events": (PaymentEventType, PaymentEventPayload),
    "commerce.products": (ProductEventType, ProductEventPayload),
    "web.events": (WebEventType, WebEventPayload),
    "cart.events": (CartEventType, CartEventPayload),
}


def validate_topic_event(topic: str, raw_event: dict[str, Any]) -> EventEnvelope:
    """Validate an event dict against the common envelope and topic payload contract."""
    if topic not in TOPIC_CONTRACT_MAP:
        raise ValueError(f"Unsupported topic '{topic}'. Known topics: {sorted(TOPIC_CONTRACT_MAP)}")

    envelope = EventEnvelope.model_validate(raw_event)
    event_type_enum, payload_model = TOPIC_CONTRACT_MAP[topic]
    event_type_enum(envelope.event_type)
    payload_model.model_validate(envelope.payload)
    return envelope
