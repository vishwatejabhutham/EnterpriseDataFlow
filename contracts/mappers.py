"""Source-to-contract mappers normalizing native SaaS payloads into EventEnvelope.

Native source payloads are retained separately in Bronze. These mappers produce
validated `EventEnvelope` records for Kafka topics and Silver processing.
"""

from __future__ import annotations

from datetime import UTC, datetime
from decimal import Decimal
from typing import Any

from contracts.envelope import EventEnvelope, EventSource
from contracts.events import (
    CartEventPayload,
    OrderEventPayload,
    PaymentEventPayload,
    ProductEventPayload,
    WebEventPayload,
    validate_topic_event,
)

# Stripe represents most currencies in minor units (1/100); zero-decimal currencies use factor 1.
ZERO_DECIMAL_CURRENCIES = frozenset(
    {
        "BIF",
        "CLP",
        "DJF",
        "GNF",
        "JPY",
        "KMF",
        "KRW",
        "MGA",
        "PYG",
        "RWF",
        "UGX",
        "VND",
        "VUV",
        "XAF",
        "XOF",
        "XPF",
    }
)


def _parse_iso_timestamp(value: str | datetime | None) -> datetime:
    if isinstance(value, datetime):
        return value.astimezone(UTC) if value.tzinfo else value.replace(tzinfo=UTC)
    if not value:
        return datetime.now(UTC)
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    return parsed.astimezone(UTC) if parsed.tzinfo else parsed.replace(tzinfo=UTC)


def _stripe_amount_to_decimal(amount_minor: int | str, currency: str) -> Decimal:
    divisor = Decimal("1") if currency.upper() in ZERO_DECIMAL_CURRENCIES else Decimal("100")
    return (Decimal(str(amount_minor)) / divisor).quantize(Decimal("0.01"))


def _extract_ga4_param(params: list[dict[str, Any]], key: str) -> Any:
    for item in params:
        if item.get("key") == key:
            val = item.get("value", {})
            for field in ("string_value", "int_value", "float_value", "double_value"):
                if val.get(field) is not None:
                    return val[field]
    return None


def map_shopify_order_to_envelope(
    order: dict[str, Any],
    event_type: str = "ORDER_CREATED",
    event_id: str | None = None,
) -> EventEnvelope:
    """Normalize a Shopify Admin Order JSON object into a `commerce.orders` EventEnvelope."""
    order_id = str(order["id"])
    customer = order.get("customer") or {}
    customer_id = str(
        customer.get("id") or order.get("customer_id") or order.get("email") or "guest"
    )
    if order.get("cancelled_at"):
        status = "cancelled"
    else:
        status = str(order.get("financial_status") or order.get("fulfillment_status") or "pending")

    line_items = order.get("line_items") or []
    item_count = max(1, sum(int(item.get("quantity", 1)) for item in line_items))
    updated_raw = order.get("updated_at") or order.get("created_at")
    ts = _parse_iso_timestamp(updated_raw)

    payload = OrderEventPayload(
        order_id=order_id,
        customer_id=customer_id,
        order_status=status,
        currency=str(order.get("currency") or "USD"),
        total_amount=Decimal(str(order.get("total_price", "0.00"))),
        item_count=item_count,
        updated_at=ts,
    )
    envelope = EventEnvelope(
        event_id=event_id or f"shopify-order-{order_id}-{int(ts.timestamp())}",
        event_type=event_type,
        event_timestamp=ts,
        source=EventSource.SHOPIFY,
        schema_version="1.0",
        entity_id=order_id,
        payload=payload.model_dump(mode="json"),
    )
    return validate_topic_event("commerce.orders", envelope.model_dump(mode="json"))


def map_shopify_product_to_envelope(
    product: dict[str, Any],
    event_type: str = "PRODUCT_UPDATED",
    currency: str = "INR",
    event_id: str | None = None,
) -> EventEnvelope:
    """Normalize a Shopify Admin Product JSON object into a `commerce.products` EventEnvelope."""
    product_id = str(product["id"])
    variants = product.get("variants") or []
    first_price = variants[0].get("price", "0.00") if variants else "0.00"
    total_inventory = sum(max(0, int(v.get("inventory_quantity", 0))) for v in variants)
    ts = _parse_iso_timestamp(product.get("updated_at") or product.get("created_at"))

    payload = ProductEventPayload(
        product_id=product_id,
        title=str(product.get("title") or f"Product {product_id}"),
        category=str(product.get("product_type") or "Uncategorized"),
        currency=currency,
        price=Decimal(str(first_price)),
        inventory_quantity=total_inventory,
        status=str(product.get("status") or "active"),
    )
    envelope = EventEnvelope(
        event_id=event_id or f"shopify-product-{product_id}-{int(ts.timestamp())}",
        event_type=event_type,
        event_timestamp=ts,
        source=EventSource.SHOPIFY,
        schema_version="1.0",
        entity_id=product_id,
        payload=payload.model_dump(mode="json"),
    )
    return validate_topic_event("commerce.products", envelope.model_dump(mode="json"))


def map_stripe_payment_intent_to_envelope(
    stripe_obj: dict[str, Any],
    event_type: str | None = None,
) -> EventEnvelope:
    """Normalize a Stripe Event or PaymentIntent JSON into a `payments.events` EventEnvelope."""
    is_event_wrapper = stripe_obj.get("object") == "event"
    pi = stripe_obj["data"]["object"] if is_event_wrapper else stripe_obj

    stripe_evt_type = str(stripe_obj.get("type", "")) if is_event_wrapper else ""
    if event_type:
        resolved_type = event_type
    elif stripe_evt_type == "payment_intent.payment_failed" or pi.get("status") in (
        "requires_payment_method",
        "canceled",
    ):
        resolved_type = "PAYMENT_FAILED"
    else:
        resolved_type = "PAYMENT_SUCCEEDED"

    payment_id = str(pi["id"])
    currency = str(pi.get("currency") or "usd").upper()
    amount = _stripe_amount_to_decimal(pi.get("amount", 0), currency)
    created_epoch = int(
        (stripe_obj.get("created") if is_event_wrapper else None)
        or pi.get("created")
        or datetime.now(UTC).timestamp()
    )
    ts = datetime.fromtimestamp(created_epoch, tz=UTC)

    methods = pi.get("payment_method_types") or ["card"]
    last_err = pi.get("last_payment_error") or {}
    metadata = pi.get("metadata") or {}

    payload = PaymentEventPayload(
        payment_id=payment_id,
        order_id=str(metadata["order_id"]) if metadata.get("order_id") else None,
        payment_method=str(methods[0]),
        payment_status=str(pi.get("status") or "succeeded"),
        currency=currency,
        amount=amount,
        failure_reason=last_err.get("message"),
    )
    evt_id = (
        str(stripe_obj["id"])
        if is_event_wrapper
        else f"stripe-pi-{payment_id}-{created_epoch}"
    )
    envelope = EventEnvelope(
        event_id=evt_id,
        event_type=resolved_type,
        event_timestamp=ts,
        source=EventSource.STRIPE,
        schema_version="1.0",
        entity_id=payment_id,
        payload=payload.model_dump(mode="json"),
    )
    return validate_topic_event("payments.events", envelope.model_dump(mode="json"))


def map_stripe_refund_to_envelope(stripe_obj: dict[str, Any]) -> EventEnvelope:
    """Normalize a Stripe Refund or refund event into a `payments.events` EventEnvelope."""
    is_event_wrapper = stripe_obj.get("object") == "event"
    refund = stripe_obj["data"]["object"] if is_event_wrapper else stripe_obj

    refund_id = str(refund["id"])
    currency = str(refund.get("currency") or "usd").upper()
    amount = _stripe_amount_to_decimal(refund.get("amount", 0), currency)
    created_epoch = int(
        (stripe_obj.get("created") if is_event_wrapper else None)
        or refund.get("created")
        or datetime.now(UTC).timestamp()
    )
    ts = datetime.fromtimestamp(created_epoch, tz=UTC)
    metadata = refund.get("metadata") or {}

    payload = PaymentEventPayload(
        payment_id=str(refund.get("payment_intent") or refund_id),
        order_id=str(metadata["order_id"]) if metadata.get("order_id") else None,
        payment_method="refund",
        payment_status=str(refund.get("status") or "succeeded"),
        currency=currency,
        amount=amount,
        failure_reason=refund.get("reason"),
    )
    evt_id = (
        str(stripe_obj["id"]) if is_event_wrapper else f"stripe-refund-{refund_id}-{created_epoch}"
    )
    envelope = EventEnvelope(
        event_id=evt_id,
        event_type="REFUND_CREATED",
        event_timestamp=ts,
        source=EventSource.STRIPE,
        schema_version="1.0",
        entity_id=refund_id,
        payload=payload.model_dump(mode="json"),
    )
    return validate_topic_event("payments.events", envelope.model_dump(mode="json"))


GA4_EVENT_MAP: dict[str, tuple[str, str]] = {
    "page_view": ("web.events", "PAGE_VIEWED"),
    "view_item": ("web.events", "PRODUCT_VIEWED"),
    "search": ("web.events", "SEARCH_PERFORMED"),
    "add_to_cart": ("cart.events", "CART_ITEM_ADDED"),
    "remove_from_cart": ("cart.events", "CART_ITEM_REMOVED"),
    "begin_checkout": ("cart.events", "CHECKOUT_STARTED"),
}


def map_ga4_row_to_envelope(row: dict[str, Any]) -> tuple[str, EventEnvelope]:
    """Normalize a GA4 BigQuery export row into `(topic, EventEnvelope)`."""
    ga4_name = str(row["event_name"])
    if ga4_name not in GA4_EVENT_MAP:
        raise ValueError(f"Unsupported GA4 event_name '{ga4_name}'")

    topic, event_type = GA4_EVENT_MAP[ga4_name]
    ts_micros = int(row["event_timestamp"])
    ts = datetime.fromtimestamp(ts_micros / 1_000_000, tz=UTC)

    params = row.get("event_params") or []
    anon_id = str(row["user_pseudo_id"])
    session_id = str(_extract_ga4_param(params, "ga_session_id") or anon_id)
    customer_id = str(row["user_id"]) if row.get("user_id") else None
    items = row.get("items") or []
    first_item = items[0] if items else {}
    product_id = str(first_item["item_id"]) if first_item.get("item_id") else None
    bundle_id = str(row.get("event_bundle_sequence_id") or ts_micros)
    event_id = f"ga4-{anon_id}-{ga4_name}-{bundle_id}"

    if topic == "web.events":
        payload = WebEventPayload(
            session_id=session_id,
            anonymous_id=anon_id,
            customer_id=customer_id,
            page_url=str(_extract_ga4_param(params, "page_location") or "/"),
            product_id=product_id,
            search_query=_extract_ga4_param(params, "search_term"),
        )
        entity_id = session_id
    else:
        cart_id = str(_extract_ga4_param(params, "cart_id") or f"cart-{session_id}")
        payload = CartEventPayload(
            cart_id=cart_id,
            session_id=session_id,
            customer_id=customer_id,
            product_id=product_id,
            quantity=max(1, int(first_item.get("quantity", 1))),
            currency=str(_extract_ga4_param(params, "currency") or "INR"),
            unit_price=Decimal(str(first_item.get("price", "0.00"))),
        )
        entity_id = cart_id

    envelope = EventEnvelope(
        event_id=event_id,
        event_type=event_type,
        event_timestamp=ts,
        source=EventSource.GA4,
        schema_version="1.0",
        entity_id=entity_id,
        payload=payload.model_dump(mode="json"),
    )
    return topic, validate_topic_event(topic, envelope.model_dump(mode="json"))


def map_storefront_event_to_envelope(topic: str, raw_event: dict[str, Any]) -> EventEnvelope:
    """Validate and normalize a first-party storefront clickstream or cart event."""
    if topic not in ("web.events", "cart.events"):
        raise ValueError(
            f"Storefront events must target 'web.events' or 'cart.events', got {topic}"
        )

    raw_copy = dict(raw_event)
    raw_copy.setdefault("source", EventSource.STOREFRONT.value)
    raw_copy.setdefault("schema_version", "1.0")
    return validate_topic_event(topic, raw_copy)
