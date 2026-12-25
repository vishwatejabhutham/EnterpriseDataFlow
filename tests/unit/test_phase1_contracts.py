"""Phase 1 Step 1 tests: validate Common Event Envelope and topic data contracts."""

from datetime import UTC

import pytest
from pydantic import ValidationError

from contracts import (
    DeadLetterEvent,
    EventEnvelope,
    EventSource,
    validate_topic_event,
)


def test_event_envelope_normalizes_utc_timestamp() -> None:
    env = EventEnvelope(
        event_id="evt-10001",
        event_type="ORDER_CREATED",
        event_timestamp="2026-12-14T16:00:00+05:30",
        source=EventSource.SHOPIFY,
        schema_version="1.0",
        entity_id="order-501",
        payload={"order_id": "order-501"},
    )
    assert env.event_timestamp.tzinfo == UTC
    assert env.event_timestamp.hour == 10
    assert env.event_timestamp.minute == 30


def test_event_envelope_rejects_naive_timestamp() -> None:
    with pytest.raises(ValidationError, match="timezone"):
        EventEnvelope(
            event_id="evt-10002",
            event_type="ORDER_CREATED",
            event_timestamp="2026-12-14T10:30:00",
            source="shopify",
            entity_id="order-501",
            payload={},
        )


@pytest.mark.parametrize(
    ("topic", "raw_event"),
    [
        (
            "commerce.orders",
            {
                "event_id": "evt-ord-1",
                "event_type": "ORDER_CREATED",
                "event_timestamp": "2026-12-14T10:30:00Z",
                "source": "shopify",
                "schema_version": "1.0",
                "entity_id": "order-501",
                "payload": {
                    "order_id": "order-501",
                    "customer_id": "cust-101",
                    "order_status": "paid",
                    "currency": "inr",
                    "total_amount": "65000.00",
                    "item_count": 2,
                },
            },
        ),
        (
            "payments.events",
            {
                "event_id": "evt-pay-1",
                "event_type": "PAYMENT_SUCCEEDED",
                "event_timestamp": "2026-12-14T10:31:00Z",
                "source": "stripe",
                "schema_version": "1.0",
                "entity_id": "pi_3Qx123",
                "payload": {
                    "payment_id": "pi_3Qx123",
                    "order_id": "order-501",
                    "payment_method": "card",
                    "payment_status": "succeeded",
                    "currency": "usd",
                    "amount": "120.50",
                },
            },
        ),
        (
            "commerce.products",
            {
                "event_id": "evt-prod-1",
                "event_type": "PRODUCT_UPDATED",
                "event_timestamp": "2026-12-14T10:32:00Z",
                "source": "shopify",
                "schema_version": "1.0",
                "entity_id": "prod-901",
                "payload": {
                    "product_id": "prod-901",
                    "title": "Wireless Headphones",
                    "category": "Electronics",
                    "currency": "INR",
                    "price": 4999,
                    "inventory_quantity": 40,
                },
            },
        ),
        (
            "web.events",
            {
                "event_id": "evt-web-1",
                "event_type": "PRODUCT_VIEWED",
                "event_timestamp": "2026-12-14T10:33:00Z",
                "source": "storefront",
                "schema_version": "1.0",
                "entity_id": "sess-abc",
                "payload": {
                    "session_id": "sess-abc",
                    "anonymous_id": "anon-99",
                    "page_url": "/products/prod-901",
                    "product_id": "prod-901",
                },
            },
        ),
        (
            "cart.events",
            {
                "event_id": "evt-cart-1",
                "event_type": "CART_ITEM_ADDED",
                "event_timestamp": "2026-12-14T10:34:00Z",
                "source": "storefront",
                "schema_version": "1.0",
                "entity_id": "cart-77",
                "payload": {
                    "cart_id": "cart-77",
                    "session_id": "sess-abc",
                    "product_id": "prod-901",
                    "quantity": 1,
                    "currency": "INR",
                    "unit_price": "4999.00",
                },
            },
        ),
    ],
)
def test_validate_topic_event_accepts_valid_contracts(topic: str, raw_event: dict) -> None:
    envelope = validate_topic_event(topic, raw_event)
    assert envelope.event_id == raw_event["event_id"]


def test_validate_topic_event_rejects_negative_amount_and_bad_currency() -> None:
    bad_order = {
        "event_id": "evt-bad-1",
        "event_type": "ORDER_CREATED",
        "event_timestamp": "2026-12-14T10:30:00Z",
        "source": "shopify",
        "entity_id": "order-bad",
        "payload": {
            "order_id": "order-bad",
            "customer_id": "cust-101",
            "order_status": "paid",
            "currency": "IN",
            "total_amount": -10,
        },
    }
    with pytest.raises(ValidationError):
        validate_topic_event("commerce.orders", bad_order)


def test_validate_topic_event_rejects_mismatched_event_type() -> None:
    mismatched = {
        "event_id": "evt-mismatch",
        "event_type": "PAYMENT_SUCCEEDED",
        "event_timestamp": "2026-12-14T10:30:00Z",
        "source": "stripe",
        "entity_id": "pi_1",
        "payload": {
            "order_id": "order-501",
            "customer_id": "cust-101",
            "order_status": "paid",
            "currency": "INR",
            "total_amount": 100,
        },
    }
    with pytest.raises(ValueError, match="PAYMENT_SUCCEEDED"):
        validate_topic_event("commerce.orders", mismatched)


def test_dead_letter_event_wraps_invalid_payload() -> None:
    dlq = DeadLetterEvent(
        original_event_id="evt-bad-1",
        source_topic="commerce.orders",
        failure_reason="total_amount must be >= 0",
        raw_payload={"total_amount": -10},
    )
    assert dlq.source_topic == "commerce.orders"
    assert dlq.failed_at.tzinfo == UTC
