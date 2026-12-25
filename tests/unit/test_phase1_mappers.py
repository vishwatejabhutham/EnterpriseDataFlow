"""Phase 1 Step 3 tests: validate source-to-contract mappers against sample payloads."""

import json
from datetime import UTC
from decimal import Decimal
from pathlib import Path

import pytest

from contracts.mappers import (
    map_ga4_row_to_envelope,
    map_shopify_order_to_envelope,
    map_shopify_product_to_envelope,
    map_storefront_event_to_envelope,
    map_stripe_payment_intent_to_envelope,
    map_stripe_refund_to_envelope,
)

SAMPLES_DIR = Path(__file__).resolve().parents[2] / "contracts" / "sample_payloads"


def _load_sample(name: str) -> dict:
    return json.loads((SAMPLES_DIR / name).read_text(encoding="utf-8"))


def test_map_shopify_order_sample_payload() -> None:
    raw = _load_sample("shopify_order.json")
    env = map_shopify_order_to_envelope(raw)
    assert env.source.value == "shopify"
    assert env.event_type == "ORDER_CREATED"
    assert env.entity_id == "5849123401"
    assert env.event_timestamp.tzinfo == UTC
    assert env.payload["currency"] == "INR"
    assert Decimal(str(env.payload["total_amount"])) == Decimal("4999.00")
    assert env.payload["item_count"] == 1


def test_map_shopify_cancelled_order_overrides_status() -> None:
    raw = _load_sample("shopify_order.json")
    raw["cancelled_at"] = "2026-12-14T11:00:00Z"
    env = map_shopify_order_to_envelope(raw, event_type="ORDER_CANCELLED")
    assert env.event_type == "ORDER_CANCELLED"
    assert env.payload["order_status"] == "cancelled"


def test_map_shopify_product_sums_variant_inventory() -> None:
    raw = _load_sample("shopify_product.json")
    env = map_shopify_product_to_envelope(raw)
    assert env.source.value == "shopify"
    assert env.entity_id == "880011"
    assert env.payload["inventory_quantity"] == 40
    assert Decimal(str(env.payload["price"])) == Decimal("4999.00")


def test_map_stripe_payment_intent_converts_minor_units() -> None:
    raw = _load_sample("stripe_payment_intent_event.json")
    env = map_stripe_payment_intent_to_envelope(raw)
    assert env.source.value == "stripe"
    assert env.event_type == "PAYMENT_SUCCEEDED"
    assert env.event_id == "evt_3QxTestPayment1"
    assert env.payload["currency"] == "INR"
    assert Decimal(str(env.payload["amount"])) == Decimal("4999.00")
    assert env.payload["order_id"] == "5849123401"


def test_map_stripe_failed_payment_and_zero_decimal_jpy() -> None:
    raw_pi = {
        "id": "pi_jpy_fail_1",
        "object": "payment_intent",
        "amount": 12000,
        "currency": "jpy",
        "status": "requires_payment_method",
        "created": 1797244200,
        "payment_method_types": ["card"],
        "last_payment_error": {"message": "Your card was declined."},
    }
    env = map_stripe_payment_intent_to_envelope(raw_pi)
    assert env.event_type == "PAYMENT_FAILED"
    assert env.payload["currency"] == "JPY"
    assert Decimal(str(env.payload["amount"])) == Decimal("12000.00")
    assert env.payload["failure_reason"] == "Your card was declined."


def test_map_stripe_refund_sample_payload() -> None:
    raw = _load_sample("stripe_refund_event.json")
    env = map_stripe_refund_to_envelope(raw)
    assert env.event_type == "REFUND_CREATED"
    assert env.entity_id == "re_3QxTestRefund1"
    assert env.payload["payment_id"] == "pi_3QxTestPayment1"
    assert env.payload["failure_reason"] == "requested_by_customer"


def test_map_ga4_bigquery_row_sample_payload() -> None:
    raw = _load_sample("ga4_bigquery_row.json")
    topic, env = map_ga4_row_to_envelope(raw)
    assert topic == "cart.events"
    assert env.event_type == "CART_ITEM_ADDED"
    assert env.source.value == "ga4"
    assert env.payload["product_id"] == "880011"
    assert Decimal(str(env.payload["unit_price"])) == Decimal("4999.00")


def test_map_ga4_unsupported_event_raises() -> None:
    with pytest.raises(ValueError, match="Unsupported GA4 event_name"):
        map_ga4_row_to_envelope({"event_name": "scroll", "event_timestamp": 1797244200000000})


def test_map_storefront_sample_payload() -> None:
    raw = _load_sample("storefront_web_event.json")
    env = map_storefront_event_to_envelope("web.events", raw)
    assert env.source.value == "storefront"
    assert env.event_type == "SEARCH_PERFORMED"
    assert env.payload["search_query"] == "headphones"
