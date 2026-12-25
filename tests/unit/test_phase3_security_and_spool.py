"""Phase 3 Step 1 tests: webhook HMAC verification, replay tolerance, spool, idempotency."""

import json
from pathlib import Path

from contracts.events import DeadLetterEvent
from webhooks.fastapi_app.publisher import JsonlSpoolPublisher, WebhookIdempotencyStore
from webhooks.fastapi_app.security import (
    compute_shopify_hmac,
    compute_stripe_signature,
    verify_shopify_hmac,
    verify_stripe_signature,
)


def test_shopify_hmac_verification_valid_and_tampered() -> None:
    body = b'{"id": 123, "total_price": "4999.00"}'
    secret = "shpss_test_secret"
    sig = compute_shopify_hmac(body, secret)

    assert verify_shopify_hmac(body, sig, secret) is True
    assert verify_shopify_hmac(body + b" ", sig, secret) is False
    assert verify_shopify_hmac(body, "invalid-sig", secret) is False
    assert verify_shopify_hmac(body, None, secret) is False


def test_stripe_signature_verification_and_replay_window() -> None:
    body = b'{"id": "evt_1", "type": "payment_intent.succeeded"}'
    secret = "whsec_test_secret"
    now = 1798185600
    v1 = compute_stripe_signature(body, now, secret)
    header = f"t={now},v1={v1}"

    assert verify_stripe_signature(body, header, secret, now_epoch=now + 60) is True
    assert verify_stripe_signature(body, header, secret, now_epoch=now + 600) is False
    assert verify_stripe_signature(body + b"x", header, secret, now_epoch=now + 10) is False
    assert verify_stripe_signature(body, "t=bad,v1=123", secret, now_epoch=now) is False


def test_jsonl_spool_publisher_writes_events_and_dlq(tmp_path: Path) -> None:
    pub = JsonlSpoolPublisher(tmp_path / "webhooks")
    pub.publish("commerce.orders", "order-1", {"event_id": "evt-1", "entity_id": "order-1"})
    pub.publish_dlq(
        DeadLetterEvent(
            original_event_id="evt-bad",
            source_topic="commerce.orders",
            failure_reason="bad amount",
            raw_payload={"total_price": "-1"},
        )
    )

    spool_files = list((tmp_path / "webhooks" / "spool").rglob("events.jsonl"))
    dlq_files = list((tmp_path / "webhooks" / "dlq").rglob("events.jsonl"))
    assert len(spool_files) == 1
    assert len(dlq_files) == 1

    spool_record = json.loads(spool_files[0].read_text(encoding="utf-8").splitlines()[0])
    assert spool_record["key"] == "order-1"
    dlq_record = json.loads(dlq_files[0].read_text(encoding="utf-8").splitlines()[0])
    assert dlq_record["original_event_id"] == "evt-bad"


def test_idempotency_store_persists_across_restarts(tmp_path: Path) -> None:
    state_file = tmp_path / "seen.txt"
    store1 = WebhookIdempotencyStore(state_file)
    assert store1.mark_seen("wh-101") is True
    assert store1.mark_seen("wh-101") is False

    store2 = WebhookIdempotencyStore(state_file)
    assert store2.contains("wh-101") is True
    assert store2.mark_seen("wh-101") is False
    assert store2.mark_seen("wh-102") is True
