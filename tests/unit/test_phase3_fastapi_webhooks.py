"""Phase 3 Step 2 tests: FastAPI webhook endpoints, signatures, dedup, and DLQ routing."""

import json
import time
from pathlib import Path

from fastapi.testclient import TestClient

from webhooks.fastapi_app.main import WebhookConfig, create_app
from webhooks.fastapi_app.publisher import JsonlSpoolPublisher, WebhookIdempotencyStore
from webhooks.fastapi_app.security import compute_shopify_hmac, compute_stripe_signature

SAMPLES_DIR = Path(__file__).resolve().parents[2] / "contracts" / "sample_payloads"


def _build_test_client(tmp_path: Path) -> TestClient:
    cfg = WebhookConfig(
        shopify_secret="shpss_test_secret",
        stripe_secret="whsec_test_secret",
    )
    app = create_app(
        config=cfg,
        publisher=JsonlSpoolPublisher(tmp_path / "webhooks"),
        idempotency_store=WebhookIdempotencyStore(tmp_path / "state" / "webhook_ids.txt"),
    )
    return TestClient(app)


def test_health_endpoint(tmp_path: Path) -> None:
    client = _build_test_client(tmp_path)
    resp = client.get("/health")
    assert resp.status_code == 200
    body = resp.json()
    assert body["status"] == "ok"
    assert body["shopify_configured"] is True
    assert body["stripe_configured"] is True


def test_shopify_webhook_accepts_signed_order_and_deduplicates_retry(tmp_path: Path) -> None:
    client = _build_test_client(tmp_path)
    raw_bytes = (SAMPLES_DIR / "shopify_order.json").read_bytes()
    hmac_sig = compute_shopify_hmac(raw_bytes, "shpss_test_secret")
    headers = {
        "X-Shopify-Topic": "orders/create",
        "X-Shopify-Hmac-Sha256": hmac_sig,
        "X-Shopify-Webhook-Id": "wh-shopify-ord-1",
        "Content-Type": "application/json",
    }

    resp1 = client.post("/webhooks/shopify", content=raw_bytes, headers=headers)
    assert resp1.status_code == 202
    assert resp1.json()["status"] == "accepted"
    assert resp1.json()["topic"] == "commerce.orders"

    # Retry with same X-Shopify-Webhook-Id is deduplicated
    resp2 = client.post("/webhooks/shopify", content=raw_bytes, headers=headers)
    assert resp2.json()["status"] == "duplicate"

    spool_files = list((tmp_path / "webhooks" / "spool").rglob("events.jsonl"))
    assert len(spool_files) == 1
    lines = spool_files[0].read_text(encoding="utf-8").splitlines()
    assert len(lines) == 1


def test_shopify_webhook_rejects_bad_hmac_and_routes_invalid_payload_to_dlq(
    tmp_path: Path,
) -> None:
    client = _build_test_client(tmp_path)
    bad_order = json.dumps({"id": 999, "total_price": "-50.00", "currency": "INR"}).encode()

    # Wrong signature -> 401
    unauth = client.post(
        "/webhooks/shopify",
        content=bad_order,
        headers={"X-Shopify-Topic": "orders/create", "X-Shopify-Hmac-Sha256": "wrong"},
    )
    assert unauth.status_code == 401

    # Valid signature + negative amount -> dead_lettered
    good_sig = compute_shopify_hmac(bad_order, "shpss_test_secret")
    dlq_resp = client.post(
        "/webhooks/shopify",
        content=bad_order,
        headers={
            "X-Shopify-Topic": "orders/create",
            "X-Shopify-Hmac-Sha256": good_sig,
            "X-Shopify-Webhook-Id": "wh-bad-ord",
        },
    )
    assert dlq_resp.status_code == 202
    assert dlq_resp.json()["status"] == "dead_lettered"
    dlq_files = list((tmp_path / "webhooks" / "dlq").rglob("events.jsonl"))
    assert len(dlq_files) == 1


def test_stripe_webhook_accepts_payment_and_refund_events_and_rejects_bad_sig(
    tmp_path: Path,
) -> None:
    client = _build_test_client(tmp_path)
    now = int(time.time())

    pi_bytes = (SAMPLES_DIR / "stripe_payment_intent_event.json").read_bytes()
    pi_sig = compute_stripe_signature(pi_bytes, now, "whsec_test_secret")
    resp1 = client.post(
        "/webhooks/stripe",
        content=pi_bytes,
        headers={"Stripe-Signature": f"t={now},v1={pi_sig}"},
    )
    assert resp1.status_code == 202
    assert resp1.json()["status"] == "accepted"
    assert resp1.json()["topic"] == "payments.events"

    # Duplicate delivery
    dup = client.post(
        "/webhooks/stripe",
        content=pi_bytes,
        headers={"Stripe-Signature": f"t={now},v1={pi_sig}"},
    )
    assert dup.json()["status"] == "duplicate"

    # Refund event
    ref_bytes = (SAMPLES_DIR / "stripe_refund_event.json").read_bytes()
    ref_sig = compute_stripe_signature(ref_bytes, now, "whsec_test_secret")
    ref_resp = client.post(
        "/webhooks/stripe",
        content=ref_bytes,
        headers={"Stripe-Signature": f"t={now},v1={ref_sig}"},
    )
    assert ref_resp.status_code == 202
    assert ref_resp.json()["event_id"] == "evt_3QxTestRefund1"

    # Bad signature
    bad_resp = client.post(
        "/webhooks/stripe",
        content=ref_bytes,
        headers={"Stripe-Signature": f"t={now},v1=deadbeef"},
    )
    assert bad_resp.status_code == 401
