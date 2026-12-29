"""Phase 4 integration test: FastAPI webhook -> live Kafka broker -> consumer & DLQ."""

from __future__ import annotations

import json
import socket
import uuid
from pathlib import Path

import pytest
from confluent_kafka import Consumer
from fastapi.testclient import TestClient

from kafka.consumers.event_consumer import ContractKafkaConsumer
from kafka.topics.config import ensure_topics
from webhooks.fastapi_app.main import WebhookConfig, create_app
from webhooks.fastapi_app.publisher import KafkaEventPublisher, WebhookIdempotencyStore
from webhooks.fastapi_app.security import compute_shopify_hmac

SAMPLES_DIR = Path(__file__).resolve().parents[2] / "contracts" / "sample_payloads"
BOOTSTRAP = "localhost:9092"


def _kafka_reachable() -> bool:
    try:
        with socket.create_connection(("127.0.0.1", 9092), timeout=1.0):
            return True
    except OSError:
        return False


@pytest.mark.skipif(not _kafka_reachable(), reason="Local Kafka broker not running on 9092")
def test_live_webhook_to_kafka_and_dlq_roundtrip(tmp_path: Path) -> None:
    ensure_topics(BOOTSTRAP)
    secret = "shpss_kafka_int_test"
    run_tag = uuid.uuid4().hex[:8]

    app = create_app(
        config=WebhookConfig(shopify_secret=secret, stripe_secret="whsec_unused"),
        publisher=KafkaEventPublisher(bootstrap_servers=BOOTSTRAP),
        idempotency_store=WebhookIdempotencyStore(tmp_path / "ids.txt"),
    )
    client = TestClient(app)

    # 1. Valid signed Shopify order -> commerce.orders
    order_payload = json.loads((SAMPLES_DIR / "shopify_order.json").read_text(encoding="utf-8"))
    order_payload["id"] = int(f"9{int(run_tag, 16) % 1000000:06d}")
    order_bytes = json.dumps(order_payload).encode("utf-8")
    valid_wh_id = f"live-ok-{run_tag}"

    ok_resp = client.post(
        "/webhooks/shopify",
        content=order_bytes,
        headers={
            "X-Shopify-Topic": "orders/create",
            "X-Shopify-Hmac-Sha256": compute_shopify_hmac(order_bytes, secret),
            "X-Shopify-Webhook-Id": valid_wh_id,
        },
    )
    assert ok_resp.status_code == 202
    assert ok_resp.json()["status"] == "accepted"

    # 2. Invalid Shopify order (negative amount) -> dead-letter.events
    bad_bytes = json.dumps({"id": 404, "total_price": "-99.00", "currency": "INR"}).encode("utf-8")
    bad_wh_id = f"live-bad-{run_tag}"
    bad_resp = client.post(
        "/webhooks/shopify",
        content=bad_bytes,
        headers={
            "X-Shopify-Topic": "orders/create",
            "X-Shopify-Hmac-Sha256": compute_shopify_hmac(bad_bytes, secret),
            "X-Shopify-Webhook-Id": bad_wh_id,
        },
    )
    assert bad_resp.status_code == 202
    assert bad_resp.json()["status"] == "dead_lettered"

    # 3. Consume commerce.orders with ContractKafkaConsumer
    consumed_ids: list[str] = []
    consumer = ContractKafkaConsumer(
        bootstrap_servers=BOOTSTRAP,
        group_id=f"test-orders-{run_tag}",
        auto_offset_reset="earliest",
    )
    try:
        consumer.poll_batch(
            ["commerce.orders"],
            lambda _topic, env: consumed_ids.append(env.event_id),
            max_messages=50,
            poll_timeout=0.5,
            max_empty_polls=4,
        )
    finally:
        consumer.close()
    assert valid_wh_id in consumed_ids

    # 4. Consume dead-letter.events and verify rejected payload arrived
    raw_dlq_consumer = Consumer(
        {
            "bootstrap.servers": BOOTSTRAP,
            "group.id": f"test-dlq-{run_tag}",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    raw_dlq_consumer.subscribe(["dead-letter.events"])
    found_dlq = None
    try:
        empty = 0
        while empty < 6:
            msg = raw_dlq_consumer.poll(0.5)
            if msg is None:
                empty += 1
                continue
            empty = 0
            if msg.error():
                continue
            data = json.loads(msg.value().decode("utf-8"))
            if data.get("original_event_id") == bad_wh_id:
                found_dlq = data
                break
    finally:
        raw_dlq_consumer.close()

    assert found_dlq is not None
    assert found_dlq["source_topic"] == "commerce.orders"
