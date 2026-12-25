"""Phase 3 integration test: live Uvicorn HTTP webhook delivery -> validation -> spool."""

from __future__ import annotations

import json
import socket
import threading
import time
from pathlib import Path

import requests
import uvicorn

from webhooks.fastapi_app.main import WebhookConfig, create_app
from webhooks.fastapi_app.publisher import JsonlSpoolPublisher, WebhookIdempotencyStore
from webhooks.fastapi_app.send_test_webhook import (
    send_signed_shopify_webhook,
    send_signed_stripe_webhook,
)

SAMPLES_DIR = Path(__file__).resolve().parents[2] / "contracts" / "sample_payloads"


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def test_live_uvicorn_webhook_end_to_end(tmp_path: Path) -> None:
    port = _free_port()
    app = create_app(
        config=WebhookConfig(
            shopify_secret="shpss_live_test",
            stripe_secret="whsec_live_test",
        ),
        publisher=JsonlSpoolPublisher(tmp_path / "webhooks"),
        idempotency_store=WebhookIdempotencyStore(tmp_path / "state" / "ids.txt"),
    )
    server = uvicorn.Server(uvicorn.Config(app, host="127.0.0.1", port=port, log_level="error"))
    thread = threading.Thread(target=server.run, daemon=True)
    thread.start()

    base_url = f"http://127.0.0.1:{port}"
    try:
        for _ in range(30):
            try:
                if requests.get(f"{base_url}/health", timeout=0.5).status_code == 200:
                    break
            except requests.RequestException:
                time.sleep(0.05)

        shopify_resp = send_signed_shopify_webhook(
            base_url=base_url,
            secret="shpss_live_test",
            payload_bytes=(SAMPLES_DIR / "shopify_order.json").read_bytes(),
            topic="orders/create",
            webhook_id="int-wh-1",
        )
        assert shopify_resp.status_code == 202
        assert shopify_resp.json()["status"] == "accepted"

        stripe_resp = send_signed_stripe_webhook(
            base_url=base_url,
            secret="whsec_live_test",
            payload_bytes=(SAMPLES_DIR / "stripe_payment_intent_event.json").read_bytes(),
        )
        assert stripe_resp.status_code == 202
        assert stripe_resp.json()["status"] == "accepted"

        spool_root = tmp_path / "webhooks" / "spool"
        order_spool = list((spool_root / "topic=commerce.orders").rglob("*.jsonl"))
        pay_spool = list((spool_root / "topic=payments.events").rglob("*.jsonl"))
        assert len(order_spool) == 1
        assert len(pay_spool) == 1

        order_record = json.loads(order_spool[0].read_text(encoding="utf-8").splitlines()[0])
        assert order_record["event"]["source"] == "shopify"
        assert order_record["event"]["entity_id"] == "5849123401"

        pay_record = json.loads(pay_spool[0].read_text(encoding="utf-8").splitlines()[0])
        assert pay_record["event"]["source"] == "stripe"
        assert pay_record["event"]["event_type"] == "PAYMENT_SUCCEEDED"
    finally:
        server.should_exit = True
        thread.join(timeout=3)
