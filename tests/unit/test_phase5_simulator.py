"""Phase 5 Step 2 tests: clickstream simulator CLI and FastAPI clickstream endpoint."""

import json
from pathlib import Path

from fastapi.testclient import TestClient

from streaming.event_simulator.run import run_simulation
from webhooks.fastapi_app.main import WebhookConfig, create_app
from webhooks.fastapi_app.publisher import JsonlSpoolPublisher, WebhookIdempotencyStore

SAMPLES_DIR = Path(__file__).resolve().parents[2] / "contracts" / "sample_payloads"


def test_run_simulation_with_spool_duplicates_and_dlq(tmp_path: Path) -> None:
    pub = JsonlSpoolPublisher(tmp_path / "webhooks")
    stats = run_simulation(
        sessions=6,
        duplicate_rate=0.5,
        invalid_rate=0.5,
        seed=7,
        publisher=pub,
        raw_dir=tmp_path / "nonexistent_raw",
    )

    assert stats.sessions_generated == 6
    assert stats.web_events >= 18  # >= 3 web events per session
    assert stats.duplicates_injected > 0
    assert stats.invalid_injected > 0

    web_spool = list((tmp_path / "webhooks" / "spool" / "topic=web.events").rglob("*.jsonl"))
    dlq_spool = list((tmp_path / "webhooks" / "dlq").rglob("*.jsonl"))
    assert len(web_spool) == 1
    assert len(dlq_spool) == 1


def test_fastapi_clickstream_endpoint_accepts_deduplicates_and_dlqs(tmp_path: Path) -> None:
    app = create_app(
        config=WebhookConfig(shopify_secret="s", stripe_secret="w"),
        publisher=JsonlSpoolPublisher(tmp_path / "webhooks"),
        idempotency_store=WebhookIdempotencyStore(tmp_path / "state" / "ids.txt"),
    )
    client = TestClient(app)

    valid_web = json.loads((SAMPLES_DIR / "storefront_web_event.json").read_text(encoding="utf-8"))
    resp1 = client.post("/events/clickstream", json=valid_web)
    assert resp1.status_code == 202
    assert resp1.json() == {
        "status": "accepted",
        "topic": "web.events",
        "event_id": "evt-sf-web-1001",
    }

    dup = client.post("/events/clickstream", json=valid_web)
    assert dup.json()["status"] == "duplicate"

    bad_cart = {
        "event_id": "evt-sf-bad-cart",
        "event_type": "CART_ITEM_ADDED",
        "event_timestamp": "2026-12-30T10:00:00Z",
        "entity_id": "cart-1",
        "payload": {
            "cart_id": "cart-1",
            "session_id": "sess-1",
            "quantity": 0,
            "currency": "INR",
            "unit_price": -5,
        },
    }
    bad_resp = client.post("/events/clickstream", json=bad_cart)
    assert bad_resp.status_code == 202
    assert bad_resp.json()["status"] == "dead_lettered"
    assert bad_resp.json()["topic"] == "cart.events"
