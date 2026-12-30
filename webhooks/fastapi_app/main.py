"""FastAPI webhook receiver for signed Shopify and Stripe events."""

from __future__ import annotations

import json
import os
from dataclasses import dataclass
from typing import Any

from dotenv import load_dotenv
from fastapi import FastAPI, Header, HTTPException, Request, status

from contracts.events import CartEventType, DeadLetterEvent, WebEventType
from contracts.mappers import (
    map_shopify_order_to_envelope,
    map_shopify_product_to_envelope,
    map_storefront_event_to_envelope,
    map_stripe_payment_intent_to_envelope,
    map_stripe_refund_to_envelope,
)
from ingestion.common.logging import get_logger
from webhooks.fastapi_app.publisher import (
    EventPublisher,
    JsonlSpoolPublisher,
    KafkaEventPublisher,
    WebhookIdempotencyStore,
)
from webhooks.fastapi_app.security import verify_shopify_hmac, verify_stripe_signature

SHOPIFY_TOPIC_MAP: dict[str, tuple[str, str]] = {
    "orders/create": ("commerce.orders", "ORDER_CREATED"),
    "orders/updated": ("commerce.orders", "ORDER_UPDATED"),
    "orders/cancelled": ("commerce.orders", "ORDER_CANCELLED"),
    "products/create": ("commerce.products", "PRODUCT_CREATED"),
    "products/update": ("commerce.products", "PRODUCT_UPDATED"),
}

STRIPE_PAYMENT_INTENT_TYPES = frozenset(
    {"payment_intent.succeeded", "payment_intent.payment_failed"}
)
STRIPE_REFUND_TYPES = frozenset({"refund.created", "charge.refund.created", "refund.updated"})


@dataclass(frozen=True)
class WebhookConfig:
    shopify_secret: str
    stripe_secret: str
    shopify_currency: str = "INR"
    stripe_tolerance_seconds: int = 300


def create_app(
    *,
    config: WebhookConfig | None = None,
    publisher: EventPublisher | None = None,
    idempotency_store: WebhookIdempotencyStore | None = None,
) -> FastAPI:
    """Create and configure the FastAPI webhook receiver application."""
    load_dotenv(override=False)
    cfg = config or WebhookConfig(
        shopify_secret=(
            os.environ.get("SHOPIFY_WEBHOOK_SECRET")
            or os.environ.get("SHOPIFY_CLIENT_SECRET")
            or ""
        ).strip(),
        stripe_secret=os.environ.get("STRIPE_WEBHOOK_SECRET", "").strip(),
    )
    if publisher is not None:
        pub = publisher
    elif os.environ.get("EVENT_PUBLISHER", "spool").strip().lower() == "kafka":
        pub = KafkaEventPublisher(
            bootstrap_servers=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
            dlq_topic=os.environ.get("KAFKA_TOPIC_DLQ", "dead-letter.events"),
        )
    else:
        pub = JsonlSpoolPublisher()
    dedup = idempotency_store or WebhookIdempotencyStore()
    logger = get_logger("webhooks.fastapi_app")

    application = FastAPI(title="EnterpriseDataFlow Webhook Receiver", version="1.0.0")
    application.state.config = cfg
    application.state.publisher = pub
    application.state.idempotency = dedup

    @application.get("/health")
    def health() -> dict[str, Any]:
        return {
            "status": "ok",
            "service": "webhooks",
            "shopify_configured": bool(cfg.shopify_secret),
            "stripe_configured": bool(cfg.stripe_secret),
        }

    @application.post("/webhooks/shopify", status_code=status.HTTP_202_ACCEPTED)
    async def receive_shopify_webhook(
        request: Request,
        x_shopify_topic: str | None = Header(default=None),
        x_shopify_hmac_sha256: str | None = Header(default=None),
        x_shopify_webhook_id: str | None = Header(default=None),
    ) -> dict[str, Any]:
        raw_body = await request.body()
        if not verify_shopify_hmac(raw_body, x_shopify_hmac_sha256, cfg.shopify_secret):
            logger.warning("shopify_webhook_invalid_signature", extra={"topic": x_shopify_topic})
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail="Invalid Shopify HMAC signature",
            )

        try:
            body = json.loads(raw_body.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise HTTPException(status_code=400, detail=f"Invalid JSON payload: {exc}") from exc

        if not x_shopify_topic or x_shopify_topic not in SHOPIFY_TOPIC_MAP:
            return {"status": "ignored", "topic": x_shopify_topic}

        kafka_topic, event_type = SHOPIFY_TOPIC_MAP[x_shopify_topic]
        dedup_id = x_shopify_webhook_id or (
            f"shopify:{x_shopify_topic}:{body.get('id')}:{body.get('updated_at')}"
        )
        if dedup.contains(dedup_id):
            return {"status": "duplicate", "event_id": dedup_id}

        try:
            if kafka_topic == "commerce.orders":
                envelope = map_shopify_order_to_envelope(
                    body, event_type=event_type, event_id=x_shopify_webhook_id
                )
            else:
                envelope = map_shopify_product_to_envelope(
                    body,
                    event_type=event_type,
                    currency=cfg.shopify_currency,
                    event_id=x_shopify_webhook_id,
                )
        except Exception as exc:
            dlq = DeadLetterEvent(
                original_event_id=dedup_id,
                source_topic=kafka_topic,
                failure_reason=str(exc),
                raw_payload=body,
            )
            pub.publish_dlq(dlq)
            dedup.mark_seen(dedup_id)
            logger.warning(
                "shopify_webhook_dead_lettered",
                extra={"topic": kafka_topic, "event_id": dedup_id, "error": str(exc)},
            )
            return {"status": "dead_lettered", "topic": kafka_topic, "event_id": dedup_id}

        pub.publish(kafka_topic, envelope.entity_id, envelope.model_dump(mode="json"))
        dedup.mark_seen(dedup_id)
        logger.info(
            "shopify_webhook_accepted",
            extra={"topic": kafka_topic, "event_id": envelope.event_id},
        )
        return {"status": "accepted", "topic": kafka_topic, "event_id": envelope.event_id}

    @application.post("/webhooks/stripe", status_code=status.HTTP_202_ACCEPTED)
    async def receive_stripe_webhook(
        request: Request,
        stripe_signature: str | None = Header(default=None),
    ) -> dict[str, Any]:
        raw_body = await request.body()
        if not verify_stripe_signature(
            raw_body,
            stripe_signature,
            cfg.stripe_secret,
            tolerance_seconds=cfg.stripe_tolerance_seconds,
        ):
            logger.warning("stripe_webhook_invalid_signature")
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail="Invalid Stripe signature",
            )

        try:
            body = json.loads(raw_body.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise HTTPException(status_code=400, detail=f"Invalid JSON payload: {exc}") from exc

        stripe_type = body.get("type")
        if (
            stripe_type not in STRIPE_PAYMENT_INTENT_TYPES
            and stripe_type not in STRIPE_REFUND_TYPES
        ):
            return {"status": "ignored", "type": stripe_type}

        event_id = str(body.get("id") or "")
        if event_id and dedup.contains(event_id):
            return {"status": "duplicate", "event_id": event_id}

        try:
            if stripe_type in STRIPE_PAYMENT_INTENT_TYPES:
                envelope = map_stripe_payment_intent_to_envelope(body)
            else:
                envelope = map_stripe_refund_to_envelope(body)
        except Exception as exc:
            dlq = DeadLetterEvent(
                original_event_id=event_id or None,
                source_topic="payments.events",
                failure_reason=str(exc),
                raw_payload=body,
            )
            pub.publish_dlq(dlq)
            if event_id:
                dedup.mark_seen(event_id)
            logger.warning(
                "stripe_webhook_dead_lettered",
                extra={"event_id": event_id, "error": str(exc)},
            )
            return {"status": "dead_lettered", "topic": "payments.events", "event_id": event_id}

        pub.publish("payments.events", envelope.entity_id, envelope.model_dump(mode="json"))
        if event_id:
            dedup.mark_seen(event_id)
        logger.info(
            "stripe_webhook_accepted",
            extra={"topic": "payments.events", "event_id": envelope.event_id},
        )
        return {"status": "accepted", "topic": "payments.events", "event_id": envelope.event_id}

    @application.post("/events/clickstream", status_code=status.HTTP_202_ACCEPTED)
    async def receive_clickstream_event(request: Request) -> dict[str, Any]:
        raw_body = await request.body()
        try:
            body = json.loads(raw_body.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise HTTPException(status_code=400, detail=f"Invalid JSON payload: {exc}") from exc

        if not isinstance(body, dict):
            raise HTTPException(status_code=400, detail="Payload must be a JSON object")

        event_type = str(body.get("event_type") or "")
        topic = body.get("topic")
        if not topic:
            if event_type in {e.value for e in CartEventType}:
                topic = "cart.events"
            elif event_type in {e.value for e in WebEventType}:
                topic = "web.events"
            else:
                topic = "web.events"

        event_id = str(body.get("event_id") or "")
        if event_id and dedup.contains(event_id):
            return {"status": "duplicate", "event_id": event_id}

        candidate = {k: v for k, v in body.items() if k != "topic"}
        try:
            envelope = map_storefront_event_to_envelope(topic, candidate)
        except Exception as exc:
            dlq = DeadLetterEvent(
                original_event_id=event_id or None,
                source_topic=str(topic),
                failure_reason=str(exc),
                raw_payload=body,
            )
            pub.publish_dlq(dlq)
            if event_id:
                dedup.mark_seen(event_id)
            return {"status": "dead_lettered", "topic": str(topic), "event_id": event_id}

        pub.publish(topic, envelope.entity_id, envelope.model_dump(mode="json"))
        if event_id:
            dedup.mark_seen(event_id)
        return {"status": "accepted", "topic": topic, "event_id": envelope.event_id}

    return application


app = create_app()
