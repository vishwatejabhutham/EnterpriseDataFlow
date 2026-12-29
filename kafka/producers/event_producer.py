"""Contract-validated idempotent Kafka event producer with DLQ routing."""

from __future__ import annotations

import json
from typing import Any

from confluent_kafka import Producer

from contracts.envelope import EventEnvelope
from contracts.events import DeadLetterEvent, validate_topic_event
from ingestion.common.logging import get_logger


class ContractKafkaProducer:
    """Publishes contract-validated `EventEnvelope` messages to Kafka topics."""

    def __init__(
        self,
        bootstrap_servers: str = "localhost:9092",
        *,
        dlq_topic: str = "dead-letter.events",
        producer: Producer | None = None,
    ) -> None:
        self.dlq_topic = dlq_topic
        self.logger = get_logger(__name__)
        self._delivery_errors: list[str] = []
        self._producer = producer or Producer(
            {
                "bootstrap.servers": bootstrap_servers,
                "acks": "all",
                "enable.idempotence": True,
                "compression.type": "lz4",
                "retries": 5,
                "linger.ms": 10,
            }
        )

    def _on_delivery(self, err: Any, msg: Any) -> None:
        if err is not None:
            self._delivery_errors.append(str(err))
            self.logger.error("kafka_delivery_failed", extra={"error": str(err)})

    def publish_event(self, topic: str, event: EventEnvelope | dict[str, Any]) -> bool:
        """Validate `event` against the topic contract; route failures to DLQ."""
        raw_dict = event.model_dump(mode="json") if isinstance(event, EventEnvelope) else event
        try:
            envelope = validate_topic_event(topic, raw_dict)
        except Exception as exc:
            orig_id = str(raw_dict.get("event_id")) if isinstance(raw_dict, dict) else None
            dlq = DeadLetterEvent(
                original_event_id=orig_id,
                source_topic=topic,
                failure_reason=str(exc),
                raw_payload=raw_dict,
            )
            self.publish_dlq(dlq)
            return False

        payload_bytes = json.dumps(envelope.model_dump(mode="json")).encode("utf-8")
        self._producer.produce(
            topic=topic,
            key=envelope.entity_id.encode("utf-8"),
            value=payload_bytes,
            on_delivery=self._on_delivery,
        )
        self._producer.poll(0)
        return True

    def publish_dlq(self, dlq_event: DeadLetterEvent) -> None:
        """Publish a rejected message wrapper to the dead-letter topic."""
        key = dlq_event.original_event_id or "unknown"
        payload_bytes = json.dumps(dlq_event.model_dump(mode="json"), default=str).encode("utf-8")
        self._producer.produce(
            topic=self.dlq_topic,
            key=key.encode("utf-8"),
            value=payload_bytes,
            on_delivery=self._on_delivery,
        )
        self._producer.poll(0)

    def flush(self, timeout: float = 10.0) -> None:
        """Flush buffered messages and raise if any delivery callback reported an error."""
        remaining = self._producer.flush(timeout)
        if remaining > 0:
            raise TimeoutError(f"{remaining} Kafka message(s) failed to flush within {timeout}s")
        if self._delivery_errors:
            errors = list(self._delivery_errors)
            self._delivery_errors.clear()
            raise RuntimeError(f"Kafka delivery errors: {errors}")
