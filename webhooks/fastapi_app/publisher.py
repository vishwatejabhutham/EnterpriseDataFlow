"""Webhook event publisher protocol, local spool fallback, and idempotency store."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Protocol

from contracts.events import DeadLetterEvent
from kafka.producers.event_producer import ContractKafkaProducer


class EventPublisher(Protocol):
    """Abstract sink for validated webhook events and dead-letter diagnostics."""

    def publish(self, topic: str, key: str, value: dict[str, Any]) -> None: ...

    def publish_dlq(self, dlq_event: DeadLetterEvent) -> None: ...


class KafkaEventPublisher:
    """Publishes validated webhook events and DLQ diagnostics directly to Kafka."""

    def __init__(
        self,
        bootstrap_servers: str = "localhost:9092",
        *,
        dlq_topic: str = "dead-letter.events",
        producer: ContractKafkaProducer | None = None,
    ) -> None:
        self._producer = producer or ContractKafkaProducer(
            bootstrap_servers=bootstrap_servers,
            dlq_topic=dlq_topic,
        )

    def publish(self, topic: str, key: str, value: dict[str, Any]) -> None:
        self._producer.publish_event(topic, value)
        self._producer.flush()

    def publish_dlq(self, dlq_event: DeadLetterEvent) -> None:
        self._producer.publish_dlq(dlq_event)
        self._producer.flush()


class JsonlSpoolPublisher:
    """Durable local JSONL spool publisher used when Kafka is offline or in local dev."""

    def __init__(self, base_dir: Path | str = Path("data/webhooks")) -> None:
        self.base_dir = Path(base_dir)

    def publish(self, topic: str, key: str, value: dict[str, Any]) -> None:
        partition_date = datetime.now(UTC).strftime("%Y-%m-%d")
        out_path = (
            self.base_dir / "spool" / f"topic={topic}" / f"dt={partition_date}" / "events.jsonl"
        )
        out_path.parent.mkdir(parents=True, exist_ok=True)
        record = {"key": key, "event": value}
        with out_path.open("a", encoding="utf-8") as fh:
            fh.write(json.dumps(record, default=str) + "\n")

    def publish_dlq(self, dlq_event: DeadLetterEvent) -> None:
        partition_date = datetime.now(UTC).strftime("%Y-%m-%d")
        out_path = self.base_dir / "dlq" / f"dt={partition_date}" / "events.jsonl"
        out_path.parent.mkdir(parents=True, exist_ok=True)
        with out_path.open("a", encoding="utf-8") as fh:
            fh.write(json.dumps(dlq_event.model_dump(mode="json"), default=str) + "\n")


class WebhookIdempotencyStore:
    """Tracks processed webhook delivery/event IDs to prevent duplicate publishing."""

    def __init__(self, state_file: Path | str | None = Path("data/state/webhook_ids.txt")) -> None:
        self.state_file = Path(state_file) if state_file else None
        self._seen: set[str] = set()
        if self.state_file and self.state_file.is_file():
            lines = self.state_file.read_text(encoding="utf-8").splitlines()
            self._seen.update(line.strip() for line in lines if line.strip())

    def contains(self, event_id: str) -> bool:
        return event_id in self._seen

    def mark_seen(self, event_id: str) -> bool:
        """Record `event_id`; returns True if newly seen, False if already processed."""
        if event_id in self._seen:
            return False
        self._seen.add(event_id)
        if self.state_file:
            self.state_file.parent.mkdir(parents=True, exist_ok=True)
            with self.state_file.open("a", encoding="utf-8") as fh:
                fh.write(f"{event_id}\n")
        return True
