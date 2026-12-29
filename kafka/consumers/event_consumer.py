"""Contract-validated Kafka consumer group reader with manual offset commits & DLQ."""

from __future__ import annotations

import json
from collections.abc import Callable
from typing import Any

from confluent_kafka import Consumer, KafkaError, KafkaException

from contracts.envelope import EventEnvelope
from contracts.events import DeadLetterEvent, validate_topic_event
from ingestion.common.logging import get_logger
from kafka.producers.event_producer import ContractKafkaProducer


class ContractKafkaConsumer:
    """Consumes Kafka messages, validates topic contracts, and commits offsets explicitly."""

    def __init__(
        self,
        bootstrap_servers: str = "localhost:9092",
        group_id: str = "edf-consumers",
        *,
        auto_offset_reset: str = "earliest",
        consumer: Consumer | None = None,
        dlq_producer: ContractKafkaProducer | None = None,
    ) -> None:
        self.logger = get_logger(__name__)
        self.dlq_producer = dlq_producer
        self._consumer = consumer or Consumer(
            {
                "bootstrap.servers": bootstrap_servers,
                "group.id": group_id,
                "auto.offset.reset": auto_offset_reset,
                "enable.auto.commit": False,
            }
        )

    def process_message(
        self,
        msg: Any,
        handler: Callable[[str, EventEnvelope], None],
    ) -> str:
        """Process one Kafka message; returns `'processed'`, `'dlq'`, or `'eof'`."""
        err = msg.error()
        if err is not None:
            if err.code() == KafkaError._PARTITION_EOF:
                return "eof"
            raise KafkaException(err)

        topic = msg.topic()
        raw_bytes = msg.value()
        raw_text = raw_bytes.decode("utf-8", errors="replace") if raw_bytes is not None else ""

        try:
            raw_payload = json.loads(raw_text)
            envelope = validate_topic_event(topic, raw_payload)
        except Exception as exc:
            self.logger.warning(
                "kafka_consumer_invalid_message",
                extra={"topic": topic, "partition": msg.partition(), "offset": msg.offset()},
            )
            if self.dlq_producer is not None:
                orig_id = None
                try:
                    parsed = json.loads(raw_text)
                    if isinstance(parsed, dict) and parsed.get("event_id"):
                        orig_id = str(parsed["event_id"])
                except Exception:
                    pass
                self.dlq_producer.publish_dlq(
                    DeadLetterEvent(
                        original_event_id=orig_id,
                        source_topic=topic,
                        failure_reason=str(exc),
                        raw_payload=raw_text,
                    )
                )
                self.dlq_producer.flush()
            self._consumer.commit(message=msg, asynchronous=False)
            return "dlq"

        handler(topic, envelope)
        self._consumer.commit(message=msg, asynchronous=False)
        return "processed"

    def poll_batch(
        self,
        topics: list[str],
        handler: Callable[[str, EventEnvelope], None],
        *,
        max_messages: int = 100,
        poll_timeout: float = 1.0,
        max_empty_polls: int = 3,
    ) -> dict[str, int]:
        """Subscribe and consume up to `max_messages`, returning outcome counts."""
        self._consumer.subscribe(topics)
        counts = {"processed": 0, "dlq": 0}
        empty_polls = 0

        while (counts["processed"] + counts["dlq"]) < max_messages:
            msg = self._consumer.poll(poll_timeout)
            if msg is None:
                empty_polls += 1
                if empty_polls >= max_empty_polls:
                    break
                continue
            empty_polls = 0
            outcome = self.process_message(msg, handler)
            if outcome in counts:
                counts[outcome] += 1

        return counts

    def close(self) -> None:
        self._consumer.close()
