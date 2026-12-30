"""Phase 5 live integration test: clickstream simulator -> live Kafka topics & DLQ."""

from __future__ import annotations

import socket
import uuid

import pytest

from kafka.consumers.event_consumer import ContractKafkaConsumer
from kafka.topics.config import ensure_topics
from streaming.event_simulator.run import run_simulation
from webhooks.fastapi_app.publisher import KafkaEventPublisher

BOOTSTRAP = "localhost:9092"


def _kafka_reachable() -> bool:
    try:
        with socket.create_connection(("127.0.0.1", 9092), timeout=1.0):
            return True
    except OSError:
        return False


@pytest.mark.skipif(not _kafka_reachable(), reason="Local Kafka broker not running on 9092")
def test_clickstream_simulator_streams_to_live_kafka() -> None:
    ensure_topics(BOOTSTRAP)
    pub = KafkaEventPublisher(bootstrap_servers=BOOTSTRAP)
    stats = run_simulation(
        sessions=4,
        duplicate_rate=0.25,
        invalid_rate=0.25,
        seed=99,
        publisher=pub,
    )
    assert stats.web_events >= 12
    assert stats.invalid_injected >= 1

    received_topics: set[str] = set()
    consumer = ContractKafkaConsumer(
        bootstrap_servers=BOOTSTRAP,
        group_id=f"test-clickstream-{uuid.uuid4().hex[:8]}",
        auto_offset_reset="earliest",
    )
    try:
        consumer.poll_batch(
            ["web.events", "cart.events"],
            lambda topic, _env: received_topics.add(topic),
            max_messages=100,
            poll_timeout=0.5,
            max_empty_polls=4,
        )
    finally:
        consumer.close()

    assert "web.events" in received_topics
