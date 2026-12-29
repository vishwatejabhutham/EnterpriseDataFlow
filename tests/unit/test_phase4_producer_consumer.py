"""Phase 4 Step 2 tests: contract-validated Kafka producer & consumer with DLQ."""

import json
from pathlib import Path
from unittest.mock import Mock

import pytest

from kafka.consumers.event_consumer import ContractKafkaConsumer
from kafka.producers.event_producer import ContractKafkaProducer

SAMPLES_DIR = Path(__file__).resolve().parents[2] / "contracts" / "sample_payloads"


def test_producer_publishes_valid_event_keyed_by_entity_id() -> None:
    raw_producer = Mock()
    raw_producer.flush.return_value = 0
    producer = ContractKafkaProducer(producer=raw_producer)

    valid_event = json.loads((SAMPLES_DIR / "storefront_web_event.json").read_text())
    ok = producer.publish_event("web.events", valid_event)
    producer.flush()

    assert ok is True
    raw_producer.produce.assert_called_once()
    kwargs = raw_producer.produce.call_args.kwargs
    assert kwargs["topic"] == "web.events"
    assert kwargs["key"] == b"sess-sf-99"


def test_producer_routes_invalid_event_to_dlq() -> None:
    raw_producer = Mock()
    raw_producer.flush.return_value = 0
    producer = ContractKafkaProducer(producer=raw_producer)

    bad_event = {
        "event_id": "evt-bad-order",
        "event_type": "ORDER_CREATED",
        "event_timestamp": "2026-12-29T10:00:00Z",
        "source": "shopify",
        "entity_id": "order-99",
        "payload": {
            "order_id": "order-99",
            "customer_id": "cust-1",
            "order_status": "paid",
            "currency": "INR",
            "total_amount": -100,
        },
    }
    ok = producer.publish_event("commerce.orders", bad_event)
    producer.flush()

    assert ok is False
    kwargs = raw_producer.produce.call_args.kwargs
    assert kwargs["topic"] == "dead-letter.events"
    assert kwargs["key"] == b"evt-bad-order"


def _make_kafka_msg(topic: str, value: bytes, offset: int = 0) -> Mock:
    msg = Mock()
    msg.error.return_value = None
    msg.topic.return_value = topic
    msg.partition.return_value = 0
    msg.offset.return_value = offset
    msg.value.return_value = value
    return msg


def test_consumer_commits_valid_message_and_routes_poison_pill_to_dlq() -> None:
    raw_consumer = Mock()
    dlq_producer = Mock(spec=ContractKafkaProducer)
    consumer = ContractKafkaConsumer(consumer=raw_consumer, dlq_producer=dlq_producer)

    valid_bytes = (SAMPLES_DIR / "storefront_web_event.json").read_bytes()
    bad_bytes = b"{not-valid-json"

    received = []
    out1 = consumer.process_message(
        _make_kafka_msg("web.events", valid_bytes, offset=1),
        lambda topic, env: received.append((topic, env.event_id)),
    )
    out2 = consumer.process_message(
        _make_kafka_msg("web.events", bad_bytes, offset=2),
        lambda topic, env: received.append((topic, env.event_id)),
    )

    assert out1 == "processed"
    assert out2 == "dlq"
    assert received == [("web.events", "evt-sf-web-1001")]
    dlq_producer.publish_dlq.assert_called_once()
    dlq_producer.flush.assert_called_once()
    assert raw_consumer.commit.call_count == 2


def test_consumer_does_not_commit_offset_if_handler_fails() -> None:
    raw_consumer = Mock()
    consumer = ContractKafkaConsumer(consumer=raw_consumer)
    valid_bytes = (SAMPLES_DIR / "storefront_web_event.json").read_bytes()

    def _boom(_topic, _env) -> None:
        raise RuntimeError("downstream unavailable")

    with pytest.raises(RuntimeError, match="downstream unavailable"):
        consumer.process_message(_make_kafka_msg("web.events", valid_bytes), _boom)

    raw_consumer.commit.assert_not_called()
