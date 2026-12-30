"""Controllable storefront clickstream & cart funnel simulator."""

from __future__ import annotations

import argparse
import os
import random
import sys
import time
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from dotenv import load_dotenv

from contracts.events import DeadLetterEvent, validate_topic_event
from ingestion.common.logging import get_logger
from streaming.clickstream.catalog import load_catalog_from_raw
from streaming.clickstream.generator import StorefrontJourneyGenerator
from webhooks.fastapi_app.publisher import (
    EventPublisher,
    JsonlSpoolPublisher,
    KafkaEventPublisher,
)


@dataclass(frozen=True)
class SimulationStats:
    sessions_generated: int
    web_events: int
    cart_events: int
    duplicates_injected: int
    invalid_injected: int
    duration_seconds: float


def _emit_or_dlq(
    publisher: EventPublisher,
    topic: str,
    key: str,
    raw_event: dict[str, Any],
) -> bool:
    try:
        envelope = validate_topic_event(topic, raw_event)
    except Exception as exc:
        publisher.publish_dlq(
            DeadLetterEvent(
                original_event_id=str(raw_event.get("event_id"))
                if raw_event.get("event_id")
                else None,
                source_topic=topic,
                failure_reason=str(exc),
                raw_payload=raw_event,
            )
        )
        return False

    publisher.publish(topic, key, envelope.model_dump(mode="json"))
    return True


def run_simulation(
    *,
    sessions: int = 10,
    events_per_sec: float = 0.0,
    duplicate_rate: float = 0.0,
    invalid_rate: float = 0.0,
    seed: int | None = None,
    publisher: EventPublisher | None = None,
    raw_dir: Path | str = Path("data/raw"),
    sleep_fn: Callable[[float], None] = time.sleep,
) -> SimulationStats:
    """Simulate storefront user sessions and stream events to Kafka or local spool."""
    logger = get_logger(__name__)
    pub = publisher or JsonlSpoolPublisher()
    rng = random.Random(seed)
    catalog = load_catalog_from_raw(raw_dir)
    generator = StorefrontJourneyGenerator(catalog=catalog, seed=seed)

    started = time.monotonic()
    web_count = 0
    cart_count = 0
    dup_count = 0
    inv_count = 0
    emitted_history: list[tuple[str, str, dict[str, Any]]] = []
    interval = (1.0 / events_per_sec) if events_per_sec > 0 else 0.0

    for _ in range(sessions):
        journey = generator.generate_session()
        for topic, envelope in journey:
            raw = envelope.model_dump(mode="json")
            if _emit_or_dlq(pub, topic, envelope.entity_id, raw):
                emitted_history.append((topic, envelope.entity_id, raw))
                if topic == "web.events":
                    web_count += 1
                else:
                    cart_count += 1

            if interval > 0:
                sleep_fn(interval)

            # Controlled duplicate delivery injection for idempotency demos
            if duplicate_rate > 0 and emitted_history and rng.random() < duplicate_rate:
                dup_topic, dup_key, dup_raw = rng.choice(emitted_history)
                _emit_or_dlq(pub, dup_topic, dup_key, dup_raw)
                dup_count += 1

            # Controlled invalid/poison-pill injection for DLQ demos
            if invalid_rate > 0 and rng.random() < invalid_rate:
                bad_event = {
                    "event_id": f"evt-invalid-{rng.randint(10000, 99999)}",
                    "event_type": "CART_ITEM_ADDED",
                    "event_timestamp": raw["event_timestamp"],
                    "source": "storefront",
                    "schema_version": "1.0",
                    "entity_id": "cart-invalid",
                    "payload": {
                        "cart_id": "cart-invalid",
                        "session_id": "sess-invalid",
                        "quantity": 0,
                        "currency": "XX",
                        "unit_price": -10,
                    },
                }
                _emit_or_dlq(pub, "cart.events", "cart-invalid", bad_event)
                inv_count += 1

    elapsed = round(time.monotonic() - started, 3)
    stats = SimulationStats(
        sessions_generated=sessions,
        web_events=web_count,
        cart_events=cart_count,
        duplicates_injected=dup_count,
        invalid_injected=inv_count,
        duration_seconds=elapsed,
    )
    logger.info(
        "clickstream_simulation_completed",
        extra={
            "sessions": stats.sessions_generated,
            "web_events": stats.web_events,
            "cart_events": stats.cart_events,
            "duplicates_injected": stats.duplicates_injected,
            "invalid_injected": stats.invalid_injected,
            "duration_s": stats.duration_seconds,
        },
    )
    return stats


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run storefront clickstream event simulator.")
    parser.add_argument("--sessions", type=int, default=10, help="Number of user sessions.")
    parser.add_argument("--events-per-sec", type=float, default=0.0, help="Rate limit (0=max).")
    parser.add_argument("--duplicate-rate", type=float, default=0.0, help="Probability [0..1].")
    parser.add_argument("--invalid-rate", type=float, default=0.0, help="Probability [0..1].")
    parser.add_argument("--seed", type=int, default=None, help="Optional RNG seed.")
    parser.add_argument("--sink", choices=("kafka", "spool"), default="kafka")
    args = parser.parse_args(argv)

    load_dotenv(override=False)
    if args.sink == "kafka":
        publisher: EventPublisher = KafkaEventPublisher(
            bootstrap_servers=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
            dlq_topic=os.environ.get("KAFKA_TOPIC_DLQ", "dead-letter.events"),
        )
    else:
        publisher = JsonlSpoolPublisher()

    stats = run_simulation(
        sessions=args.sessions,
        events_per_sec=args.events_per_sec,
        duplicate_rate=args.duplicate_rate,
        invalid_rate=args.invalid_rate,
        seed=args.seed,
        publisher=publisher,
    )
    print(
        f"[simulator:{args.sink}] sessions={stats.sessions_generated} "
        f"web={stats.web_events} cart={stats.cart_events} "
        f"duplicates={stats.duplicates_injected} invalid_dlq={stats.invalid_injected} "
        f"duration={stats.duration_seconds}s"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
