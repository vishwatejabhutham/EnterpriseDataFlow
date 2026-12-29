"""Kafka topic specifications and idempotent topic provisioning via AdminClient."""

from __future__ import annotations

import argparse
import os
import sys
from dataclasses import dataclass

from confluent_kafka.admin import AdminClient, NewTopic
from dotenv import load_dotenv

from ingestion.common.logging import get_logger

DAY_MS = 24 * 60 * 60 * 1000


@dataclass(frozen=True)
class TopicSpec:
    name: str
    partitions: int
    replication_factor: int = 1
    retention_ms: int = 7 * DAY_MS
    compression_type: str = "lz4"
    cleanup_policy: str = "delete"
    description: str = ""

    def to_new_topic(self) -> NewTopic:
        return NewTopic(
            topic=self.name,
            num_partitions=self.partitions,
            replication_factor=self.replication_factor,
            config={
                "retention.ms": str(self.retention_ms),
                "compression.type": self.compression_type,
                "cleanup.policy": self.cleanup_policy,
            },
        )


DEFAULT_TOPIC_SPECS: tuple[TopicSpec, ...] = (
    TopicSpec(
        name="commerce.orders",
        partitions=3,
        retention_ms=7 * DAY_MS,
        description="Normalized Shopify order lifecycle events keyed by order_id.",
    ),
    TopicSpec(
        name="payments.events",
        partitions=3,
        retention_ms=30 * DAY_MS,
        description="Normalized Stripe payment and refund events keyed by payment_id.",
    ),
    TopicSpec(
        name="commerce.products",
        partitions=2,
        retention_ms=30 * DAY_MS,
        description="Normalized Shopify product/inventory updates keyed by product_id.",
    ),
    TopicSpec(
        name="web.events",
        partitions=6,
        retention_ms=3 * DAY_MS,
        description="GA4 and storefront browse/search events keyed by session_id.",
    ),
    TopicSpec(
        name="cart.events",
        partitions=3,
        retention_ms=7 * DAY_MS,
        description="Cart add/remove/checkout events keyed by cart_id.",
    ),
    TopicSpec(
        name="dead-letter.events",
        partitions=1,
        retention_ms=30 * DAY_MS,
        description="Invalid or unprocessable events with failure metadata.",
    ),
)


def ensure_topics(
    bootstrap_servers: str,
    specs: tuple[TopicSpec, ...] = DEFAULT_TOPIC_SPECS,
    *,
    admin_client: AdminClient | None = None,
) -> dict[str, str]:
    """Create any missing Kafka topics idempotently; returns `{topic: status}`."""
    logger = get_logger(__name__)
    client = admin_client or AdminClient({"bootstrap.servers": bootstrap_servers})
    existing = set(client.list_topics(timeout=10).topics.keys())

    results: dict[str, str] = {}
    to_create: list[NewTopic] = []
    for spec in specs:
        if spec.name in existing:
            results[spec.name] = "exists"
        else:
            to_create.append(spec.to_new_topic())

    if to_create:
        futures = client.create_topics(to_create)
        for topic_name, future in futures.items():
            try:
                future.result()
                results[topic_name] = "created"
                logger.info("kafka_topic_created", extra={"topic": topic_name})
            except Exception as exc:
                if "TOPIC_ALREADY_EXISTS" in str(exc):
                    results[topic_name] = "exists"
                else:
                    raise

    return results


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="List or provision Kafka topics.")
    parser.add_argument("--dry-run", action="store_true", help="Print configured topic specs.")
    args = parser.parse_args(argv)

    load_dotenv(override=False)
    bootstrap = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")

    if args.dry_run:
        for spec in DEFAULT_TOPIC_SPECS:
            print(
                f"{spec.name:20s} partitions={spec.partitions} "
                f"retention_days={spec.retention_ms // DAY_MS} compression={spec.compression_type}"
            )
        return 0

    statuses = ensure_topics(bootstrap)
    for topic, status in sorted(statuses.items()):
        print(f"[{status}] {topic}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
