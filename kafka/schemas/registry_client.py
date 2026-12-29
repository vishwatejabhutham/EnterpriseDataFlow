"""Confluent Schema Registry client for JSON Schema registration & compatibility."""

from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path
from typing import Any

import requests
from dotenv import load_dotenv

from ingestion.common.logging import get_logger

DEFAULT_SCHEMA_DIR = Path(__file__).resolve().parent

TOPIC_SCHEMA_FILES: dict[str, str] = {
    "commerce.orders-value": "commerce.orders.v1.json",
    "payments.events-value": "payments.events.v1.json",
    "commerce.products-value": "commerce.products.v1.json",
    "web.events-value": "web.events.v1.json",
    "cart.events-value": "cart.events.v1.json",
    "dead-letter.events-value": "dead-letter.events.v1.json",
}


class SchemaRegistryClient:
    """Thin REST client for Confluent Schema Registry (JSON Schema)."""

    def __init__(
        self,
        base_url: str = "http://localhost:8081",
        timeout_seconds: int = 10,
        session: requests.Session | None = None,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.timeout_seconds = timeout_seconds
        self.session = session or requests.Session()
        self.logger = get_logger(__name__)

    def set_compatibility(self, subject: str, level: str = "BACKWARD") -> dict[str, Any]:
        resp = self.session.put(
            f"{self.base_url}/config/{subject}",
            json={"compatibility": level},
            timeout=self.timeout_seconds,
        )
        resp.raise_for_status()
        return resp.json()

    def register_json_schema(self, subject: str, schema: dict[str, Any]) -> int:
        payload = {"schemaType": "JSON", "schema": json.dumps(schema)}
        resp = self.session.post(
            f"{self.base_url}/subjects/{subject}/versions",
            headers={"Content-Type": "application/vnd.schemaregistry.v1+json"},
            json=payload,
            timeout=self.timeout_seconds,
        )
        resp.raise_for_status()
        schema_id = int(resp.json()["id"])
        self.logger.info(
            "schema_registered",
            extra={"subject": subject, "schema_id": schema_id},
        )
        return schema_id

    def check_compatibility(
        self, subject: str, schema: dict[str, Any], version: str = "latest"
    ) -> bool:
        payload = {"schemaType": "JSON", "schema": json.dumps(schema)}
        resp = self.session.post(
            f"{self.base_url}/compatibility/subjects/{subject}/versions/{version}",
            headers={"Content-Type": "application/vnd.schemaregistry.v1+json"},
            json=payload,
            timeout=self.timeout_seconds,
        )
        if resp.status_code == 404:
            # First version for a brand-new subject is trivially compatible.
            return True
        resp.raise_for_status()
        return bool(resp.json().get("is_compatible", False))

    def register_all_topic_schemas(
        self,
        schema_dir: Path = DEFAULT_SCHEMA_DIR,
        compatibility: str = "BACKWARD",
    ) -> dict[str, int]:
        """Set compatibility and register all versioned topic JSON schemas."""
        registered: dict[str, int] = {}
        for subject, filename in TOPIC_SCHEMA_FILES.items():
            schema = json.loads((schema_dir / filename).read_text(encoding="utf-8"))
            self.set_compatibility(subject, compatibility)
            registered[subject] = self.register_json_schema(subject, schema)
        return registered


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Register or check Kafka topic JSON Schemas.")
    parser.add_argument(
        "--check-only",
        action="store_true",
        help="Check compatibility against Schema Registry without registering.",
    )
    args = parser.parse_args(argv)

    load_dotenv(override=False)
    url = os.environ.get("KAFKA_SCHEMA_REGISTRY_URL", "http://localhost:8081")
    client = SchemaRegistryClient(base_url=url)

    if args.check_only:
        all_ok = True
        for subject, filename in TOPIC_SCHEMA_FILES.items():
            schema = json.loads((DEFAULT_SCHEMA_DIR / filename).read_text(encoding="utf-8"))
            ok = client.check_compatibility(subject, schema)
            print(f"[{'COMPATIBLE' if ok else 'INCOMPATIBLE'}] {subject}")
            if not ok:
                all_ok = False
        return 0 if all_ok else 1

    ids = client.register_all_topic_schemas()
    for subject, schema_id in sorted(ids.items()):
        print(f"[registered] {subject} -> schema_id={schema_id}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
