"""Stripe batch extractor supporting `starting_after` cursor pagination and watermarks."""

from __future__ import annotations

import argparse
import os
import sys
from datetime import UTC, datetime
from typing import Any

from dotenv import load_dotenv

from contracts.envelope import EventEnvelope
from contracts.events import DeadLetterEvent
from contracts.mappers import (
    map_stripe_payment_intent_to_envelope,
    map_stripe_refund_to_envelope,
)
from ingestion.common.http_client import ResilientHttpClient
from ingestion.common.logging import get_logger
from ingestion.common.storage import RawLandingWriter
from ingestion.common.watermark import WatermarkStore
from ingestion.shopify.extractor import ExtractionResult

STRIPE_API_BASE = "https://api.stripe.com/v1"
SUPPORTED_STRIPE_ENTITIES = ("payment_intents", "refunds", "charges", "customers")


class StripeBatchExtractor:
    """Extracts Stripe resources incrementally via `created[gte]` and cursor pagination."""

    def __init__(
        self,
        *,
        api_key: str,
        api_base: str = STRIPE_API_BASE,
        http_client: ResilientHttpClient | None = None,
        watermark_store: WatermarkStore | None = None,
        landing_writer: RawLandingWriter | None = None,
    ) -> None:
        self.api_key = api_key.strip()
        if not self.api_key:
            raise ValueError("STRIPE_API_KEY must not be empty.")
        self.api_base = api_base.rstrip("/")
        self.http_client = http_client or ResilientHttpClient()
        self.watermark_store = watermark_store or WatermarkStore()
        self.landing_writer = landing_writer or RawLandingWriter()
        self.logger = get_logger(__name__)

    @classmethod
    def from_env(
        cls,
        *,
        watermark_store: WatermarkStore | None = None,
        landing_writer: RawLandingWriter | None = None,
    ) -> StripeBatchExtractor:
        return cls(
            api_key=os.environ["STRIPE_API_KEY"],
            watermark_store=watermark_store,
            landing_writer=landing_writer,
        )

    def _headers(self) -> dict[str, str]:
        return {
            "Authorization": f"Bearer {self.api_key}",
            "Accept": "application/json",
        }

    def extract_entity(
        self,
        entity: str,
        *,
        full_refresh: bool = False,
        overlap_seconds: int = 300,
        limit: int = 100,
    ) -> ExtractionResult:
        """Extract a Stripe list resource with `starting_after` cursor pagination."""
        if entity not in SUPPORTED_STRIPE_ENTITIES:
            raise ValueError(
                f"Unsupported Stripe entity '{entity}'. "
                f"Expected one of {SUPPORTED_STRIPE_ENTITIES}"
            )

        extracted_at = datetime.now(UTC)
        batch_id = extracted_at.strftime("%Y%m%dT%H%M%SZ")

        since_dt = (
            None
            if full_refresh
            else self.watermark_store.get_effective_since(
                "stripe", entity, overlap_seconds=overlap_seconds
            )
        )
        wm_from = since_dt.isoformat() if since_dt else None

        url = f"{self.api_base}/{entity}"
        all_records: list[dict[str, Any]] = []
        starting_after: str | None = None
        pages = 0

        while True:
            params: dict[str, Any] = {"limit": limit}
            if since_dt is not None:
                params["created[gte]"] = int(since_dt.timestamp())
            if starting_after:
                params["starting_after"] = starting_after

            resp = self.http_client.get(url, headers=self._headers(), params=params)
            pages += 1
            body = resp.json()
            batch = body.get("data") or []
            all_records.extend(batch)

            if not body.get("has_more") or not batch:
                break
            starting_after = batch[-1]["id"]

        normalized, dead_letters = self._normalize_records(entity, all_records)
        max_created = max(
            (
                datetime.fromtimestamp(int(r["created"]), tz=UTC)
                for r in all_records
                if r.get("created") is not None
            ),
            default=extracted_at,
        )
        wm_to = max_created.astimezone(UTC).isoformat()

        manifest = self.landing_writer.write_batch(
            source="stripe",
            entity=entity,
            records=all_records,
            batch_id=batch_id,
            extracted_at=extracted_at,
            watermark_from=wm_from,
            watermark_to=wm_to,
        )
        self.watermark_store.update("stripe", entity, wm_to, batch_id, len(all_records))
        self.logger.info(
            "stripe_entity_extracted",
            extra={
                "source": "stripe",
                "entity": entity,
                "batch_id": batch_id,
                "record_count": len(all_records),
                "pages": pages,
                "dead_letters": len(dead_letters),
            },
        )
        return ExtractionResult(
            source="stripe",
            entity=entity,
            batch_id=batch_id,
            record_count=len(all_records),
            pages_fetched=pages,
            manifest=manifest,
            watermark_from=wm_from,
            watermark_to=wm_to,
            normalized_events=normalized,
            dead_letters=dead_letters,
        )

    @staticmethod
    def _normalize_records(
        entity: str, records: list[dict[str, Any]]
    ) -> tuple[list[EventEnvelope], list[DeadLetterEvent]]:
        normalized: list[EventEnvelope] = []
        dead_letters: list[DeadLetterEvent] = []
        if entity not in ("payment_intents", "refunds"):
            return normalized, dead_letters

        mapper = (
            map_stripe_payment_intent_to_envelope
            if entity == "payment_intents"
            else map_stripe_refund_to_envelope
        )
        for rec in records:
            try:
                normalized.append(mapper(rec))
            except Exception as exc:
                dead_letters.append(
                    DeadLetterEvent(
                        original_event_id=str(rec.get("id")) if rec.get("id") else None,
                        source_topic="payments.events",
                        failure_reason=str(exc),
                        raw_payload=rec,
                    )
                )
        return normalized, dead_letters


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run Stripe batch extraction.")
    parser.add_argument(
        "--entity",
        choices=("all", *SUPPORTED_STRIPE_ENTITIES),
        default="all",
        help="Which Stripe entity to extract (default: all).",
    )
    parser.add_argument(
        "--full-refresh",
        action="store_true",
        help="Ignore existing watermarks and extract full history.",
    )
    args = parser.parse_args(argv)

    load_dotenv(override=True)
    extractor = StripeBatchExtractor.from_env()
    targets = (
        ("payment_intents", "refunds", "customers")
        if args.entity == "all"
        else (args.entity,)
    )

    for entity in targets:
        res = extractor.extract_entity(entity, full_refresh=args.full_refresh)
        print(
            f"[stripe.{entity}] rows={res.record_count} pages={res.pages_fetched} "
            f"file={res.manifest.data_file}"
        )
    return 0


if __name__ == "__main__":
    sys.exit(main())
