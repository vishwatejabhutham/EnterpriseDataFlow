"""Unified batch runner extracting Shopify & Stripe, staging normalized events, reconciling."""

from __future__ import annotations

import argparse
import json
import sys
from datetime import UTC, datetime
from pathlib import Path

from dotenv import load_dotenv

from contracts.envelope import EventEnvelope
from contracts.events import DeadLetterEvent
from ingestion.batch.reconcile import ReconciliationReport, build_reconciliation_report
from ingestion.common.logging import get_logger
from ingestion.common.storage import RawLandingWriter
from ingestion.common.watermark import WatermarkStore
from ingestion.shopify.extractor import ExtractionResult, ShopifyBatchExtractor
from ingestion.stripe.extractor import StripeBatchExtractor

ENTITY_TOPIC_MAP: dict[tuple[str, str], str] = {
    ("shopify", "products"): "commerce.products",
    ("shopify", "orders"): "commerce.orders",
    ("stripe", "payment_intents"): "payments.events",
    ("stripe", "refunds"): "payments.events",
}


def _write_jsonl(path: Path, models: list[EventEnvelope] | list[DeadLetterEvent]) -> None:
    if not models:
        return
    path.parent.mkdir(parents=True, exist_ok=True)
    lines = [json.dumps(m.model_dump(mode="json")) for m in models]
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def run_batch_ingestion(
    *,
    shopify_extractor: ShopifyBatchExtractor,
    stripe_extractor: StripeBatchExtractor,
    base_data_dir: Path | str = Path("data"),
    full_refresh: bool = False,
) -> tuple[list[ExtractionResult], ReconciliationReport, Path]:
    """Execute Shopify + Stripe extraction, write normalized/DLQ files, and reconcile."""
    logger = get_logger(__name__)
    run_ts = datetime.now(UTC)
    run_id = run_ts.strftime("%Y%m%dT%H%M%SZ")
    partition_date = run_ts.strftime("%Y-%m-%d")
    data_dir = Path(base_data_dir)

    results: list[ExtractionResult] = [
        shopify_extractor.extract_products(full_refresh=full_refresh),
        shopify_extractor.extract_orders(full_refresh=full_refresh),
        stripe_extractor.extract_entity("payment_intents", full_refresh=full_refresh),
        stripe_extractor.extract_entity("refunds", full_refresh=full_refresh),
        stripe_extractor.extract_entity("customers", full_refresh=full_refresh),
    ]

    all_dlq: list[DeadLetterEvent] = []
    for res in results:
        topic = ENTITY_TOPIC_MAP.get((res.source, res.entity))
        if topic and res.normalized_events:
            norm_path = (
                data_dir
                / "normalized"
                / f"topic={topic}"
                / f"dt={partition_date}"
                / f"batch_{res.batch_id}.jsonl"
            )
            _write_jsonl(norm_path, res.normalized_events)
        all_dlq.extend(res.dead_letters)

    if all_dlq:
        dlq_path = data_dir / "dlq" / f"dt={partition_date}" / f"batch_{run_id}.jsonl"
        _write_jsonl(dlq_path, all_dlq)

    report, report_path = build_reconciliation_report(
        run_id=run_id,
        results=results,
        report_dir=data_dir / "reports",
    )
    logger.info(
        "batch_ingestion_completed",
        extra={"run_id": run_id, "passed": report.passed, "report_path": str(report_path)},
    )
    return results, report, report_path


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run Shopify + Stripe batch ingestion.")
    parser.add_argument(
        "--full-refresh",
        action="store_true",
        help="Ignore saved watermarks and extract full history.",
    )
    parser.add_argument(
        "--data-dir",
        default="data",
        help="Base directory for raw, normalized, state, and report files.",
    )
    args = parser.parse_args(argv)

    load_dotenv(override=True)
    data_dir = Path(args.data_dir)
    wm = WatermarkStore(data_dir / "state" / "watermarks.json")
    writer = RawLandingWriter(data_dir / "raw")

    shopify = ShopifyBatchExtractor.from_env(watermark_store=wm, landing_writer=writer)
    stripe = StripeBatchExtractor.from_env(watermark_store=wm, landing_writer=writer)

    _, report, report_path = run_batch_ingestion(
        shopify_extractor=shopify,
        stripe_extractor=stripe,
        base_data_dir=data_dir,
        full_refresh=args.full_refresh,
    )

    for item in report.items:
        print(
            f"[{item.status}] {item.source}.{item.entity}: "
            f"raw={item.raw_file_lines} normalized={item.normalized_count} "
            f"dlq={item.dead_letter_count} totals={item.currency_totals}"
        )
    print(f"Reconciliation report: {report_path} (passed={report.passed})")
    return 0 if report.passed else 1


if __name__ == "__main__":
    sys.exit(main())
