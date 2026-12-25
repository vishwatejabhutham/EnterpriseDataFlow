"""Batch reconciliation checks comparing extracted manifests against raw & normalized data."""

from __future__ import annotations

import hashlib
import json
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path

from ingestion.shopify.extractor import ExtractionResult

UNMAPPED_ENTITIES = frozenset({"customers"})


@dataclass(frozen=True)
class ReconciliationItem:
    source: str
    entity: str
    batch_id: str
    expected_records: int
    raw_file_lines: int
    normalized_count: int
    dead_letter_count: int
    checksum_valid: bool
    counts_valid: bool
    currency_totals: dict[str, str]
    status: str


@dataclass(frozen=True)
class ReconciliationReport:
    run_id: str
    generated_at: str
    passed: bool
    items: list[ReconciliationItem]


def _sum_currency_totals(result: ExtractionResult) -> dict[str, str]:
    totals: dict[str, Decimal] = {}
    for env in result.normalized_events:
        currency = env.payload.get("currency")
        amount = env.payload.get("total_amount") or env.payload.get("amount")
        if currency and amount is not None:
            totals[currency] = totals.get(currency, Decimal("0.00")) + Decimal(str(amount))
    return {k: str(v.quantize(Decimal("0.01"))) for k, v in sorted(totals.items())}


def reconcile_result(result: ExtractionResult) -> ReconciliationItem:
    """Verify raw file line count, SHA-256 checksum, and normalized + DLQ accounting."""
    data_path = Path(result.manifest.data_file)
    if data_path.is_file():
        content = data_path.read_text(encoding="utf-8")
        raw_lines = len(content.splitlines()) if content else 0
        actual_sha = hashlib.sha256(content.encode("utf-8")).hexdigest()
        checksum_valid = actual_sha == result.manifest.sha256
    else:
        raw_lines = -1
        checksum_valid = False

    if result.entity in UNMAPPED_ENTITIES:
        counts_valid = raw_lines == result.record_count == result.manifest.record_count
    else:
        counts_valid = (
            raw_lines == result.record_count == result.manifest.record_count
            and (len(result.normalized_events) + len(result.dead_letters)) == result.record_count
        )

    passed = checksum_valid and counts_valid
    return ReconciliationItem(
        source=result.source,
        entity=result.entity,
        batch_id=result.batch_id,
        expected_records=result.record_count,
        raw_file_lines=raw_lines,
        normalized_count=len(result.normalized_events),
        dead_letter_count=len(result.dead_letters),
        checksum_valid=checksum_valid,
        counts_valid=counts_valid,
        currency_totals=_sum_currency_totals(result),
        status="PASS" if passed else "FAIL",
    )


def build_reconciliation_report(
    run_id: str,
    results: list[ExtractionResult],
    report_dir: Path | str = Path("data/reports"),
) -> tuple[ReconciliationReport, Path]:
    """Reconcile all batch results and write a JSON reconciliation report."""
    items = [reconcile_result(r) for r in results]
    passed = all(item.status == "PASS" for item in items)
    report = ReconciliationReport(
        run_id=run_id,
        generated_at=datetime.now(UTC).isoformat(),
        passed=passed,
        items=items,
    )
    out_dir = Path(report_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    out_path = out_dir / f"reconcile_{run_id}.json"
    out_path.write_text(json.dumps(asdict(report), indent=2) + "\n", encoding="utf-8")
    return report, out_path
