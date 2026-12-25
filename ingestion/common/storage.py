"""Partitioned raw landing storage for extracted API batches (JSONL + manifest)."""

from __future__ import annotations

import hashlib
import json
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any


@dataclass(frozen=True)
class BatchManifest:
    batch_id: str
    source: str
    entity: str
    extracted_at: str
    partition_date: str
    record_count: int
    data_file: str
    sha256: str
    watermark_from: str | None = None
    watermark_to: str | None = None


class RawLandingWriter:
    """Writes extracted records to `source=<src>/entity=<ent>/dt=YYYY-MM-DD/`."""

    def __init__(self, base_dir: Path | str = Path("data/raw")) -> None:
        self.base_dir = Path(base_dir)

    def write_batch(
        self,
        *,
        source: str,
        entity: str,
        records: list[dict[str, Any]],
        batch_id: str,
        extracted_at: datetime | None = None,
        watermark_from: str | None = None,
        watermark_to: str | None = None,
    ) -> BatchManifest:
        ts = (extracted_at or datetime.now(UTC)).astimezone(UTC)
        partition_date = ts.strftime("%Y-%m-%d")
        partition_dir = (
            self.base_dir / f"source={source}" / f"entity={entity}" / f"dt={partition_date}"
        )
        partition_dir.mkdir(parents=True, exist_ok=True)

        data_path = partition_dir / f"batch_{batch_id}.jsonl"
        lines = [json.dumps(rec, default=str) for rec in records]
        content = ("\n".join(lines) + "\n") if lines else ""
        data_path.write_text(content, encoding="utf-8")

        digest = hashlib.sha256(content.encode("utf-8")).hexdigest()
        manifest = BatchManifest(
            batch_id=batch_id,
            source=source,
            entity=entity,
            extracted_at=ts.isoformat(),
            partition_date=partition_date,
            record_count=len(records),
            data_file=str(data_path),
            sha256=digest,
            watermark_from=watermark_from,
            watermark_to=watermark_to,
        )
        manifest_path = partition_dir / f"batch_{batch_id}.manifest.json"
        manifest_path.write_text(json.dumps(asdict(manifest), indent=2) + "\n", encoding="utf-8")
        return manifest
