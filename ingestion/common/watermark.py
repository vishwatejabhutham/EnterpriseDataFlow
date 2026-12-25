"""Incremental extraction watermark tracking with overlap-window support."""

from __future__ import annotations

import json
from dataclasses import asdict, dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path


@dataclass(frozen=True)
class WatermarkEntry:
    source: str
    entity: str
    watermark: str
    batch_id: str
    record_count: int
    updated_at: str


class WatermarkStore:
    """Persists per-(source, entity) incremental watermarks as JSON."""

    def __init__(self, path: Path | str = Path("data/state/watermarks.json")) -> None:
        self.path = Path(path)

    def _load_all(self) -> dict[str, dict]:
        if not self.path.exists():
            return {}
        return json.loads(self.path.read_text(encoding="utf-8"))

    @staticmethod
    def _key(source: str, entity: str) -> str:
        return f"{source}.{entity}"

    def get(self, source: str, entity: str) -> WatermarkEntry | None:
        data = self._load_all()
        raw = data.get(self._key(source, entity))
        return WatermarkEntry(**raw) if raw else None

    def get_effective_since(
        self,
        source: str,
        entity: str,
        overlap_seconds: int = 300,
    ) -> datetime | None:
        """Return `(watermark - overlap_seconds)` in UTC for safe incremental extraction."""
        entry = self.get(source, entity)
        if not entry:
            return None
        parsed = datetime.fromisoformat(entry.watermark.replace("Z", "+00:00"))
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=UTC)
        return parsed.astimezone(UTC) - timedelta(seconds=max(0, overlap_seconds))

    def update(
        self,
        source: str,
        entity: str,
        watermark: datetime | str,
        batch_id: str,
        record_count: int,
    ) -> WatermarkEntry:
        """Persist updated watermark using an atomic temp-file swap."""
        if isinstance(watermark, datetime):
            wm_dt = (
                watermark.astimezone(UTC)
                if watermark.tzinfo
                else watermark.replace(tzinfo=UTC)
            )
            wm_str = wm_dt.isoformat()
        else:
            wm_str = watermark

        entry = WatermarkEntry(
            source=source,
            entity=entity,
            watermark=wm_str,
            batch_id=batch_id,
            record_count=record_count,
            updated_at=datetime.now(UTC).isoformat(),
        )
        data = self._load_all()
        data[self._key(source, entity)] = asdict(entry)

        self.path.parent.mkdir(parents=True, exist_ok=True)
        tmp_path = self.path.with_suffix(".tmp")
        tmp_path.write_text(json.dumps(data, indent=2) + "\n", encoding="utf-8")
        tmp_path.replace(self.path)
        return entry
