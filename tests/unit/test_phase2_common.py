"""Phase 2 Step 1 tests: HTTP client retries, structured logging, watermarks, raw landing."""

import hashlib
import json
import logging
from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import Mock

import pytest
import requests

from ingestion.common.http_client import ResilientHttpClient
from ingestion.common.logging import JsonFormatter
from ingestion.common.storage import RawLandingWriter
from ingestion.common.watermark import WatermarkStore


def test_json_formatter_outputs_valid_json_with_extra_fields() -> None:
    formatter = JsonFormatter()
    record = logging.LogRecord(
        name="ingestion.test",
        level=logging.INFO,
        pathname=__file__,
        lineno=10,
        msg="batch_completed",
        args=(),
        exc_info=None,
    )
    record.source = "shopify"
    record.record_count = 25

    parsed = json.loads(formatter.format(record))
    assert parsed["level"] == "INFO"
    assert parsed["message"] == "batch_completed"
    assert parsed["source"] == "shopify"
    assert parsed["record_count"] == 25
    assert "timestamp" in parsed


def _make_response(status_code: int, headers: dict[str, str] | None = None) -> Mock:
    resp = Mock(spec=requests.Response)
    resp.status_code = status_code
    resp.headers = headers or {}
    if status_code >= 400:
        err = requests.HTTPError(f"HTTP {status_code}", response=resp)
        resp.raise_for_status.side_effect = err
    else:
        resp.raise_for_status.return_value = None
    return resp


def test_http_client_retries_429_with_retry_after_and_succeeds() -> None:
    sleeps: list[float] = []
    client = ResilientHttpClient(max_retries=2, backoff_base_seconds=1.0, sleep_fn=sleeps.append)
    client.session.request = Mock(
        side_effect=[
            _make_response(429, {"Retry-After": "2.5"}),
            _make_response(200),
        ]
    )

    resp = client.get("https://example.test/items")
    assert resp.status_code == 200
    assert sleeps == [2.5]


def test_http_client_retries_503_then_raises_when_exhausted() -> None:
    sleeps: list[float] = []
    client = ResilientHttpClient(max_retries=2, backoff_base_seconds=0.5, sleep_fn=sleeps.append)
    client.session.request = Mock(side_effect=[_make_response(503)] * 3)

    with pytest.raises(requests.HTTPError):
        client.get("https://example.test/items")

    assert len(sleeps) == 2
    assert sleeps[0] >= 0.5
    assert sleeps[1] >= 1.0


def test_http_client_does_not_retry_404_and_respects_shopify_bucket() -> None:
    sleeps: list[float] = []
    client = ResilientHttpClient(max_retries=3, sleep_fn=sleeps.append)
    client.session.request = Mock(
        return_value=_make_response(200, {"X-Shopify-Shop-Api-Call-Limit": "36/40"})
    )
    resp = client.get("https://example.test/shopify")
    assert resp.status_code == 200
    assert sleeps == [0.5]

    client.session.request = Mock(return_value=_make_response(404))
    with pytest.raises(requests.HTTPError):
        client.get("https://example.test/missing")
    assert client.session.request.call_count == 1


def test_watermark_store_persists_and_applies_overlap_window(tmp_path: Path) -> None:
    store = WatermarkStore(tmp_path / "watermarks.json")
    assert store.get("shopify", "orders") is None
    assert store.get_effective_since("shopify", "orders") is None

    wm_time = datetime(2026, 12, 25, 8, 0, 0, tzinfo=UTC)
    saved = store.update("shopify", "orders", wm_time, batch_id="b-001", record_count=42)
    assert saved.record_count == 42

    since = store.get_effective_since("shopify", "orders", overlap_seconds=300)
    assert since == datetime(2026, 12, 25, 7, 55, 0, tzinfo=UTC)


def test_raw_landing_writer_creates_partitioned_jsonl_and_manifest(tmp_path: Path) -> None:
    writer = RawLandingWriter(tmp_path / "raw")
    ts = datetime(2026, 12, 25, 9, 0, 0, tzinfo=UTC)
    records = [{"id": 1, "total": "100.00"}, {"id": 2, "total": "250.50"}]

    manifest = writer.write_batch(
        source="shopify",
        entity="orders",
        records=records,
        batch_id="20261225T090000Z",
        extracted_at=ts,
        watermark_from="2026-12-25T00:00:00+00:00",
        watermark_to="2026-12-25T09:00:00+00:00",
    )

    data_file = Path(manifest.data_file)
    assert data_file.is_file()
    assert "source=shopify/entity=orders/dt=2026-12-25" in str(data_file)

    raw_text = data_file.read_text(encoding="utf-8")
    assert manifest.record_count == 2
    assert manifest.sha256 == hashlib.sha256(raw_text.encode("utf-8")).hexdigest()
    parsed_lines = [json.loads(line) for line in raw_text.splitlines()]
    assert parsed_lines == records

    manifest_file = data_file.with_name("batch_20261225T090000Z.manifest.json")
    assert manifest_file.is_file()
