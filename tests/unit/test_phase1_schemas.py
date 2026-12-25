"""Phase 1 Step 2 tests: verify exported JSON Schemas match Pydantic contracts."""

import json
from pathlib import Path

from contracts.export_schemas import export_all_schemas

SCHEMA_DIR = Path(__file__).resolve().parents[2] / "kafka" / "schemas"


def test_exported_json_schemas_exist_and_are_valid(tmp_path: Path) -> None:
    generated = export_all_schemas(tmp_path)
    names = {p.name for p in generated}
    expected = {
        "event-envelope.v1.json",
        "commerce.orders.v1.json",
        "payments.events.v1.json",
        "commerce.products.v1.json",
        "web.events.v1.json",
        "cart.events.v1.json",
        "dead-letter.events.v1.json",
    }
    assert names == expected

    for path in generated:
        parsed = json.loads(path.read_text(encoding="utf-8"))
        assert "$id" in parsed
        assert "properties" in parsed


def test_committed_kafka_schemas_match_exporter_output(tmp_path: Path) -> None:
    export_all_schemas(tmp_path)
    for expected_file in tmp_path.glob("*.json"):
        committed_file = SCHEMA_DIR / expected_file.name
        assert committed_file.is_file(), f"Missing exported schema: {committed_file}"
        assert committed_file.read_text(encoding="utf-8") == expected_file.read_text(
            encoding="utf-8"
        ), f"Schema drift detected in {committed_file.name}; re-run contracts/export_schemas.py"


def test_order_schema_embeds_order_payload_fields() -> None:
    order_schema = json.loads(
        (SCHEMA_DIR / "commerce.orders.v1.json").read_text(encoding="utf-8")
    )
    payload_props = order_schema["properties"]["payload"]["properties"]
    for field in ("order_id", "customer_id", "order_status", "currency", "total_amount"):
        assert field in payload_props
