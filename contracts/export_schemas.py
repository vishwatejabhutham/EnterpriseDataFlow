"""Export versioned JSON Schemas from Pydantic contracts into `kafka/schemas/`."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from contracts.envelope import EventEnvelope
from contracts.events import TOPIC_CONTRACT_MAP, DeadLetterEvent

DEFAULT_SCHEMA_DIR = Path(__file__).resolve().parents[1] / "kafka" / "schemas"


def build_topic_envelope_schema(topic: str, payload_model: type) -> dict[str, Any]:
    """Build a standalone JSON Schema combining EventEnvelope with a topic's payload schema."""
    envelope_schema = EventEnvelope.model_json_schema()
    payload_schema = payload_model.model_json_schema()

    merged_defs: dict[str, Any] = {}
    for source_schema in (envelope_schema, payload_schema):
        if "$defs" in source_schema:
            merged_defs.update(source_schema["$defs"])

    payload_props = {k: v for k, v in payload_schema.items() if k != "$defs"}
    envelope_schema["properties"]["payload"] = payload_props
    envelope_schema["title"] = f"EnterpriseDataFlow.{topic}.v1"
    envelope_schema["$id"] = f"https://enterprisedataflow.local/schemas/{topic}.v1.json"
    if merged_defs:
        envelope_schema["$defs"] = merged_defs
    return envelope_schema


def export_all_schemas(output_dir: Path = DEFAULT_SCHEMA_DIR) -> list[Path]:
    """Generate JSON Schema files for all Kafka topics and the dead-letter envelope."""
    output_dir.mkdir(parents=True, exist_ok=True)
    written: list[Path] = []

    envelope_path = output_dir / "event-envelope.v1.json"
    envelope_schema = EventEnvelope.model_json_schema()
    envelope_schema["$id"] = "https://enterprisedataflow.local/schemas/event-envelope.v1.json"
    envelope_path.write_text(json.dumps(envelope_schema, indent=2) + "\n", encoding="utf-8")
    written.append(envelope_path)

    for topic, (_, payload_model) in TOPIC_CONTRACT_MAP.items():
        schema = build_topic_envelope_schema(topic, payload_model)
        out_path = output_dir / f"{topic}.v1.json"
        out_path.write_text(json.dumps(schema, indent=2) + "\n", encoding="utf-8")
        written.append(out_path)

    dlq_path = output_dir / "dead-letter.events.v1.json"
    dlq_schema = DeadLetterEvent.model_json_schema()
    dlq_schema["$id"] = "https://enterprisedataflow.local/schemas/dead-letter.events.v1.json"
    dlq_path.write_text(json.dumps(dlq_schema, indent=2) + "\n", encoding="utf-8")
    written.append(dlq_path)

    return written


if __name__ == "__main__":
    files = export_all_schemas()
    for path in files:
        print(f"Exported {path.relative_to(Path.cwd())}")
