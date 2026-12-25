"""Common internal event envelope contract shared across Kafka topics."""

from datetime import UTC, datetime
from enum import StrEnum
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, field_validator


class EventSource(StrEnum):
    """Supported upstream data sources."""

    SHOPIFY = "shopify"
    STRIPE = "stripe"
    GA4 = "ga4"
    STOREFRONT = "storefront"


class EventEnvelope(BaseModel):
    """Normalized event envelope (Section 5.1) wrapping source-specific payloads.

    Raw source payloads are preserved for Bronze, while normalized attributes
    enable consistent routing, partitioning, and deduplication across Kafka and Spark.
    """

    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)

    event_id: str = Field(..., min_length=1, max_length=128)
    event_type: str = Field(..., min_length=1, max_length=64, pattern=r"^[A-Z0-9_]+$")
    event_timestamp: datetime
    source: EventSource
    schema_version: str = Field(default="1.0", pattern=r"^\d+\.\d+$")
    entity_id: str = Field(..., min_length=1, max_length=128)
    payload: dict[str, Any]

    @field_validator("event_timestamp")
    @classmethod
    def ensure_timezone_aware_utc(cls, value: datetime) -> datetime:
        """Require timezone-aware timestamps and normalize them to UTC."""
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("event_timestamp must include timezone information (e.g. 'Z')")
        return value.astimezone(UTC)
