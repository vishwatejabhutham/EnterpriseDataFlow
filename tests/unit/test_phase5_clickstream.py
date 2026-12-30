"""Phase 5 Step 1 tests: storefront catalog loading and clickstream funnel generator."""

import json
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path

from streaming.clickstream.catalog import DEFAULT_CATALOG, load_catalog_from_raw
from streaming.clickstream.generator import SessionOutcome, StorefrontJourneyGenerator


def test_load_catalog_reads_shopify_raw_jsonl_and_falls_back(tmp_path: Path) -> None:
    assert load_catalog_from_raw(tmp_path) == list(DEFAULT_CATALOG)

    batch_dir = tmp_path / "source=shopify" / "entity=products" / "dt=2026-12-29"
    batch_dir.mkdir(parents=True)
    (batch_dir / "batch_001.jsonl").write_text(
        json.dumps(
            {
                "id": 999001,
                "title": "Test Watch",
                "product_type": "Accessories",
                "variants": [{"price": "1999.50"}],
            }
        )
        + "\n",
        encoding="utf-8",
    )

    loaded = load_catalog_from_raw(tmp_path)
    assert len(loaded) == 1
    assert loaded[0].product_id == "999001"
    assert loaded[0].price == Decimal("1999.50")


def test_generate_session_outcomes_and_chronology() -> None:
    gen = StorefrontJourneyGenerator(seed=42)
    start = datetime(2026, 12, 29, 9, 0, 0, tzinfo=UTC)

    browse = gen.generate_session(outcome=SessionOutcome.BROWSE_ONLY, start_time=start)
    assert [topic for topic, _ in browse] == ["web.events", "web.events", "web.events"]
    assert [env.event_type for _, env in browse] == [
        "PAGE_VIEWED",
        "SEARCH_PERFORMED",
        "PRODUCT_VIEWED",
    ]

    abandoned = gen.generate_session(outcome=SessionOutcome.CART_ABANDONED, start_time=start)
    assert any(env.event_type == "CART_ITEM_ADDED" for _, env in abandoned)
    assert all(env.event_type != "CHECKOUT_STARTED" for _, env in abandoned)

    checkout = gen.generate_session(outcome=SessionOutcome.CHECKOUT_STARTED, start_time=start)
    assert checkout[-1][0] == "cart.events"
    assert checkout[-1][1].event_type == "CHECKOUT_STARTED"

    timestamps = [env.event_timestamp for _, env in checkout]
    assert timestamps == sorted(timestamps)
    session_ids = {env.payload["session_id"] for _, env in checkout}
    assert len(session_ids) == 1


def test_generator_is_reproducible_with_same_seed() -> None:
    start = datetime(2026, 12, 29, 9, 0, 0, tzinfo=UTC)
    s1 = StorefrontJourneyGenerator(seed=123).generate_session(
        outcome=SessionOutcome.CHECKOUT_STARTED, start_time=start
    )
    s2 = StorefrontJourneyGenerator(seed=123).generate_session(
        outcome=SessionOutcome.CHECKOUT_STARTED, start_time=start
    )
    assert [e.model_dump() for _, e in s1] == [e.model_dump() for _, e in s2]
