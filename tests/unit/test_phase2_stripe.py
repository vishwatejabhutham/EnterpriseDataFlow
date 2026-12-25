"""Phase 2 Step 3 tests: Stripe cursor pagination, incremental watermarks, DLQ handling."""

from decimal import Decimal
from pathlib import Path
from unittest.mock import Mock

from ingestion.common.http_client import ResilientHttpClient
from ingestion.common.storage import RawLandingWriter
from ingestion.common.watermark import WatermarkStore
from ingestion.stripe.extractor import StripeBatchExtractor


def _mock_resp(body: dict) -> Mock:
    resp = Mock()
    resp.status_code = 200
    resp.headers = {}
    resp.json.return_value = body
    return resp


def test_stripe_payment_intents_cursor_pagination_and_watermark(tmp_path: Path) -> None:
    http = Mock(spec=ResilientHttpClient)
    http.get.side_effect = [
        _mock_resp(
            {
                "data": [
                    {
                        "id": "pi_1",
                        "object": "payment_intent",
                        "amount": 499900,
                        "currency": "inr",
                        "status": "succeeded",
                        "created": 1798185000,
                        "payment_method_types": ["card"],
                        "metadata": {"order_id": "5001"},
                    }
                ],
                "has_more": True,
            }
        ),
        _mock_resp(
            {
                "data": [
                    {
                        "id": "pi_2",
                        "object": "payment_intent",
                        "amount": 15000,
                        "currency": "inr",
                        "status": "requires_payment_method",
                        "created": 1798185600,
                        "payment_method_types": ["card"],
                        "last_payment_error": {"message": "Insufficient funds"},
                    }
                ],
                "has_more": False,
            }
        ),
    ]

    wm = WatermarkStore(tmp_path / "watermarks.json")
    writer = RawLandingWriter(tmp_path / "raw")
    extractor = StripeBatchExtractor(
        api_key="sk_test_example",
        http_client=http,
        watermark_store=wm,
        landing_writer=writer,
    )

    result = extractor.extract_entity("payment_intents")
    assert result.record_count == 2
    assert result.pages_fetched == 2
    assert len(result.normalized_events) == 2
    assert result.normalized_events[0].event_type == "PAYMENT_SUCCEEDED"
    assert Decimal(str(result.normalized_events[0].payload["amount"])) == Decimal("4999.00")
    assert result.normalized_events[1].event_type == "PAYMENT_FAILED"
    assert http.get.call_args_list[1].kwargs["params"]["starting_after"] == "pi_1"

    # Incremental second run sends created[gte] = max_created - 300s
    http.get.reset_mock()
    http.get.side_effect = [_mock_resp({"data": [], "has_more": False})]
    extractor.extract_entity("payment_intents", overlap_seconds=300)
    assert http.get.call_args.kwargs["params"]["created[gte]"] == 1798185600 - 300


def test_stripe_refunds_isolates_invalid_records_to_dlq(tmp_path: Path) -> None:
    http = Mock(spec=ResilientHttpClient)
    http.get.return_value = _mock_resp(
        {
            "data": [
                {
                    "id": "re_ok",
                    "amount": 1000,
                    "currency": "usd",
                    "status": "succeeded",
                    "created": 1798185000,
                    "payment_intent": "pi_1",
                },
                {
                    "id": "re_bad",
                    "amount": -500,
                    "currency": "usd",
                    "status": "succeeded",
                    "created": 1798185005,
                },
            ],
            "has_more": False,
        }
    )

    extractor = StripeBatchExtractor(
        api_key="sk_test_example",
        http_client=http,
        watermark_store=WatermarkStore(tmp_path / "watermarks.json"),
        landing_writer=RawLandingWriter(tmp_path / "raw"),
    )
    result = extractor.extract_entity("refunds")
    assert result.record_count == 2
    assert len(result.normalized_events) == 1
    assert len(result.dead_letters) == 1
    assert result.dead_letters[0].original_event_id == "re_bad"
