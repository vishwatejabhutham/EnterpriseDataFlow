"""Phase 2 Step 4 tests: unified batch runner and reconciliation verification."""

import json
from pathlib import Path
from unittest.mock import Mock

from ingestion.batch.reconcile import reconcile_result
from ingestion.batch.runner import run_batch_ingestion
from ingestion.common.http_client import ResilientHttpClient
from ingestion.common.storage import RawLandingWriter
from ingestion.common.watermark import WatermarkStore
from ingestion.shopify.extractor import ShopifyBatchExtractor
from ingestion.stripe.extractor import StripeBatchExtractor


def _mock_resp(body: dict) -> Mock:
    resp = Mock()
    resp.status_code = 200
    resp.headers = {}
    resp.json.return_value = body
    return resp


def test_run_batch_ingestion_and_reconcile_end_to_end(tmp_path: Path) -> None:
    wm = WatermarkStore(tmp_path / "state" / "watermarks.json")
    writer = RawLandingWriter(tmp_path / "raw")

    shopify_http = Mock(spec=ResilientHttpClient)
    shopify_http.get.return_value = _mock_resp(
        {
            "products": [
                {
                    "id": 10,
                    "title": "Coffee Mug",
                    "product_type": "Home",
                    "updated_at": "2026-12-25T08:00:00Z",
                    "variants": [{"price": "499.00", "inventory_quantity": 20}],
                }
            ]
        }
    )
    shopify_http.post.return_value = _mock_resp(
        {
            "data": {
                "orders": {
                    "edges": [
                        {
                            "node": {
                                "id": "gid://shopify/Order/901",
                                "name": "#1009",
                                "createdAt": "2026-12-25T08:01:00Z",
                                "updatedAt": "2026-12-25T08:01:00Z",
                                "displayFinancialStatus": "PAID",
                                "totalPriceSet": {
                                    "shopMoney": {"amount": "499.00", "currencyCode": "INR"}
                                },
                                "lineItems": {"edges": []},
                            }
                        }
                    ],
                    "pageInfo": {"hasNextPage": False, "endCursor": None},
                }
            }
        }
    )
    auth = Mock()
    auth.get_access_token.return_value = "shpca_test"
    shopify = ShopifyBatchExtractor(
        store_domain="data-engeneering.myshopify.com",
        auth_client=auth,
        http_client=shopify_http,
        watermark_store=wm,
        landing_writer=writer,
    )

    stripe_http = Mock(spec=ResilientHttpClient)
    stripe_http.get.side_effect = [
        _mock_resp(
            {
                "data": [
                    {
                        "id": "pi_901",
                        "object": "payment_intent",
                        "amount": 49900,
                        "currency": "inr",
                        "status": "succeeded",
                        "created": 1798185660,
                        "payment_method_types": ["card"],
                    }
                ],
                "has_more": False,
            }
        ),
        _mock_resp({"data": [], "has_more": False}),
        _mock_resp({"data": [{"id": "cus_1", "created": 1798185600}], "has_more": False}),
    ]
    stripe = StripeBatchExtractor(
        api_key="sk_test_example",
        http_client=stripe_http,
        watermark_store=wm,
        landing_writer=writer,
    )

    results, report, report_path = run_batch_ingestion(
        shopify_extractor=shopify,
        stripe_extractor=stripe,
        base_data_dir=tmp_path,
        full_refresh=True,
    )

    assert len(results) == 5
    assert report.passed is True
    assert report_path.is_file()
    saved_report = json.loads(report_path.read_text(encoding="utf-8"))
    assert saved_report["passed"] is True

    by_entity = {(i.source, i.entity): i for i in report.items}
    assert by_entity[("shopify", "orders")].currency_totals == {"INR": "499.00"}
    assert by_entity[("stripe", "payment_intents")].currency_totals == {"INR": "499.00"}
    assert list((tmp_path / "normalized").rglob("*.jsonl"))


def test_reconcile_detects_tampered_raw_file(tmp_path: Path) -> None:
    wm = WatermarkStore(tmp_path / "watermarks.json")
    writer = RawLandingWriter(tmp_path / "raw")
    stripe_http = Mock(spec=ResilientHttpClient)
    stripe_http.get.return_value = _mock_resp(
        {
            "data": [{"id": "cus_1", "created": 1798185600}],
            "has_more": False,
        }
    )
    stripe = StripeBatchExtractor(
        api_key="sk_test_example",
        http_client=stripe_http,
        watermark_store=wm,
        landing_writer=writer,
    )
    res = stripe.extract_entity("customers")
    Path(res.manifest.data_file).write_text('{"tampered": true}\n', encoding="utf-8")

    item = reconcile_result(res)
    assert item.checksum_valid is False
    assert item.status == "FAIL"
