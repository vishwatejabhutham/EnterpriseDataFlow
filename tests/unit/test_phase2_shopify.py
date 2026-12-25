"""Phase 2 Step 2 tests: Shopify REST & GraphQL pagination, watermarks, and DLQ handling."""

from decimal import Decimal
from pathlib import Path
from unittest.mock import Mock

from ingestion.common.http_client import ResilientHttpClient
from ingestion.common.storage import RawLandingWriter
from ingestion.common.watermark import WatermarkStore
from ingestion.shopify.extractor import ShopifyBatchExtractor, parse_next_link


def _mock_auth(token: str = "shpca_test") -> Mock:
    auth = Mock()
    auth.get_access_token.return_value = token
    return auth


def _mock_resp(json_body: dict, headers: dict[str, str] | None = None) -> Mock:
    resp = Mock()
    resp.status_code = 200
    resp.headers = headers or {}
    resp.json.return_value = json_body
    return resp


def test_parse_next_link_extracts_rel_next() -> None:
    header = (
        '<https://shop.myshopify.com/admin/api/2025-10/products.json?page_info=prev>; '
        'rel="previous", '
        '<https://shop.myshopify.com/admin/api/2025-10/products.json?page_info=abc>; rel="next"'
    )
    assert (
        parse_next_link(header)
        == "https://shop.myshopify.com/admin/api/2025-10/products.json?page_info=abc"
    )
    assert parse_next_link(None) is None


def test_extract_products_paginates_via_link_header_and_updates_watermark(tmp_path: Path) -> None:
    http = Mock(spec=ResilientHttpClient)
    next_url = "https://data-engeneering.myshopify.com/admin/api/2025-10/products.json?page_info=p2"
    http.get.side_effect = [
        _mock_resp(
            {
                "products": [
                    {
                        "id": 101,
                        "title": "Prod A",
                        "product_type": "Audio",
                        "updated_at": "2026-12-25T08:00:00Z",
                        "variants": [{"price": "100.00", "inventory_quantity": 5}],
                    }
                ]
            },
            headers={"Link": f'<{next_url}>; rel="next"'},
        ),
        _mock_resp(
            {
                "products": [
                    {
                        "id": 102,
                        "title": "Prod B",
                        "product_type": "Wearables",
                        "updated_at": "2026-12-25T08:30:00Z",
                        "variants": [{"price": "250.00", "inventory_quantity": 10}],
                    }
                ]
            },
            headers={},
        ),
    ]

    wm = WatermarkStore(tmp_path / "watermarks.json")
    writer = RawLandingWriter(tmp_path / "raw")
    extractor = ShopifyBatchExtractor(
        store_domain="data-engeneering.myshopify.com",
        auth_client=_mock_auth(),
        http_client=http,
        watermark_store=wm,
        landing_writer=writer,
    )

    result = extractor.extract_products()
    assert result.record_count == 2
    assert result.pages_fetched == 2
    assert len(result.normalized_events) == 2
    assert len(result.dead_letters) == 0
    assert result.watermark_to == "2026-12-25T08:30:00+00:00"
    assert Path(result.manifest.data_file).is_file()

    # Second incremental run uses saved watermark minus overlap
    http.get.reset_mock()
    http.get.side_effect = [_mock_resp({"products": []})]
    extractor.extract_products(overlap_seconds=300)
    called_params = http.get.call_args.kwargs["params"]
    assert called_params["updated_at_min"] == "2026-12-25T08:25:00+00:00"


def test_extract_orders_paginates_graphql_and_isolates_invalid_records(tmp_path: Path) -> None:
    http = Mock(spec=ResilientHttpClient)
    http.post.side_effect = [
        _mock_resp(
            {
                "data": {
                    "orders": {
                        "edges": [
                            {
                                "node": {
                                    "id": "gid://shopify/Order/5001",
                                    "name": "#1001",
                                    "createdAt": "2026-12-25T07:00:00Z",
                                    "updatedAt": "2026-12-25T07:05:00Z",
                                    "cancelledAt": None,
                                    "displayFinancialStatus": "PAID",
                                    "displayFulfillmentStatus": "UNFULFILLED",
                                    "totalPriceSet": {
                                        "shopMoney": {"amount": "4999.00", "currencyCode": "INR"}
                                    },
                                    "lineItems": {
                                        "edges": [
                                            {
                                                "node": {
                                                    "id": "gid://shopify/LineItem/1",
                                                    "quantity": 2,
                                                    "title": "Headphones",
                                                    "product": {
                                                        "id": "gid://shopify/Product/880011"
                                                    },
                                                }
                                            }
                                        ]
                                    },
                                }
                            }
                        ],
                        "pageInfo": {"hasNextPage": True, "endCursor": "cursor-1"},
                    }
                }
            }
        ),
        _mock_resp(
            {
                "data": {
                    "orders": {
                        "edges": [
                            {
                                "node": {
                                    "id": "gid://shopify/Order/5002",
                                    "name": "#1002",
                                    "createdAt": "2026-12-25T07:10:00Z",
                                    "updatedAt": "2026-12-25T07:15:00Z",
                                    "totalPriceSet": {
                                        "shopMoney": {"amount": "-5.00", "currencyCode": "INR"}
                                    },
                                    "lineItems": {"edges": []},
                                }
                            }
                        ],
                        "pageInfo": {"hasNextPage": False, "endCursor": None},
                    }
                }
            }
        ),
    ]

    extractor = ShopifyBatchExtractor(
        store_domain="data-engeneering.myshopify.com",
        auth_client=_mock_auth(),
        http_client=http,
        watermark_store=WatermarkStore(tmp_path / "watermarks.json"),
        landing_writer=RawLandingWriter(tmp_path / "raw"),
    )

    result = extractor.extract_orders()
    assert result.record_count == 2
    assert result.pages_fetched == 2
    assert len(result.normalized_events) == 1
    assert result.normalized_events[0].entity_id == "5001"
    assert Decimal(str(result.normalized_events[0].payload["total_amount"])) == Decimal("4999.00")
    assert result.normalized_events[0].payload["item_count"] == 2
    assert len(result.dead_letters) == 1
    assert result.dead_letters[0].source_topic == "commerce.orders"
