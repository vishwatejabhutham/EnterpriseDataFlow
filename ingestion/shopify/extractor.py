"""Shopify batch extractor supporting REST Link pagination and GraphQL cursor pagination."""

from __future__ import annotations

import argparse
import os
import re
import sys
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

from dotenv import load_dotenv

from contracts.envelope import EventEnvelope
from contracts.events import DeadLetterEvent
from contracts.mappers import map_shopify_order_to_envelope, map_shopify_product_to_envelope
from ingestion.common.http_client import ResilientHttpClient
from ingestion.common.logging import get_logger
from ingestion.common.storage import BatchManifest, RawLandingWriter
from ingestion.common.watermark import WatermarkStore
from ingestion.shopify.auth import ShopifyAuthClient

NEXT_LINK_RE = re.compile(r'<([^>]+)>;\s*rel="next"')

ORDERS_GRAPHQL_QUERY = """
query ExtractOrders($first: Int!, $after: String, $query: String) {
  orders(first: $first, after: $after, query: $query, sortKey: UPDATED_AT) {
    edges {
      node {
        id
        name
        createdAt
        updatedAt
        cancelledAt
        displayFinancialStatus
        displayFulfillmentStatus
        totalPriceSet {
          shopMoney {
            amount
            currencyCode
          }
        }
        lineItems(first: 50) {
          edges {
            node {
              id
              quantity
              title
              product {
                id
              }
            }
          }
        }
      }
    }
    pageInfo {
      hasNextPage
      endCursor
    }
  }
}
"""


@dataclass(frozen=True)
class ExtractionResult:
    source: str
    entity: str
    batch_id: str
    record_count: int
    pages_fetched: int
    manifest: BatchManifest
    watermark_from: str | None
    watermark_to: str
    normalized_events: list[EventEnvelope]
    dead_letters: list[DeadLetterEvent]


def parse_next_link(link_header: str | None) -> str | None:
    """Extract the `rel=\"next\"` URL from a Shopify REST `Link` response header."""
    if not link_header:
        return None
    match = NEXT_LINK_RE.search(link_header)
    return match.group(1) if match else None


def _gid_to_id(gid: str | None) -> str:
    if not gid:
        return ""
    return gid.rsplit("/", 1)[-1]


def graphql_order_to_rest_shape(node: dict[str, Any]) -> dict[str, Any]:
    """Convert a Shopify GraphQL Order node into the shape expected by `map_shopify_order`."""
    shop_money = (node.get("totalPriceSet") or {}).get("shopMoney") or {}
    line_edges = (node.get("lineItems") or {}).get("edges") or []
    line_items = [
        {
            "id": _gid_to_id(edge["node"].get("id")),
            "product_id": _gid_to_id((edge["node"].get("product") or {}).get("id")),
            "title": edge["node"].get("title"),
            "quantity": edge["node"].get("quantity", 1),
        }
        for edge in line_edges
    ]
    return {
        "id": _gid_to_id(node.get("id")),
        "name": node.get("name"),
        "created_at": node.get("createdAt"),
        "updated_at": node.get("updatedAt"),
        "cancelled_at": node.get("cancelledAt"),
        "financial_status": (node.get("displayFinancialStatus") or "pending").lower(),
        "fulfillment_status": (
            node.get("displayFulfillmentStatus").lower()
            if node.get("displayFulfillmentStatus")
            else None
        ),
        "currency": shop_money.get("currencyCode") or "USD",
        "total_price": shop_money.get("amount") or "0.00",
        "line_items": line_items,
    }


def _max_iso_timestamp(values: list[str | None], fallback: datetime) -> str:
    parsed: list[datetime] = []
    for raw in values:
        if not raw:
            continue
        dt = datetime.fromisoformat(raw.replace("Z", "+00:00"))
        parsed.append(dt.astimezone(UTC) if dt.tzinfo else dt.replace(tzinfo=UTC))
    return (max(parsed) if parsed else fallback).astimezone(UTC).isoformat()


class ShopifyBatchExtractor:
    """Extracts Shopify products (REST) and orders (GraphQL) incrementally."""

    def __init__(
        self,
        *,
        store_domain: str,
        auth_client: ShopifyAuthClient,
        api_version: str = "2025-10",
        http_client: ResilientHttpClient | None = None,
        watermark_store: WatermarkStore | None = None,
        landing_writer: RawLandingWriter | None = None,
        store_currency: str = "INR",
    ) -> None:
        self.store_domain = store_domain.strip()
        self.auth_client = auth_client
        self.api_version = api_version.strip()
        self.http_client = http_client or ResilientHttpClient()
        self.watermark_store = watermark_store or WatermarkStore()
        self.landing_writer = landing_writer or RawLandingWriter()
        self.store_currency = store_currency
        self.logger = get_logger(__name__)

    @classmethod
    def from_env(
        cls,
        *,
        watermark_store: WatermarkStore | None = None,
        landing_writer: RawLandingWriter | None = None,
    ) -> ShopifyBatchExtractor:
        domain = os.environ["SHOPIFY_STORE_DOMAIN"].strip()
        version = os.environ.get("SHOPIFY_API_VERSION", "2025-10").strip()
        auth = ShopifyAuthClient(
            store_domain=domain,
            client_id=os.environ.get("SHOPIFY_CLIENT_ID"),
            client_secret=os.environ.get("SHOPIFY_CLIENT_SECRET"),
            access_token=os.environ.get("SHOPIFY_ACCESS_TOKEN"),
        )
        return cls(
            store_domain=domain,
            auth_client=auth,
            api_version=version,
            watermark_store=watermark_store,
            landing_writer=landing_writer,
        )

    def _headers(self) -> dict[str, str]:
        return {
            "X-Shopify-Access-Token": self.auth_client.get_access_token(),
            "Accept": "application/json",
        }

    def extract_products(
        self,
        *,
        full_refresh: bool = False,
        overlap_seconds: int = 300,
        limit: int = 250,
    ) -> ExtractionResult:
        """Extract products via REST Link-header pagination and update watermark."""
        extracted_at = datetime.now(UTC)
        batch_id = extracted_at.strftime("%Y%m%dT%H%M%SZ")

        since_dt = (
            None
            if full_refresh
            else self.watermark_store.get_effective_since(
                "shopify", "products", overlap_seconds=overlap_seconds
            )
        )
        wm_from = since_dt.isoformat() if since_dt else None

        url: str | None = f"https://{self.store_domain}/admin/api/{self.api_version}/products.json"
        params: dict[str, Any] | None = {"limit": limit, "order": "updated_at asc"}
        if wm_from:
            params["updated_at_min"] = wm_from

        all_records: list[dict[str, Any]] = []
        pages = 0
        while url:
            resp = self.http_client.get(url, headers=self._headers(), params=params)
            pages += 1
            batch = resp.json().get("products", [])
            all_records.extend(batch)
            url = parse_next_link(resp.headers.get("Link"))
            params = None  # Subsequent page URLs already encode page_info & limit.

        normalized: list[EventEnvelope] = []
        dead_letters: list[DeadLetterEvent] = []
        for rec in all_records:
            try:
                normalized.append(
                    map_shopify_product_to_envelope(rec, currency=self.store_currency)
                )
            except Exception as exc:
                dead_letters.append(
                    DeadLetterEvent(
                        original_event_id=str(rec.get("id")) if rec.get("id") else None,
                        source_topic="commerce.products",
                        failure_reason=str(exc),
                        raw_payload=rec,
                    )
                )

        wm_to = _max_iso_timestamp([r.get("updated_at") for r in all_records], extracted_at)
        manifest = self.landing_writer.write_batch(
            source="shopify",
            entity="products",
            records=all_records,
            batch_id=batch_id,
            extracted_at=extracted_at,
            watermark_from=wm_from,
            watermark_to=wm_to,
        )
        self.watermark_store.update("shopify", "products", wm_to, batch_id, len(all_records))
        self.logger.info(
            "shopify_products_extracted",
            extra={
                "source": "shopify",
                "entity": "products",
                "batch_id": batch_id,
                "record_count": len(all_records),
                "pages": pages,
                "dead_letters": len(dead_letters),
            },
        )
        return ExtractionResult(
            source="shopify",
            entity="products",
            batch_id=batch_id,
            record_count=len(all_records),
            pages_fetched=pages,
            manifest=manifest,
            watermark_from=wm_from,
            watermark_to=wm_to,
            normalized_events=normalized,
            dead_letters=dead_letters,
        )

    def extract_orders(
        self,
        *,
        full_refresh: bool = False,
        overlap_seconds: int = 300,
        page_size: int = 50,
    ) -> ExtractionResult:
        """Extract orders via Shopify GraphQL Admin API cursor pagination."""
        extracted_at = datetime.now(UTC)
        batch_id = extracted_at.strftime("%Y%m%dT%H%M%SZ")

        since_dt = (
            None
            if full_refresh
            else self.watermark_store.get_effective_since(
                "shopify", "orders", overlap_seconds=overlap_seconds
            )
        )
        wm_from = since_dt.isoformat() if since_dt else None
        search_query = f"updated_at:>='{wm_from}'" if wm_from else None

        url = f"https://{self.store_domain}/admin/api/{self.api_version}/graphql.json"
        cursor: str | None = None
        all_records: list[dict[str, Any]] = []
        pages = 0

        while True:
            resp = self.http_client.post(
                url,
                headers={**self._headers(), "Content-Type": "application/json"},
                json_body={
                    "query": ORDERS_GRAPHQL_QUERY,
                    "variables": {
                        "first": page_size,
                        "after": cursor,
                        "query": search_query,
                    },
                },
            )
            pages += 1
            body = resp.json()
            if body.get("errors"):
                raise RuntimeError(f"Shopify GraphQL errors: {body['errors']}")

            orders_conn = (body.get("data") or {}).get("orders") or {}
            edges = orders_conn.get("edges") or []
            for edge in edges:
                all_records.append(edge["node"])

            page_info = orders_conn.get("pageInfo") or {}
            if not page_info.get("hasNextPage"):
                break
            cursor = page_info.get("endCursor")

        normalized: list[EventEnvelope] = []
        dead_letters: list[DeadLetterEvent] = []
        for node in all_records:
            try:
                rest_shape = graphql_order_to_rest_shape(node)
                normalized.append(map_shopify_order_to_envelope(rest_shape))
            except Exception as exc:
                dead_letters.append(
                    DeadLetterEvent(
                        original_event_id=str(node.get("id")) if node.get("id") else None,
                        source_topic="commerce.orders",
                        failure_reason=str(exc),
                        raw_payload=node,
                    )
                )

        wm_to = _max_iso_timestamp([r.get("updatedAt") for r in all_records], extracted_at)
        manifest = self.landing_writer.write_batch(
            source="shopify",
            entity="orders",
            records=all_records,
            batch_id=batch_id,
            extracted_at=extracted_at,
            watermark_from=wm_from,
            watermark_to=wm_to,
        )
        self.watermark_store.update("shopify", "orders", wm_to, batch_id, len(all_records))
        self.logger.info(
            "shopify_orders_extracted",
            extra={
                "source": "shopify",
                "entity": "orders",
                "batch_id": batch_id,
                "record_count": len(all_records),
                "pages": pages,
                "dead_letters": len(dead_letters),
            },
        )
        return ExtractionResult(
            source="shopify",
            entity="orders",
            batch_id=batch_id,
            record_count=len(all_records),
            pages_fetched=pages,
            manifest=manifest,
            watermark_from=wm_from,
            watermark_to=wm_to,
            normalized_events=normalized,
            dead_letters=dead_letters,
        )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run Shopify batch extraction.")
    parser.add_argument(
        "--entity",
        choices=("all", "products", "orders"),
        default="all",
        help="Which Shopify entity to extract (default: all).",
    )
    parser.add_argument(
        "--full-refresh",
        action="store_true",
        help="Ignore existing watermarks and extract full history.",
    )
    args = parser.parse_args(argv)

    load_dotenv(override=True)
    extractor = ShopifyBatchExtractor.from_env()

    if args.entity in ("all", "products"):
        res = extractor.extract_products(full_refresh=args.full_refresh)
        print(
            f"[shopify.products] rows={res.record_count} pages={res.pages_fetched} "
            f"file={res.manifest.data_file}"
        )
    if args.entity in ("all", "orders"):
        res = extractor.extract_orders(full_refresh=args.full_refresh)
        print(
            f"[shopify.orders] rows={res.record_count} pages={res.pages_fetched} "
            f"file={res.manifest.data_file}"
        )
    return 0


if __name__ == "__main__":
    sys.exit(main())
