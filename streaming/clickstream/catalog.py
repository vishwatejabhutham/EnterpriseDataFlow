"""Loads storefront product catalog from extracted Shopify raw data or defaults."""

from __future__ import annotations

import json
from dataclasses import dataclass
from decimal import Decimal
from pathlib import Path


@dataclass(frozen=True)
class CatalogProduct:
    product_id: str
    title: str
    category: str
    price: Decimal
    currency: str = "INR"


DEFAULT_CATALOG: tuple[CatalogProduct, ...] = (
    CatalogProduct("880011", "Wireless Headphones", "Electronics", Decimal("4999.00"), "INR"),
    CatalogProduct("880012", "Mechanical Keyboard", "Electronics", Decimal("3499.00"), "INR"),
    CatalogProduct("880013", "Running Shoes", "Footwear", Decimal("2799.00"), "INR"),
    CatalogProduct("880014", "Ceramic Coffee Mug", "Home", Decimal("499.00"), "INR"),
    CatalogProduct("880015", "Backpack 28L", "Accessories", Decimal("1899.00"), "INR"),
)


def load_catalog_from_raw(
    raw_dir: Path | str = Path("data/raw"),
    *,
    currency: str = "INR",
) -> list[CatalogProduct]:
    """Load distinct products from the latest Shopify raw batch, or fall back to defaults."""
    product_files = sorted(
        (Path(raw_dir) / "source=shopify" / "entity=products").rglob("batch_*.jsonl")
    )
    if not product_files:
        return list(DEFAULT_CATALOG)

    latest_file = product_files[-1]
    products: dict[str, CatalogProduct] = {}
    for line in latest_file.read_text(encoding="utf-8").splitlines():
        if not line.strip():
            continue
        raw = json.loads(line)
        pid = str(raw["id"])
        variants = raw.get("variants") or []
        price_raw = variants[0].get("price", "0.00") if variants else "0.00"
        products[pid] = CatalogProduct(
            product_id=pid,
            title=str(raw.get("title") or f"Product {pid}"),
            category=str(raw.get("product_type") or "Uncategorized"),
            price=Decimal(str(price_raw)).quantize(Decimal("0.01")),
            currency=currency,
        )

    return list(products.values()) if products else list(DEFAULT_CATALOG)
