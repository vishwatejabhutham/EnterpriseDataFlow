"""CLI helper to send signed test webhooks to the local FastAPI receiver."""

from __future__ import annotations

import argparse
import os
import sys
import time
import uuid
from pathlib import Path

import requests
from dotenv import load_dotenv

from webhooks.fastapi_app.security import compute_shopify_hmac, compute_stripe_signature

SAMPLES_DIR = Path(__file__).resolve().parents[2] / "contracts" / "sample_payloads"


def send_signed_shopify_webhook(
    *,
    base_url: str,
    secret: str,
    payload_bytes: bytes,
    topic: str = "orders/create",
    webhook_id: str | None = None,
) -> requests.Response:
    sig = compute_shopify_hmac(payload_bytes, secret)
    headers = {
        "Content-Type": "application/json",
        "X-Shopify-Topic": topic,
        "X-Shopify-Hmac-Sha256": sig,
        "X-Shopify-Webhook-Id": webhook_id or f"test-wh-{uuid.uuid4().hex[:12]}",
    }
    return requests.post(
        f"{base_url.rstrip('/')}/webhooks/shopify",
        data=payload_bytes,
        headers=headers,
        timeout=10,
    )


def send_signed_stripe_webhook(
    *,
    base_url: str,
    secret: str,
    payload_bytes: bytes,
    timestamp: int | None = None,
) -> requests.Response:
    ts = int(time.time()) if timestamp is None else timestamp
    v1 = compute_stripe_signature(payload_bytes, ts, secret)
    headers = {
        "Content-Type": "application/json",
        "Stripe-Signature": f"t={ts},v1={v1}",
    }
    return requests.post(
        f"{base_url.rstrip('/')}/webhooks/stripe",
        data=payload_bytes,
        headers=headers,
        timeout=10,
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Send a signed test webhook to FastAPI.")
    parser.add_argument("--provider", choices=("shopify", "stripe"), required=True)
    parser.add_argument("--base-url", default="http://127.0.0.1:8000")
    parser.add_argument("--topic", default="orders/create", help="Shopify X-Shopify-Topic header.")
    parser.add_argument("--payload-file", default=None, help="Optional path to JSON payload.")
    args = parser.parse_args(argv)

    load_dotenv(override=True)
    if args.provider == "shopify":
        secret = (
            os.environ.get("SHOPIFY_WEBHOOK_SECRET")
            or os.environ.get("SHOPIFY_CLIENT_SECRET")
            or ""
        ).strip()
        payload_path = Path(args.payload_file or SAMPLES_DIR / "shopify_order.json")
        resp = send_signed_shopify_webhook(
            base_url=args.base_url,
            secret=secret,
            payload_bytes=payload_path.read_bytes(),
            topic=args.topic,
        )
    else:
        secret = os.environ.get("STRIPE_WEBHOOK_SECRET", "").strip()
        payload_path = Path(args.payload_file or SAMPLES_DIR / "stripe_payment_intent_event.json")
        resp = send_signed_stripe_webhook(
            base_url=args.base_url,
            secret=secret,
            payload_bytes=payload_path.read_bytes(),
        )

    print(f"HTTP {resp.status_code}: {resp.text}")
    return 0 if resp.ok else 1


if __name__ == "__main__":
    sys.exit(main())
