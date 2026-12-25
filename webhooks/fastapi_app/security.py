"""HMAC signature verification for Shopify and Stripe webhooks."""

from __future__ import annotations

import base64
import hashlib
import hmac
import time


def compute_shopify_hmac(raw_body: bytes, secret: str) -> str:
    """Compute Base64-encoded HMAC-SHA256 signature expected in `X-Shopify-Hmac-Sha256`."""
    digest = hmac.new(secret.encode("utf-8"), raw_body, hashlib.sha256).digest()
    return base64.b64encode(digest).decode("utf-8")


def verify_shopify_hmac(raw_body: bytes, hmac_header: str | None, secret: str) -> bool:
    """Verify Shopify webhook signature using constant-time comparison."""
    if not hmac_header or not secret:
        return False
    expected = compute_shopify_hmac(raw_body, secret)
    return hmac.compare_digest(expected, hmac_header.strip())


def compute_stripe_signature(raw_body: bytes, timestamp: int, secret: str) -> str:
    """Compute Stripe `v1` hex HMAC-SHA256 signature over `{timestamp}.{raw_body}`."""
    signed_payload = f"{timestamp}.".encode() + raw_body
    return hmac.new(secret.encode("utf-8"), signed_payload, hashlib.sha256).hexdigest()


def verify_stripe_signature(
    raw_body: bytes,
    sig_header: str | None,
    secret: str,
    *,
    tolerance_seconds: int = 300,
    now_epoch: int | None = None,
) -> bool:
    """Verify Stripe `Stripe-Signature` header (`t=...,v1=...`) and replay tolerance."""
    if not sig_header or not secret:
        return False

    timestamp_str: str | None = None
    v1_signatures: list[str] = []
    for part in sig_header.split(","):
        if "=" not in part:
            continue
        key, val = part.strip().split("=", 1)
        if key == "t":
            timestamp_str = val
        elif key == "v1":
            v1_signatures.append(val)

    if not timestamp_str or not v1_signatures:
        return False

    try:
        timestamp = int(timestamp_str)
    except ValueError:
        return False

    current_time = int(time.time()) if now_epoch is None else now_epoch
    if abs(current_time - timestamp) > tolerance_seconds:
        return False

    expected = compute_stripe_signature(raw_body, timestamp, secret)
    return any(hmac.compare_digest(expected, sig) for sig in v1_signatures)
