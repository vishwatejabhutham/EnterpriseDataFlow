"""Verify external source configuration and optional live API connectivity.

Never logs or prints secret values.
"""

from __future__ import annotations

import argparse
import os
import sys
from dataclasses import dataclass

import requests
from dotenv import load_dotenv

from ingestion.shopify.auth import ShopifyAuthClient

PLACEHOLDER_PREFIXES = ("your-dev-store", "sk_test_replace", "whsec_replace", "analytics_replace")


@dataclass(frozen=True)
class CheckResult:
    source: str
    configured: bool
    live_ok: bool | None
    message: str


def _is_configured(value: str | None) -> bool:
    if not value:
        return False
    stripped = value.strip()
    if not stripped:
        return False
    return not any(stripped.startswith(prefix) for prefix in PLACEHOLDER_PREFIXES)


def check_shopify_config(env: dict[str, str]) -> CheckResult:
    domain = env.get("SHOPIFY_STORE_DOMAIN")
    token = env.get("SHOPIFY_ACCESS_TOKEN")
    client_id = env.get("SHOPIFY_CLIENT_ID")
    client_secret = env.get("SHOPIFY_CLIENT_SECRET") or env.get("SHOPIFY_WEBHOOK_SECRET")

    has_static_token = _is_configured(token)
    has_client_creds = _is_configured(client_id) and _is_configured(client_secret)

    if not _is_configured(domain) or not (has_static_token or has_client_creds):
        missing = []
        if not _is_configured(domain):
            missing.append("SHOPIFY_STORE_DOMAIN")
        if not (has_static_token or has_client_creds):
            if not _is_configured(client_id):
                missing.append("SHOPIFY_CLIENT_ID")
            if not _is_configured(client_secret):
                missing.append("SHOPIFY_CLIENT_SECRET")
        return CheckResult(
            source="shopify",
            configured=False,
            live_ok=None,
            message=f"Missing or placeholder config: {', '.join(missing)}",
        )

    auth_mode = "static access token" if has_static_token else "Dev Dashboard client credentials"
    return CheckResult(
        source="shopify",
        configured=True,
        live_ok=None,
        message=f"Configured for domain '{domain}' ({auth_mode})",
    )


def check_stripe_config(env: dict[str, str]) -> CheckResult:
    api_key = env.get("STRIPE_API_KEY")
    webhook_secret = env.get("STRIPE_WEBHOOK_SECRET")

    if not _is_configured(api_key):
        return CheckResult(
            source="stripe",
            configured=False,
            live_ok=None,
            message="Missing or placeholder config: STRIPE_API_KEY",
        )
    if not api_key.startswith("sk_test_"):
        return CheckResult(
            source="stripe",
            configured=False,
            live_ok=None,
            message="STRIPE_API_KEY should be a Stripe test-mode key starting with 'sk_test_'",
        )

    webhook_note = (
        "webhook secret set" if _is_configured(webhook_secret) else "webhook secret not set yet"
    )
    return CheckResult(
        source="stripe",
        configured=True,
        live_ok=None,
        message=f"Test-mode API key configured ({webhook_note})",
    )


def verify_shopify_live(env: dict[str, str], timeout: int = 10) -> CheckResult:
    base = check_shopify_config(env)
    if not base.configured:
        return base

    domain = env["SHOPIFY_STORE_DOMAIN"].strip()
    version = env.get("SHOPIFY_API_VERSION", "2025-10").strip()
    client = ShopifyAuthClient(
        store_domain=domain,
        client_id=env.get("SHOPIFY_CLIENT_ID"),
        client_secret=env.get("SHOPIFY_CLIENT_SECRET") or env.get("SHOPIFY_WEBHOOK_SECRET"),
        access_token=env.get("SHOPIFY_ACCESS_TOKEN"),
        timeout=timeout,
    )

    try:
        access_token = client.get_access_token()
        url = f"https://{domain}/admin/api/{version}/shop.json"
        resp = requests.get(url, headers={"X-Shopify-Access-Token": access_token}, timeout=timeout)
        if resp.status_code == 200:
            shop_name = resp.json().get("shop", {}).get("name", domain)
            return CheckResult("shopify", True, True, f"Connected to Shopify store: {shop_name}")
        return CheckResult("shopify", True, False, f"Shopify API returned HTTP {resp.status_code}")
    except requests.HTTPError as exc:
        if exc.response is not None:
            code = exc.response.status_code
            try:
                err_body = exc.response.json()
                detail = err_body.get("error_description") or err_body.get("error") or ""
            except ValueError:
                detail = ""
            suffix = f" ({detail})" if detail else ""
            msg = f"Shopify OAuth/API error: HTTP {code}{suffix}"
            return CheckResult("shopify", True, False, msg)
        return CheckResult("shopify", True, False, "Shopify OAuth/API error: HTTP unknown")
    except requests.RequestException as exc:
        return CheckResult("shopify", True, False, f"Shopify connection error: {exc}")


def verify_stripe_live(env: dict[str, str], timeout: int = 10) -> CheckResult:
    base = check_stripe_config(env)
    if not base.configured:
        return base

    url = "https://api.stripe.com/v1/balance"
    headers = {"Authorization": f"Bearer {env['STRIPE_API_KEY'].strip()}"}

    try:
        resp = requests.get(url, headers=headers, timeout=timeout)
        if resp.status_code == 200:
            livemode = resp.json().get("livemode")
            mode = "LIVE (warning: expected test mode)" if livemode else "test mode"
            return CheckResult("stripe", True, True, f"Connected to Stripe ({mode})")
        return CheckResult("stripe", True, False, f"Stripe API returned HTTP {resp.status_code}")
    except requests.RequestException as exc:
        return CheckResult("stripe", True, False, f"Stripe connection error: {exc}")


def run_checks(
    live: bool = False,
    env: dict[str, str] | None = None,
    source: str = "all",
) -> list[CheckResult]:
    target_env = env if env is not None else dict(os.environ)
    results: list[CheckResult] = []
    if source in ("all", "shopify"):
        results.append(
            verify_shopify_live(target_env) if live else check_shopify_config(target_env)
        )
    if source in ("all", "stripe"):
        results.append(
            verify_stripe_live(target_env) if live else check_stripe_config(target_env)
        )
    return results


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Verify Shopify and Stripe source configuration.")
    parser.add_argument(
        "--live",
        action="store_true",
        help="Perform authenticated HTTP GET checks against Shopify and Stripe APIs.",
    )
    parser.add_argument(
        "--source",
        choices=("all", "shopify", "stripe"),
        default="all",
        help="Which source to verify (default: all).",
    )
    args = parser.parse_args(argv)

    load_dotenv(override=True)
    results = run_checks(live=args.live, source=args.source)
    all_ok = True
    for r in results:
        status = "OK" if r.configured and (r.live_ok is not False) else "NOT READY"
        if status != "OK":
            all_ok = False
        print(f"[{status}] {r.source}: {r.message}")

    return 0 if all_ok else 1


if __name__ == "__main__":
    sys.exit(main())
