"""Shopify Admin API authentication helpers.

Supports both:
1. Shopify Dev Dashboard Client Credentials Grant (`SHOPIFY_CLIENT_ID` + `SHOPIFY_CLIENT_SECRET`),
   which exchanges credentials for a short-lived (24h) `access_token`.
2. Direct static Admin API token (`SHOPIFY_ACCESS_TOKEN`).
"""

from __future__ import annotations

import time
from dataclasses import dataclass

import requests


@dataclass
class CachedShopifyToken:
    access_token: str
    expires_at_epoch: float


class ShopifyAuthClient:
    """Fetches and caches Shopify Admin API access tokens."""

    def __init__(
        self,
        store_domain: str,
        client_id: str | None = None,
        client_secret: str | None = None,
        access_token: str | None = None,
        timeout: int = 10,
    ) -> None:
        self.store_domain = store_domain.strip()
        self.client_id = (client_id or "").strip()
        self.client_secret = (client_secret or "").strip()
        self.static_token = (access_token or "").strip()
        self.timeout = timeout
        self._cached: CachedShopifyToken | None = None

    def get_access_token(self) -> str:
        """Return a valid Admin API access token, refreshing via OAuth if needed."""
        if self.static_token:
            return self.static_token

        now = time.time()
        if self._cached and now < self._cached.expires_at_epoch - 60:
            return self._cached.access_token

        if not (self.client_id and self.client_secret):
            raise ValueError(
                "Provide either SHOPIFY_ACCESS_TOKEN or both "
                "SHOPIFY_CLIENT_ID and SHOPIFY_CLIENT_SECRET."
            )

        url = f"https://{self.store_domain}/admin/oauth/access_token"
        response = requests.post(
            url,
            headers={
                "Content-Type": "application/x-www-form-urlencoded",
                "Accept": "application/json",
            },
            data={
                "grant_type": "client_credentials",
                "client_id": self.client_id,
                "client_secret": self.client_secret,
            },
            timeout=self.timeout,
        )
        response.raise_for_status()
        body = response.json()
        token = body["access_token"]
        expires_in = int(body.get("expires_in", 86400))
        self._cached = CachedShopifyToken(
            access_token=token,
            expires_at_epoch=now + expires_in,
        )
        return token
