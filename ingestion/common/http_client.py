"""Resilient HTTP client with retries, exponential backoff, and rate-limit handling."""

from __future__ import annotations

import logging
import random
import time
from collections.abc import Callable
from typing import Any

import requests

from ingestion.common.logging import get_logger

RETRYABLE_STATUS_CODES = frozenset({429, 500, 502, 503, 504})


class ResilientHttpClient:
    """Wrapper around `requests.Session` supporting backoff and API rate-limit headers."""

    def __init__(
        self,
        timeout_seconds: int = 30,
        max_retries: int = 3,
        backoff_base_seconds: float = 1.0,
        max_backoff_seconds: float = 30.0,
        sleep_fn: Callable[[float], None] = time.sleep,
        logger: logging.Logger | None = None,
    ) -> None:
        self.timeout_seconds = timeout_seconds
        self.max_retries = max_retries
        self.backoff_base_seconds = backoff_base_seconds
        self.max_backoff_seconds = max_backoff_seconds
        self.sleep_fn = sleep_fn
        self.logger = logger or get_logger(__name__)
        self.session = requests.Session()

    def request(
        self,
        method: str,
        url: str,
        *,
        headers: dict[str, str] | None = None,
        params: dict[str, Any] | None = None,
        json_body: dict[str, Any] | None = None,
        data: dict[str, Any] | None = None,
    ) -> requests.Response:
        """Execute an HTTP request, retrying transient errors and HTTP 429 rate limits."""
        last_exc: Exception | None = None

        for attempt in range(self.max_retries + 1):
            try:
                response = self.session.request(
                    method=method.upper(),
                    url=url,
                    headers=headers,
                    params=params,
                    json=json_body,
                    data=data,
                    timeout=self.timeout_seconds,
                )
            except requests.RequestException as exc:
                last_exc = exc
                if attempt >= self.max_retries:
                    raise
                delay = self._compute_backoff(attempt)
                self.logger.warning(
                    "http_request_exception_retrying",
                    extra={"url": url, "attempt": attempt + 1, "delay_s": delay, "err": str(exc)},
                )
                self.sleep_fn(delay)
                continue

            self._respect_shopify_bucket(response)

            if response.status_code not in RETRYABLE_STATUS_CODES:
                response.raise_for_status()
                return response

            if attempt >= self.max_retries:
                response.raise_for_status()

            delay = self._retry_delay_for_response(response, attempt)
            self.logger.warning(
                "http_retryable_status",
                extra={
                    "url": url,
                    "status_code": response.status_code,
                    "attempt": attempt + 1,
                    "delay_s": delay,
                },
            )
            self.sleep_fn(delay)

        assert last_exc is not None  # pragma: no cover
        raise last_exc

    def get(
        self,
        url: str,
        *,
        headers: dict[str, str] | None = None,
        params: dict[str, Any] | None = None,
    ) -> requests.Response:
        return self.request("GET", url, headers=headers, params=params)

    def post(
        self,
        url: str,
        *,
        headers: dict[str, str] | None = None,
        json_body: dict[str, Any] | None = None,
        data: dict[str, Any] | None = None,
    ) -> requests.Response:
        return self.request("POST", url, headers=headers, json_body=json_body, data=data)

    def _compute_backoff(self, attempt: int) -> float:
        raw = self.backoff_base_seconds * (2**attempt)
        jitter = random.uniform(0.0, 0.25 * raw)
        return min(self.max_backoff_seconds, raw + jitter)

    def _retry_delay_for_response(self, response: requests.Response, attempt: int) -> float:
        retry_after = response.headers.get("Retry-After")
        if retry_after:
            try:
                return min(self.max_backoff_seconds, max(0.0, float(retry_after)))
            except ValueError:
                pass
        return self._compute_backoff(attempt)

    def _respect_shopify_bucket(self, response: requests.Response) -> None:
        """Pause briefly if Shopify REST leaky-bucket utilization exceeds 85%."""
        call_limit = response.headers.get("X-Shopify-Shop-Api-Call-Limit")
        if not call_limit or "/" not in call_limit:
            return
        try:
            used_str, max_str = call_limit.split("/", 1)
            used, max_calls = int(used_str), int(max_str)
            if max_calls > 0 and (used / max_calls) >= 0.85:
                self.sleep_fn(0.5)
        except ValueError:
            return
