"""Shared HTTP client with timeouts, polite throttling, and exponential backoff."""

from __future__ import annotations

import time
from typing import Any

import httpx

from energy_etl.config.logging_config import get_logger

logger = get_logger(__name__)

_RETRYABLE_STATUS_CODES = {429, 500, 502, 503, 504}


class BaseAPIClient:
    """Reusable HTTPX client handling retries and transient API rate limits."""

    def __init__(
        self,
        base_url: str,
        headers: dict[str, str] | None = None,
        timeout_seconds: float = 30.0,
        max_retries: int = 3,
        backoff_seconds: float = 1.5,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.max_retries = max_retries
        self.backoff_seconds = backoff_seconds
        self._client = httpx.Client(
            base_url=self.base_url,
            headers=headers or {},
            timeout=timeout_seconds,
            follow_redirects=True,
        )

    def get_json(
        self,
        path: str,
        params: dict[str, Any] | list[tuple[str, Any]] | None = None,
    ) -> dict[str, Any]:
        """Execute a GET request and return parsed JSON with retries on transient errors."""
        last_error: Exception | None = None

        for attempt in range(1, self.max_retries + 1):
            try:
                response = self._client.get(path, params=params)
                if response.status_code in _RETRYABLE_STATUS_CODES:
                    delay = self._compute_retry_delay(response, attempt)
                    logger.warning(
                        "Retryable HTTP %s from %s%s (attempt %s/%s). Sleeping %.1fs.",
                        response.status_code,
                        self.base_url,
                        path,
                        attempt,
                        self.max_retries,
                        delay,
                    )
                    if attempt < self.max_retries:
                        time.sleep(delay)
                        continue
                response.raise_for_status()
                return response.json()
            except httpx.TransportError as exc:
                last_error = exc
                delay = self.backoff_seconds * (2 ** (attempt - 1))
                logger.warning(
                    "Network error calling %s%s (%s). Attempt %s/%s; sleeping %.1fs.",
                    self.base_url,
                    path,
                    exc,
                    attempt,
                    self.max_retries,
                    delay,
                )
                if attempt < self.max_retries:
                    time.sleep(delay)
                    continue
            except httpx.HTTPStatusError as exc:
                last_error = exc
                break

        raise RuntimeError(
            f"API request failed for {self.base_url}{path} after {self.max_retries} attempts: {last_error}"
        ) from last_error

    def _compute_retry_delay(self, response: httpx.Response, attempt: int) -> float:
        retry_after = response.headers.get("Retry-After")
        if retry_after:
            try:
                return max(float(retry_after), 0.5)
            except ValueError:
                pass
        return self.backoff_seconds * (2 ** (attempt - 1))

    def close(self) -> None:
        """Close the underlying HTTP connection pool."""
        self._client.close()

    def __enter__(self) -> BaseAPIClient:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()
