"""USGS Water Data OGC API HTTP client."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

from energy_etl.config.logging_config import get_logger
from energy_etl.sources.base_client import BaseAPIClient

logger = get_logger(__name__)

USGS_OGC_BASE_URL = "https://api.waterdata.usgs.gov/ogcapi/v1"


class USGSClient(BaseAPIClient):
    """Client for api.waterdata.usgs.gov OGC API collections."""

    def __init__(self, api_key: str | None = None, timeout_seconds: float = 30.0) -> None:
        headers: dict[str, str] = {"Accept": "application/geo+json"}
        if api_key:
            headers["X-Api-Key"] = api_key
        else:
            logger.warning(
                "USGS_API_KEY not configured; using anonymous rate-limited access. "
                "Register free at https://api.waterdata.usgs.gov/signup"
            )
        super().__init__(
            base_url=USGS_OGC_BASE_URL,
            headers=headers,
            timeout_seconds=timeout_seconds,
        )

    def fetch_continuous(
        self,
        monitoring_location_id: str,
        parameter_code: str,
        start: datetime | None = None,
        end: datetime | None = None,
        limit: int = 1000,
    ) -> list[dict[str, Any]]:
        """Fetch continuous sensor observations from USGS OGC API with pagination."""
        params: dict[str, Any] = {
            "monitoring_location_id": monitoring_location_id,
            "parameter_code": parameter_code,
            "limit": limit,
        }
        if start or end:
            start_iso = (
                start.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
                if start
                else ".."
            )
            end_iso = (
                end.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
                if end
                else ".."
            )
            params["datetime"] = f"{start_iso}/{end_iso}"

        features: list[dict[str, Any]] = []
        offset = 0

        while True:
            page_params = {**params, "offset": offset}
            payload = self.get_json("/collections/continuous/items", params=page_params)
            batch = payload.get("features", [])
            if not batch:
                break

            features.extend(batch)
            logger.info(
                "Fetched %s USGS features for %s (%s).",
                len(features),
                monitoring_location_id,
                parameter_code,
            )

            has_next = any(link.get("rel") == "next" for link in payload.get("links", []))
            if not has_next or len(batch) < limit:
                break
            offset += len(batch)

        return features
