"""National Weather Service (NWS) API HTTP client."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

from energy_etl.config.logging_config import get_logger
from energy_etl.sources.base_client import BaseAPIClient

logger = get_logger(__name__)

NWS_BASE_URL = "https://api.weather.gov"


class WeatherClient(BaseAPIClient):
    """Client for api.weather.gov station observation endpoints."""

    def __init__(self, user_agent: str, timeout_seconds: float = 30.0) -> None:
        if not user_agent or "@" not in user_agent:
            logger.warning(
                "NWS_USER_AGENT should include an application name and contact email."
            )
        headers = {
            "User-Agent": user_agent,
            "Accept": "application/geo+json",
        }
        super().__init__(
            base_url=NWS_BASE_URL,
            headers=headers,
            timeout_seconds=timeout_seconds,
        )

    def fetch_observations(
        self,
        station_id: str,
        start: datetime | None = None,
        end: datetime | None = None,
        limit: int = 100,
    ) -> list[dict[str, Any]]:
        """Fetch recent GeoJSON observation features for a weather station."""
        params: dict[str, Any] = {"limit": limit}
        if start:
            params["start"] = start.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        if end:
            params["end"] = end.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

        payload = self.get_json(f"/stations/{station_id}/observations", params=params)
        features = payload.get("features", [])
        logger.info("Fetched %s NWS observations for station %s.", len(features), station_id)
        return features
