"""EIA Open Data API v2 HTTP client."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

from energy_etl.config.logging_config import get_logger
from energy_etl.sources.base_client import BaseAPIClient

logger = get_logger(__name__)

EIA_BASE_URL = "https://api.eia.gov/v2"
MAX_EIA_PAGE_SIZE = 5000


class EIAClient(BaseAPIClient):
    """Client for the EIA API v2 electricity/rto endpoints."""

    def __init__(self, api_key: str | None, timeout_seconds: float = 30.0) -> None:
        if not api_key:
            raise ValueError(
                "EIA_API_KEY is missing or still a placeholder in .env. "
                "Register free at https://www.eia.gov/opendata/register.php"
            )
        if api_key.startswith(("http://", "https://")):
            raise ValueError(
                "EIA_API_KEY in .env looks like an activation URL, not an API key. "
                "Open that verify.php link in your browser first, then paste the resulting key into .env."
            )
        super().__init__(base_url=EIA_BASE_URL, timeout_seconds=timeout_seconds)
        self.api_key = api_key

    def fetch_rto_data(
        self,
        route: str,
        respondent: str,
        start: datetime,
        end: datetime | None = None,
        page_size: int = MAX_EIA_PAGE_SIZE,
    ) -> list[dict[str, Any]]:
        """Fetch paginated hourly RTO rows for a Balancing Authority respondent."""
        all_rows: list[dict[str, Any]] = []
        offset = 0
        start_str = start.astimezone(timezone.utc).strftime("%Y-%m-%dT%H")
        end_str = end.astimezone(timezone.utc).strftime("%Y-%m-%dT%H") if end else None

        while True:
            params: list[tuple[str, Any]] = [
                ("api_key", self.api_key),
                ("frequency", "hourly"),
                ("data[0]", "value"),
                ("facets[respondent][]", respondent),
                ("start", start_str),
                ("sort[0][column]", "period"),
                ("sort[0][direction]", "asc"),
                ("offset", offset),
                ("length", page_size),
            ]
            if end_str:
                params.append(("end", end_str))

            payload = self.get_json(route, params=params)
            response_body = payload.get("response", {})
            batch = response_body.get("data", [])
            if not batch:
                break

            all_rows.extend(batch)
            total = int(response_body.get("total", len(all_rows)))
            offset += len(batch)
            logger.info("Fetched %s/%s EIA rows from %s (%s).", len(all_rows), total, route, respondent)

            if offset >= total or len(batch) < page_size:
                break

        return all_rows
