"""Extractor producing raw_weather table payloads from NWS API."""

from __future__ import annotations

from datetime import datetime
from typing import Any

from energy_etl.sources import compute_payload_hash, parse_utc_timestamp
from energy_etl.sources.weather.client import WeatherClient


def extract_weather_raw_records(
    client: WeatherClient,
    station_id: str,
    start: datetime | None = None,
    end: datetime | None = None,
    limit: int = 100,
) -> list[dict[str, Any]]:
    """Fetch NWS station observations and format them for raw_weather."""
    features = client.fetch_observations(
        station_id=station_id,
        start=start,
        end=end,
        limit=limit,
    )

    raw_records: list[dict[str, Any]] = []
    for feature in features:
        props = feature.get("properties", {})
        timestamp = props.get("timestamp")
        source_record_id = str(feature.get("id") or f"{station_id}|{timestamp}")

        raw_records.append(
            {
                "source_name": "nws",
                "source_record_id": source_record_id,
                "station_id": station_id,
                "observed_at": parse_utc_timestamp(timestamp),
                "payload_hash": compute_payload_hash(feature),
                "raw_payload": feature,
            }
        )

    return raw_records
