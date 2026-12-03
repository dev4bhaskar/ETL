"""Extractor producing raw_water_data table payloads from USGS OGC API."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime
from typing import Any

from energy_etl.sources import compute_payload_hash, parse_utc_timestamp
from energy_etl.sources.usgs.client import USGSClient


def extract_usgs_raw_records(
    client: USGSClient,
    monitoring_location_id: str,
    parameter_codes: Sequence[str],
    start: datetime | None = None,
    end: datetime | None = None,
) -> list[dict[str, Any]]:
    """Fetch USGS continuous water readings for one gauge and format for raw_water_data."""
    raw_records: list[dict[str, Any]] = []

    for param_code in parameter_codes:
        features = client.fetch_continuous(
            monitoring_location_id=monitoring_location_id,
            parameter_code=param_code,
            start=start,
            end=end,
        )
        for feature in features:
            props = feature.get("properties", {})
            obs_time = props.get("time")
            ts_id = props.get("time_series_id") or param_code
            source_record_id = f"{monitoring_location_id}|{param_code}|{ts_id}|{obs_time}"

            raw_records.append(
                {
                    "source_name": "usgs",
                    "source_record_id": source_record_id,
                    "monitoring_location_id": monitoring_location_id,
                    "observed_at": parse_utc_timestamp(obs_time),
                    "payload_hash": compute_payload_hash(feature),
                    "raw_payload": feature,
                }
            )

    return raw_records
