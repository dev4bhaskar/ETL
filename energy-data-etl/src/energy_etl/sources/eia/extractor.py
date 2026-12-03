"""Extractor producing raw_generation table payloads from EIA API v2."""

from __future__ import annotations

from datetime import datetime
from typing import Any

from energy_etl.sources import compute_payload_hash, parse_utc_timestamp
from energy_etl.sources.eia.client import EIAClient
from energy_etl.sources.eia.schemas import EIA_RTO_ROUTES


def extract_eia_raw_records(
    client: EIAClient,
    respondent: str,
    start: datetime,
    end: datetime | None = None,
) -> list[dict[str, Any]]:
    """Fetch hourly fuel-type and region metrics and wrap them for raw_generation."""
    raw_records: list[dict[str, Any]] = []

    for route_cfg in EIA_RTO_ROUTES:
        rows = client.fetch_rto_data(
            route=route_cfg.route,
            respondent=respondent,
            start=start,
            end=end,
        )
        for row in rows:
            period = str(row.get("period", ""))
            code = str(row.get(route_cfg.dimension_field, "UNKNOWN"))
            source_record_id = f"{period}|{respondent}|{code}|{route_cfg.metric_type}"
            enriched_payload = {**row, "_route": route_cfg.route}

            raw_records.append(
                {
                    "source_name": "eia",
                    "source_record_id": source_record_id,
                    "endpoint": route_cfg.route,
                    "observed_at": parse_utc_timestamp(period),
                    "payload_hash": compute_payload_hash(enriched_payload),
                    "raw_payload": enriched_payload,
                }
            )

    return raw_records
