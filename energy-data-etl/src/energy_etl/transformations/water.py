"""Transform raw USGS GeoJSON water readings into clean water_measurements records."""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any

from energy_etl.sources import parse_utc_timestamp
from energy_etl.sources.usgs.schemas import USGS_PARAMETER_NAMES
from energy_etl.transformations import dataframe_to_records, normalize_numeric_dataframe


def transform_water_records(raw_records: Sequence[dict[str, Any]]) -> list[dict[str, Any]]:
    """Flatten USGS GeoJSON features, cast string values to numeric, and normalize UTC."""
    parsed_rows: list[dict[str, Any]] = []

    for item in raw_records:
        feature = item.get("raw_payload", {})
        props = feature.get("properties", {})
        location_id = props.get("monitoring_location_id") or item.get("monitoring_location_id")
        param_code = str(props.get("parameter_code", "")).strip()
        obs_time = item.get("observed_at") or props.get("time")

        if not location_id or not param_code or not obs_time:
            continue

        last_modified = parse_utc_timestamp(props.get("last_modified"))

        parsed_rows.append(
            {
                "source_name": "usgs",
                "source_record_id": item["source_record_id"],
                "monitoring_location_id": str(location_id),
                "parameter_code": param_code,
                "parameter_name": USGS_PARAMETER_NAMES.get(param_code, f"param_{param_code}"),
                "observed_at": obs_time,
                "measurement_value": props.get("value"),
                "measurement_unit": str(props.get("unit_of_measure") or "unknown"),
                "approval_status": str(props.get("approval_status") or "Provisional"),
                "qualifier": props.get("qualifier") or None,
                "source_last_modified": last_modified,
            }
        )

    df = normalize_numeric_dataframe(
        parsed_rows,
        natural_key_cols=["source_name", "monitoring_location_id", "parameter_code", "observed_at"],
    )
    return dataframe_to_records(df)
