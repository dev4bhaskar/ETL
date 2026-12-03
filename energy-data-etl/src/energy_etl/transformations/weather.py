"""Transform raw NWS GeoJSON observations into clean weather records."""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any

from energy_etl.sources.weather.schemas import NWS_OBSERVATION_METRICS
from energy_etl.transformations import dataframe_to_records, normalize_numeric_dataframe

_WMO_UNIT_MAP: dict[str, str] = {
    "wmoUnit:degC": "degC",
    "wmoUnit:km_h-1": "km/h",
    "wmoUnit:m_s-1": "m/s",
    "wmoUnit:percent": "percent",
    "wmoUnit:Pa": "Pa",
}


def _normalize_unit(raw_unit: str | None) -> str:
    if not raw_unit:
        return "unknown"
    return _WMO_UNIT_MAP.get(raw_unit, raw_unit.replace("wmoUnit:", ""))


def transform_weather_records(raw_records: Sequence[dict[str, Any]]) -> list[dict[str, Any]]:
    """Unnest NWS observation metrics with Pandas and normalize units."""
    parsed_rows: list[dict[str, Any]] = []

    for item in raw_records:
        feature = item.get("raw_payload", {})
        props = feature.get("properties", {})
        station_id = item.get("station_id")
        observed_at = item.get("observed_at") or props.get("timestamp")
        if not station_id or not observed_at:
            continue

        description = props.get("textDescription")

        for json_key, metric_name in NWS_OBSERVATION_METRICS.items():
            metric_obj = props.get(json_key)
            if not isinstance(metric_obj, dict):
                continue
            value = metric_obj.get("value")
            if value is None:
                continue

            parsed_rows.append(
                {
                    "source_name": "nws",
                    "source_record_id": item["source_record_id"],
                    "station_id": str(station_id),
                    "metric_name": metric_name,
                    "observed_at": observed_at,
                    "measurement_value": value,
                    "measurement_unit": _normalize_unit(metric_obj.get("unitCode")),
                    "text_description": description,
                }
            )

    df = normalize_numeric_dataframe(
        parsed_rows,
        natural_key_cols=["source_name", "station_id", "metric_name", "observed_at"],
    )
    return dataframe_to_records(df)
