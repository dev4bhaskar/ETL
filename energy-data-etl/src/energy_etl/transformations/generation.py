"""Transform raw EIA API v2 generation & demand payloads into clean records."""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any

from energy_etl.sources.eia.schemas import FUEL_TYPE_ROUTE
from energy_etl.transformations import dataframe_to_records, normalize_numeric_dataframe

_REGION_TYPE_MAP: dict[str, str] = {
    "D": "demand",
    "DF": "demand_forecast",
    "NG": "net_generation",
    "TI": "total_interchange",
}

_UNIT_MAP: dict[str, str] = {
    "megawatthours": "MWh",
    "megawatts": "MW",
}


def transform_generation_records(raw_records: Sequence[dict[str, Any]]) -> list[dict[str, Any]]:
    """Flatten raw_generation rows with Pandas and normalize units and metric types."""
    parsed_rows: list[dict[str, Any]] = []

    for item in raw_records:
        payload = item.get("raw_payload", {})
        route = item.get("endpoint") or payload.get("_route")
        period = payload.get("period")
        respondent = payload.get("respondent")
        if not period or not respondent:
            continue

        if route == FUEL_TYPE_ROUTE or "fueltype" in payload:
            fuel_type = str(payload.get("fueltype", "OTH"))
            metric_type = "generation"
        else:
            raw_type = str(payload.get("type", "UNKNOWN"))
            fuel_type = "ALL"
            metric_type = _REGION_TYPE_MAP.get(raw_type, raw_type.lower())

        raw_unit = str(payload.get("value-units") or "megawatthours").strip().lower()
        unit = _UNIT_MAP.get(raw_unit, raw_unit)

        parsed_rows.append(
            {
                "source_name": "eia",
                "source_record_id": item["source_record_id"],
                "respondent": str(respondent),
                "respondent_name": payload.get("respondent-name"),
                "fuel_type": fuel_type,
                "metric_type": metric_type,
                "observed_at": item.get("observed_at") or period,
                "measurement_value": payload.get("value"),
                "measurement_unit": unit,
            }
        )

    df = normalize_numeric_dataframe(
        parsed_rows,
        natural_key_cols=["source_name", "respondent", "fuel_type", "metric_type", "observed_at"],
    )
    return dataframe_to_records(df)
