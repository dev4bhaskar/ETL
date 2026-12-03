"""Unit tests for Pandas transformation modules."""

from datetime import datetime, timezone

from energy_etl.sources.eia.schemas import FUEL_TYPE_ROUTE, REGION_DATA_ROUTE
from energy_etl.transformations.generation import transform_generation_records
from energy_etl.transformations.water import transform_water_records
from energy_etl.transformations.weather import transform_weather_records


def test_transform_generation_handles_fuel_and_region_values() -> None:
    raw_records = [
        {
            "source_record_id": "2026-12-02T05|BPAT|WAT|generation",
            "endpoint": FUEL_TYPE_ROUTE,
            "observed_at": datetime(2026, 12, 2, 5, tzinfo=timezone.utc),
            "raw_payload": {
                "period": "2026-12-02T05",
                "respondent": "BPAT",
                "respondent-name": "Bonneville Power Administration",
                "fueltype": "WAT",
                "value": 8450,
                "value-units": "megawatthours",
            },
        },
        {
            "source_record_id": "2026-12-02T05|BPAT|D|region_metric",
            "endpoint": REGION_DATA_ROUTE,
            "observed_at": datetime(2026, 12, 2, 5, tzinfo=timezone.utc),
            "raw_payload": {
                "period": "2026-12-02T05",
                "respondent": "BPAT",
                "respondent-name": "Bonneville Power Administration",
                "type": "D",
                "value": "7120",
                "value-units": "megawatthours",
            },
        },
    ]

    result = transform_generation_records(raw_records)
    assert len(result) == 2
    by_metric = {row["metric_type"]: row for row in result}
    assert by_metric["generation"]["fuel_type"] == "WAT"
    assert by_metric["generation"]["measurement_value"] == 8450.0
    assert by_metric["generation"]["measurement_unit"] == "MWh"
    assert by_metric["demand"]["fuel_type"] == "ALL"
    assert by_metric["demand"]["measurement_value"] == 7120.0


def test_transform_weather_unnests_metrics_and_skips_nulls() -> None:
    raw_records = [
        {
            "source_record_id": "https://api.weather.gov/stations/KPDX/observations/2026-12-02T05:53:00+00:00",
            "station_id": "KPDX",
            "observed_at": datetime(2026, 12, 2, 5, 53, tzinfo=timezone.utc),
            "raw_payload": {
                "properties": {
                    "timestamp": "2026-12-02T05:53:00+00:00",
                    "textDescription": "Mostly Cloudy",
                    "temperature": {"unitCode": "wmoUnit:degC", "value": 7.2},
                    "windSpeed": {"unitCode": "wmoUnit:km_h-1", "value": 11.1},
                    "relativeHumidity": {"unitCode": "wmoUnit:percent", "value": None},
                }
            },
        }
    ]

    result = transform_weather_records(raw_records)
    assert len(result) == 2
    metrics = {row["metric_name"]: row for row in result}
    assert metrics["temperature"]["measurement_unit"] == "degC"
    assert metrics["wind_speed"]["measurement_unit"] == "km/h"


def test_transform_water_casts_string_values_and_maps_parameters() -> None:
    raw_records = [
        {
            "source_record_id": "USGS-14105700|00060|ts1|2026-12-02T05:15:00Z",
            "monitoring_location_id": "USGS-14105700",
            "observed_at": datetime(2026, 12, 2, 5, 15, tzinfo=timezone.utc),
            "raw_payload": {
                "properties": {
                    "monitoring_location_id": "USGS-14105700",
                    "parameter_code": "00060",
                    "time": "2026-12-02T05:15:00Z",
                    "value": "110500",
                    "unit_of_measure": "ft3/s",
                    "approval_status": "Provisional",
                    "qualifier": "",
                    "last_modified": "2026-12-02T05:30:00Z",
                }
            },
        }
    ]

    result = transform_water_records(raw_records)
    assert len(result) == 1
    row = result[0]
    assert row["parameter_name"] == "streamflow"
    assert row["measurement_value"] == 110500.0
    assert row["measurement_unit"] == "ft3/s"
    assert row["approval_status"] == "Provisional"
