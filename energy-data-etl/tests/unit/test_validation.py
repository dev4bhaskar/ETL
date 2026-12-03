"""Unit tests for data quality validation rules."""

from datetime import datetime, timezone

from energy_etl.validation.quality_checks import validate_records


def test_validate_weather_rejects_out_of_bounds_humidity() -> None:
    records = [
        {
            "source_name": "nws",
            "source_record_id": "rec-ok",
            "station_id": "KPDX",
            "metric_name": "relative_humidity",
            "observed_at": datetime(2026, 12, 2, 5, tzinfo=timezone.utc),
            "measurement_value": 82.5,
            "measurement_unit": "percent",
        },
        {
            "source_name": "nws",
            "source_record_id": "rec-bad",
            "station_id": "KPDX",
            "metric_name": "relative_humidity",
            "observed_at": datetime(2026, 12, 2, 6, tzinfo=timezone.utc),
            "measurement_value": 150.0,
            "measurement_unit": "percent",
        },
    ]

    report = validate_records("weather", records)
    assert len(report.valid_records) == 1
    assert report.rejected_count == 1
    assert "outside bounds" in report.rejection_reasons[0]


def test_validate_water_rejects_negative_streamflow() -> None:
    records = [
        {
            "source_name": "usgs",
            "source_record_id": "rec-neg",
            "monitoring_location_id": "USGS-14105700",
            "parameter_code": "00060",
            "parameter_name": "streamflow",
            "observed_at": datetime(2026, 12, 2, 5, tzinfo=timezone.utc),
            "measurement_value": -12.0,
            "measurement_unit": "ft3/s",
            "approval_status": "Provisional",
        }
    ]

    report = validate_records("water_measurements", records)
    assert len(report.valid_records) == 0
    assert report.rejected_count == 1
