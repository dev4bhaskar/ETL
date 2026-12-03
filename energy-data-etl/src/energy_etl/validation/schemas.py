"""Required column definitions and physical bounds for clean datasets."""

REQUIRED_COLUMNS: dict[str, tuple[str, ...]] = {
    "generation": (
        "source_name",
        "source_record_id",
        "respondent",
        "fuel_type",
        "metric_type",
        "observed_at",
        "measurement_value",
        "measurement_unit",
    ),
    "weather": (
        "source_name",
        "source_record_id",
        "station_id",
        "metric_name",
        "observed_at",
        "measurement_value",
        "measurement_unit",
    ),
    "water_measurements": (
        "source_name",
        "source_record_id",
        "monitoring_location_id",
        "parameter_code",
        "parameter_name",
        "observed_at",
        "measurement_value",
        "measurement_unit",
        "approval_status",
    ),
}

# Conservative physical bounds used to flag clearly corrupt sensor readings.
WEATHER_METRIC_BOUNDS: dict[str, tuple[float, float]] = {
    "temperature": (-90.0, 65.0),
    "dewpoint": (-90.0, 50.0),
    "wind_speed": (0.0, 450.0),
    "relative_humidity": (0.0, 100.0),
    "barometric_pressure": (80000.0, 110000.0),
}
