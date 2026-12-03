"""National Weather Service (NWS) API schema constants."""

# Maps NWS observation JSON property keys to normalized metric names.
NWS_OBSERVATION_METRICS: dict[str, str] = {
    "temperature": "temperature",
    "dewpoint": "dewpoint",
    "windSpeed": "wind_speed",
    "relativeHumidity": "relative_humidity",
    "barometricPressure": "barometric_pressure",
}
