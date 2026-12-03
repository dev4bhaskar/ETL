"""National Weather Service (NWS) weather observations ETL pipeline."""

from __future__ import annotations

from sqlalchemy import Engine

from energy_etl.config.settings import Settings
from energy_etl.database.models import raw_weather_table, weather_table
from energy_etl.pipelines import PipelineResult, execute_source_pipeline
from energy_etl.sources.weather.client import WeatherClient
from energy_etl.sources.weather.extractor import extract_weather_raw_records
from energy_etl.transformations.weather import transform_weather_records

PIPELINE_NAME = "nws_weather"


def run_weather_pipeline(
    engine: Engine,
    settings: Settings,
    lookback_hours: int | None = None,
) -> list[PipelineResult]:
    """Run the NWS weather ETL pipeline for all configured stations."""
    results: list[PipelineResult] = []
    window_hours = lookback_hours or settings.default_lookback_hours

    with WeatherClient(
        user_agent=settings.nws_user_agent,
        timeout_seconds=settings.http_timeout_seconds,
    ) as client:
        for station_id in settings.weather_stations:
            result = execute_source_pipeline(
                engine=engine,
                pipeline_name=PIPELINE_NAME,
                source_key=station_id,
                dataset_name="weather",
                raw_table=raw_weather_table,
                clean_table=weather_table,
                conflict_columns=("source_name", "station_id", "metric_name", "observed_at"),
                update_columns=("source_record_id", "measurement_value", "measurement_unit", "text_description"),
                lookback_hours=window_hours,
                extract_fn=lambda start, end, s=station_id: extract_weather_raw_records(
                    client=client,
                    station_id=s,
                    start=start,
                    end=end,
                ),
                transform_fn=transform_weather_records,
            )
            results.append(result)

    return results
