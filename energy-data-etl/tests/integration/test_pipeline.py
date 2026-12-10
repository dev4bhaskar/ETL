"""Integration test verifying idempotent raw + clean pipeline execution."""

from datetime import datetime, timezone

from sqlalchemy import Engine, delete

from energy_etl.database.bulk_loader import insert_raw_records
from energy_etl.database.models import etl_watermarks_table, raw_weather_table, weather_table
from energy_etl.database.repositories import fetch_raw_records_since
from energy_etl.pipelines import execute_source_pipeline
from energy_etl.sources import compute_payload_hash
from energy_etl.transformations.weather import transform_weather_records


def test_execute_source_pipeline_is_idempotent(db_engine: Engine) -> None:
    test_pipeline = "__pytest_weather_pipeline__"
    test_station = "__TEST_STN__"
    obs_time = datetime(2026, 12, 2, 5, 0, tzinfo=timezone.utc)

    feature = {
        "id": f"https://api.weather.gov/stations/{test_station}/observations/2026-12-02T05:00:00+00:00",
        "properties": {
            "timestamp": "2026-12-02T05:00:00+00:00",
            "textDescription": "Clear",
            "temperature": {"unitCode": "wmoUnit:degC", "value": 8.5},
        },
    }
    raw_batch = [
        {
            "source_name": "nws",
            "source_record_id": feature["id"],
            "station_id": test_station,
            "observed_at": obs_time,
            "payload_hash": compute_payload_hash(feature),
            "raw_payload": feature,
        }
    ]

    try:
        first = execute_source_pipeline(
            engine=db_engine,
            pipeline_name=test_pipeline,
            source_key=test_station,
            dataset_name="weather",
            raw_table=raw_weather_table,
            clean_table=weather_table,
            conflict_columns=("source_name", "station_id", "metric_name", "observed_at"),
            update_columns=("source_record_id", "measurement_value", "measurement_unit", "text_description"),
            lookback_hours=24,
            extract_fn=lambda _start, _end: raw_batch,
            transform_fn=transform_weather_records,
        )
        assert first.raw_inserted == 1
        assert first.clean_loaded == 1

        # Running the exact same batch a second time must insert 0 new raw duplicates.
        second = execute_source_pipeline(
            engine=db_engine,
            pipeline_name=test_pipeline,
            source_key=test_station,
            dataset_name="weather",
            raw_table=raw_weather_table,
            clean_table=weather_table,
            conflict_columns=("source_name", "station_id", "metric_name", "observed_at"),
            update_columns=("source_record_id", "measurement_value", "measurement_unit", "text_description"),
            lookback_hours=24,
            extract_fn=lambda _start, _end: raw_batch,
            transform_fn=transform_weather_records,
        )
        assert second.raw_inserted == 0
        assert second.clean_loaded == 1
    finally:
        with db_engine.begin() as conn:
            conn.execute(delete(weather_table).where(weather_table.c.station_id == test_station))
            conn.execute(delete(raw_weather_table).where(raw_weather_table.c.station_id == test_station))
            conn.execute(
                delete(etl_watermarks_table).where(
                    etl_watermarks_table.c.pipeline_name == test_pipeline
                )
            )


def test_fetch_raw_records_since_and_replay(db_engine: Engine) -> None:
    test_station = "__TEST_REPLAY__"
    obs_time = datetime(2026, 12, 2, 6, 0, tzinfo=timezone.utc)
    since_utc = datetime(2026, 12, 2, 0, 0, tzinfo=timezone.utc)
    feature = {
        "id": f"https://api.weather.gov/stations/{test_station}/observations/2026-12-02T06:00:00+00:00",
        "properties": {
            "timestamp": "2026-12-02T06:00:00+00:00",
            "textDescription": "Fog",
            "temperature": {"unitCode": "wmoUnit:degC", "value": 4.0},
        },
    }
    raw_batch = [
        {
            "source_name": "nws",
            "source_record_id": feature["id"],
            "station_id": test_station,
            "observed_at": obs_time,
            "payload_hash": compute_payload_hash(feature),
            "raw_payload": feature,
        }
    ]

    try:
        assert insert_raw_records(db_engine, raw_weather_table, raw_batch) == 1
        fetched = fetch_raw_records_since(db_engine, raw_weather_table, since_utc)
        replayed = [
            row
            for row in transform_weather_records(fetched)
            if row["station_id"] == test_station
        ]
        assert len(replayed) == 1
        assert replayed[0]["measurement_value"] == 4.0
    finally:
        with db_engine.begin() as conn:
            conn.execute(delete(raw_weather_table).where(raw_weather_table.c.station_id == test_station))
