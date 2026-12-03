"""Integration tests verifying PostgreSQL tables, health check, and watermarks."""

from datetime import datetime, timezone

from sqlalchemy import Engine, delete

from energy_etl.config.settings import Settings
from energy_etl.database.models import etl_watermarks_table
from energy_etl.database.repositories import get_table_counts
from energy_etl.database.watermark_store import WatermarkStore
from energy_etl.monitoring.health_checks import check_health


def test_database_health_and_tables_exist(db_engine: Engine, app_settings: Settings) -> None:
    health = check_health(db_engine, app_settings)
    assert health.database_ok is True

    counts = get_table_counts(db_engine)
    assert set(counts.keys()) == {
        "raw_generation",
        "raw_weather",
        "raw_water_data",
        "generation",
        "weather",
        "water_measurements",
        "etl_watermarks",
    }


def test_watermark_store_roundtrip_and_cleanup(db_engine: Engine) -> None:
    store = WatermarkStore(db_engine)
    test_pipeline = "__pytest_pipeline__"
    test_key = "__pytest_key__"
    obs_time = datetime(2026, 12, 2, 5, 0, tzinfo=timezone.utc)

    try:
        store.mark_running(test_pipeline, test_key)
        store.mark_success(test_pipeline, test_key, obs_time, records_loaded=3)
        assert store.get_last_observed_at(test_pipeline, test_key) == obs_time
    finally:
        with db_engine.begin() as conn:
            conn.execute(
                delete(etl_watermarks_table).where(
                    etl_watermarks_table.c.pipeline_name == test_pipeline
                )
            )
