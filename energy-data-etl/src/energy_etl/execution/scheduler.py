"""Airflow-callable task functions separating Extract->Raw and Raw->Transform->Clean."""

from __future__ import annotations

from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Literal

from sqlalchemy import Table

from energy_etl.config.logging_config import get_logger, setup_logging
from energy_etl.config.settings import Settings, get_settings
from energy_etl.database.bulk_loader import insert_raw_records, upsert_clean_records
from energy_etl.database.connection import create_db_engine
from energy_etl.database.models import (
    generation_table,
    raw_generation_table,
    raw_water_data_table,
    raw_weather_table,
    water_measurements_table,
    weather_table,
)
from energy_etl.database.repositories import fetch_raw_records_since, get_table_counts
from energy_etl.database.watermark_store import WatermarkStore
from energy_etl.monitoring.health_checks import check_health
from energy_etl.pipelines import compute_incremental_window
from energy_etl.sources.eia.client import EIAClient
from energy_etl.sources.eia.extractor import extract_eia_raw_records
from energy_etl.sources.usgs.client import USGSClient
from energy_etl.sources.usgs.extractor import extract_usgs_raw_records
from energy_etl.sources.weather.client import WeatherClient
from energy_etl.sources.weather.extractor import extract_weather_raw_records
from energy_etl.transformations.generation import transform_generation_records
from energy_etl.transformations.water import transform_water_records
from energy_etl.transformations.weather import transform_weather_records
from energy_etl.validation.quality_checks import validate_records

logger = get_logger(__name__)

SourceKey = Literal["eia", "weather", "usgs"]


@dataclass(frozen=True)
class SourceTaskSpec:
    """Configuration binding a source key to its raw/clean tables and transforms."""

    pipeline_name: str
    dataset_name: str
    raw_table: Table
    clean_table: Table
    conflict_columns: tuple[str, ...]
    update_columns: tuple[str, ...]
    transform_fn: Callable[[Sequence[dict[str, Any]]], list[dict[str, Any]]]


_SOURCE_SPECS: dict[SourceKey, SourceTaskSpec] = {
    "eia": SourceTaskSpec(
        pipeline_name="eia_generation",
        dataset_name="generation",
        raw_table=raw_generation_table,
        clean_table=generation_table,
        conflict_columns=("source_name", "respondent", "fuel_type", "metric_type", "observed_at"),
        update_columns=("source_record_id", "respondent_name", "measurement_value", "measurement_unit"),
        transform_fn=transform_generation_records,
    ),
    "weather": SourceTaskSpec(
        pipeline_name="nws_weather",
        dataset_name="weather",
        raw_table=raw_weather_table,
        clean_table=weather_table,
        conflict_columns=("source_name", "station_id", "metric_name", "observed_at"),
        update_columns=("source_record_id", "measurement_value", "measurement_unit", "text_description"),
        transform_fn=transform_weather_records,
    ),
    "usgs": SourceTaskSpec(
        pipeline_name="usgs_water",
        dataset_name="water_measurements",
        raw_table=raw_water_data_table,
        clean_table=water_measurements_table,
        conflict_columns=("source_name", "monitoring_location_id", "parameter_code", "observed_at"),
        update_columns=(
            "source_record_id",
            "parameter_name",
            "measurement_value",
            "measurement_unit",
            "approval_status",
            "qualifier",
            "source_last_modified",
        ),
        transform_fn=transform_water_records,
    ),
}


def _extract_for_source(
    source: SourceKey,
    settings: Settings,
    watermark_store: WatermarkStore,
    pipeline_name: str,
    lookback_hours: int,
) -> list[dict[str, Any]]:
    """Fetch raw API payloads for every configured key of the given source."""
    all_raw: list[dict[str, Any]] = []

    if source == "eia":
        with EIAClient(settings.eia_api_key, settings.http_timeout_seconds) as client:
            for respondent in settings.eia_respondents:
                start, end = compute_incremental_window(
                    watermark_store.get_last_observed_at(pipeline_name, respondent),
                    lookback_hours,
                )
                all_raw.extend(extract_eia_raw_records(client, respondent, start, end))
    elif source == "weather":
        with WeatherClient(settings.nws_user_agent, settings.http_timeout_seconds) as client:
            for station_id in settings.weather_stations:
                start, end = compute_incremental_window(
                    watermark_store.get_last_observed_at(pipeline_name, station_id),
                    lookback_hours,
                )
                all_raw.extend(extract_weather_raw_records(client, station_id, start, end))
    elif source == "usgs":
        with USGSClient(settings.usgs_api_key, settings.http_timeout_seconds) as client:
            for location_id in settings.usgs_locations:
                start, end = compute_incremental_window(
                    watermark_store.get_last_observed_at(pipeline_name, location_id),
                    lookback_hours,
                )
                all_raw.extend(
                    extract_usgs_raw_records(
                        client, location_id, settings.usgs_parameters, start, end
                    )
                )
    return all_raw


def _source_keys_for(source: SourceKey, settings: Settings) -> tuple[str, ...]:
    if source == "eia":
        return settings.eia_respondents
    if source == "weather":
        return settings.weather_stations
    return settings.usgs_locations


def _group_by_source_key(source: SourceKey, records: Sequence[dict[str, Any]]) -> dict[str, list[dict[str, Any]]]:
    key_field = {
        "eia": "respondent",
        "weather": "station_id",
        "usgs": "monitoring_location_id",
    }[source]
    grouped: dict[str, list[dict[str, Any]]] = {}
    for record in records:
        grouped.setdefault(str(record[key_field]), []).append(record)
    return grouped


def check_pipeline_prerequisites() -> dict[str, Any]:
    """Verify PostgreSQL connectivity and log credential readiness before DAG tasks run."""
    settings = get_settings()
    setup_logging(settings.log_level)
    engine = create_db_engine(settings.database_url)
    try:
        report = check_health(engine, settings)
        if not report.database_ok:
            raise RuntimeError("PostgreSQL health check failed.")
        logger.info(
            "Prerequisites OK (db=%s, eia_key=%s, usgs_key=%s)",
            report.database_ok,
            report.eia_key_configured,
            report.usgs_key_configured,
        )
        return {
            "database_ok": report.database_ok,
            "eia_key_configured": report.eia_key_configured,
            "usgs_key_configured": report.usgs_key_configured,
        }
    finally:
        engine.dispose()


def extract_source_to_raw(source: SourceKey, lookback_hours: int | None = None) -> dict[str, Any]:
    """Stage 1 (Airflow Extract task): fetch API data and load raw_* PostgreSQL table."""
    settings = get_settings()
    setup_logging(settings.log_level)
    spec = _SOURCE_SPECS[source]
    window_hours = lookback_hours or settings.default_lookback_hours
    batch_started_utc = datetime.now(timezone.utc) - timedelta(minutes=1)

    engine = create_db_engine(settings.database_url)
    try:
        watermark_store = WatermarkStore(engine)
        for key in _source_keys_for(source, settings):
            watermark_store.mark_running(spec.pipeline_name, key)

        raw_records = _extract_for_source(
            source, settings, watermark_store, spec.pipeline_name, window_hours
        )
        raw_inserted = insert_raw_records(engine, spec.raw_table, raw_records)
        logger.info(
            "Airflow Extract [%s]: fetched=%s, newly_inserted=%s",
            source,
            len(raw_records),
            raw_inserted,
        )
        return {
            "source": source,
            "raw_fetched": len(raw_records),
            "raw_inserted": raw_inserted,
            "since_ingested_at": batch_started_utc.isoformat(),
        }
    except Exception as exc:
        watermark_store = WatermarkStore(engine)
        for key in _source_keys_for(source, settings):
            watermark_store.mark_failed(spec.pipeline_name, key, str(exc))
        raise
    finally:
        engine.dispose()


def transform_source_from_raw(
    source: SourceKey,
    since_ingested_at: str | None = None,
    lookback_hours: int = 2,
) -> dict[str, Any]:
    """Stage 2 (Airflow Transform task): read raw_* rows, run Pandas + validation, upsert clean table."""
    settings = get_settings()
    setup_logging(settings.log_level)
    spec = _SOURCE_SPECS[source]

    since_dt = (
        datetime.fromisoformat(since_ingested_at)
        if since_ingested_at
        else datetime.now(timezone.utc) - timedelta(hours=lookback_hours)
    )

    engine = create_db_engine(settings.database_url)
    try:
        watermark_store = WatermarkStore(engine)
        raw_rows = fetch_raw_records_since(engine, spec.raw_table, since_dt)
        transformed = spec.transform_fn(raw_rows)
        validation = validate_records(spec.dataset_name, transformed)

        if validation.rejected_count:
            logger.warning(
                "Airflow Transform [%s]: rejected %s records (%s)",
                source,
                validation.rejected_count,
                validation.rejection_reasons[0],
            )

        clean_loaded = upsert_clean_records(
            engine=engine,
            table=spec.clean_table,
            records=validation.valid_records,
            conflict_columns=spec.conflict_columns,
            update_columns=spec.update_columns,
        )

        grouped_valid = _group_by_source_key(source, validation.valid_records)
        for key in _source_keys_for(source, settings):
            key_rows = grouped_valid.get(key, [])
            latest_obs = max((row["observed_at"] for row in key_rows), default=None)
            watermark_store.mark_success(spec.pipeline_name, key, latest_obs, len(key_rows))

        logger.info(
            "Airflow Transform [%s]: raw_read=%s, clean_upserted=%s, rejected=%s",
            source,
            len(raw_rows),
            clean_loaded,
            validation.rejected_count,
        )
        return {
            "source": source,
            "raw_read": len(raw_rows),
            "clean_loaded": clean_loaded,
            "rejected_count": validation.rejected_count,
        }
    except Exception as exc:
        watermark_store = WatermarkStore(engine)
        for key in _source_keys_for(source, settings):
            watermark_store.mark_failed(spec.pipeline_name, key, str(exc))
        raise
    finally:
        engine.dispose()


def verify_pipeline_counts() -> dict[str, int]:
    """Log final PostgreSQL row counts across all raw, clean, and metadata tables."""
    settings = get_settings()
    setup_logging(settings.log_level)
    engine = create_db_engine(settings.database_url)
    try:
        counts = get_table_counts(engine)
        logger.info("Final PostgreSQL table counts: %s", counts)
        return counts
    finally:
        engine.dispose()
