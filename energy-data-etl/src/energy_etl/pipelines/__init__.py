"""Shared pipeline execution helper with watermark tracking and idempotent loading."""

from __future__ import annotations

from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any

from sqlalchemy import Engine, Table

from energy_etl.config.logging_config import get_logger
from energy_etl.database.bulk_loader import insert_raw_records, upsert_clean_records
from energy_etl.database.watermark_store import WatermarkStore
from energy_etl.validation.quality_checks import validate_records

logger = get_logger(__name__)


@dataclass(frozen=True)
class PipelineResult:
    """Summary metrics returned after running one source key through an ETL pipeline."""

    pipeline_name: str
    source_key: str
    raw_extracted: int
    raw_inserted: int
    clean_loaded: int
    rejected_count: int
    latest_observed_at: datetime | None


def compute_incremental_window(
    last_observed_at: datetime | None,
    lookback_hours: int,
    now_utc: datetime | None = None,
) -> tuple[datetime, datetime]:
    """Compute [start, end] UTC window with overlap to catch upstream data revisions."""
    end_utc = now_utc or datetime.now(timezone.utc)
    if last_observed_at is not None:
        start_utc = last_observed_at.astimezone(timezone.utc) - timedelta(hours=lookback_hours)
    else:
        start_utc = end_utc - timedelta(hours=lookback_hours)
    return start_utc, end_utc


def execute_source_pipeline(
    *,
    engine: Engine,
    pipeline_name: str,
    source_key: str,
    dataset_name: str,
    raw_table: Table,
    clean_table: Table,
    conflict_columns: Sequence[str],
    update_columns: Sequence[str],
    lookback_hours: int,
    extract_fn: Callable[[datetime, datetime], list[dict[str, Any]]],
    transform_fn: Callable[[Sequence[dict[str, Any]]], list[dict[str, Any]]],
) -> PipelineResult:
    """Run Extract -> Raw Load -> Transform -> Validate -> Clean Upsert for one key."""
    watermark_store = WatermarkStore(engine)
    last_observed = watermark_store.get_last_observed_at(pipeline_name, source_key)
    start_utc, end_utc = compute_incremental_window(last_observed, lookback_hours)

    watermark_store.mark_running(pipeline_name, source_key)
    try:
        logger.info(
            "Starting %s [%s] window %s -> %s",
            pipeline_name,
            source_key,
            start_utc.isoformat(),
            end_utc.isoformat(),
        )
        raw_records = extract_fn(start_utc, end_utc)
        raw_inserted = insert_raw_records(engine, raw_table, raw_records)

        transformed = transform_fn(raw_records)
        validation = validate_records(dataset_name, transformed)
        if validation.rejected_count:
            logger.warning(
                "%s [%s] rejected %s records (first reason: %s)",
                pipeline_name,
                source_key,
                validation.rejected_count,
                validation.rejection_reasons[0],
            )

        clean_loaded = upsert_clean_records(
            engine=engine,
            table=clean_table,
            records=validation.valid_records,
            conflict_columns=conflict_columns,
            update_columns=update_columns,
        )

        latest_obs = max(
            (rec["observed_at"] for rec in validation.valid_records),
            default=last_observed,
        )
        watermark_store.mark_success(pipeline_name, source_key, latest_obs, clean_loaded)

        logger.info(
            "Finished %s [%s]: raw=%s (new=%s), clean_upserted=%s, rejected=%s",
            pipeline_name,
            source_key,
            len(raw_records),
            raw_inserted,
            clean_loaded,
            validation.rejected_count,
        )
        return PipelineResult(
            pipeline_name=pipeline_name,
            source_key=source_key,
            raw_extracted=len(raw_records),
            raw_inserted=raw_inserted,
            clean_loaded=clean_loaded,
            rejected_count=validation.rejected_count,
            latest_observed_at=latest_obs,
        )
    except Exception as exc:
        watermark_store.mark_failed(pipeline_name, source_key, str(exc))
        logger.exception("Pipeline %s [%s] failed: %s", pipeline_name, source_key, exc)
        raise
