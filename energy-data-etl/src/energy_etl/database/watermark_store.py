"""Watermark persistence for incremental pipeline extraction."""

from __future__ import annotations

from datetime import datetime, timezone

from sqlalchemy import Engine, func, select
from sqlalchemy.dialects.postgresql import insert

from energy_etl.database.models import etl_watermarks_table


class WatermarkStore:
    """Reads and updates per-source observation watermarks in etl_watermarks."""

    def __init__(self, engine: Engine) -> None:
        self.engine = engine

    def get_last_observed_at(self, pipeline_name: str, source_key: str) -> datetime | None:
        """Return the newest successfully loaded observation timestamp, if any."""
        stmt = select(etl_watermarks_table.c.last_observed_at).where(
            etl_watermarks_table.c.pipeline_name == pipeline_name,
            etl_watermarks_table.c.source_key == source_key,
        )
        with self.engine.connect() as conn:
            return conn.execute(stmt).scalar_one_or_none()

    def mark_running(self, pipeline_name: str, source_key: str) -> None:
        """Record that a pipeline run has started for a source key."""
        now_utc = datetime.now(timezone.utc)
        stmt = insert(etl_watermarks_table).values(
            pipeline_name=pipeline_name,
            source_key=source_key,
            last_run_at=now_utc,
            last_status="running",
            error_message=None,
        )
        upsert_stmt = stmt.on_conflict_do_update(
            index_elements=["pipeline_name", "source_key"],
            set_={
                "last_run_at": now_utc,
                "last_status": "running",
                "error_message": None,
                "updated_at": func.now(),
            },
        )
        with self.engine.begin() as conn:
            conn.execute(upsert_stmt)

    def mark_success(
        self,
        pipeline_name: str,
        source_key: str,
        last_observed_at: datetime | None,
        records_loaded: int,
    ) -> None:
        """Advance the watermark (never moving backwards) and mark run success."""
        now_utc = datetime.now(timezone.utc)
        existing = self.get_last_observed_at(pipeline_name, source_key)
        effective_observed = last_observed_at
        if existing and (effective_observed is None or existing > effective_observed):
            effective_observed = existing

        stmt = insert(etl_watermarks_table).values(
            pipeline_name=pipeline_name,
            source_key=source_key,
            last_observed_at=effective_observed,
            last_run_at=now_utc,
            last_status="success",
            records_loaded=records_loaded,
            error_message=None,
        )
        upsert_stmt = stmt.on_conflict_do_update(
            index_elements=["pipeline_name", "source_key"],
            set_={
                "last_observed_at": effective_observed,
                "last_run_at": now_utc,
                "last_status": "success",
                "records_loaded": records_loaded,
                "error_message": None,
                "updated_at": func.now(),
            },
        )
        with self.engine.begin() as conn:
            conn.execute(upsert_stmt)

    def mark_failed(self, pipeline_name: str, source_key: str, error_message: str) -> None:
        """Record a failed run without advancing last_observed_at."""
        now_utc = datetime.now(timezone.utc)
        truncated_error = error_message[:2000]
        stmt = insert(etl_watermarks_table).values(
            pipeline_name=pipeline_name,
            source_key=source_key,
            last_run_at=now_utc,
            last_status="failed",
            records_loaded=0,
            error_message=truncated_error,
        )
        upsert_stmt = stmt.on_conflict_do_update(
            index_elements=["pipeline_name", "source_key"],
            set_={
                "last_run_at": now_utc,
                "last_status": "failed",
                "records_loaded": 0,
                "error_message": truncated_error,
                "updated_at": func.now(),
            },
        )
        with self.engine.begin() as conn:
            conn.execute(upsert_stmt)
