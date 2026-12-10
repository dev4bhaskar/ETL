"""Read/query repositories for inspecting ETL tables and replaying raw data."""

from __future__ import annotations

from datetime import datetime
from typing import Any

from sqlalchemy import Engine, Table, func, select

from energy_etl.database.models import (
    etl_watermarks_table,
    generation_table,
    raw_generation_table,
    raw_water_data_table,
    raw_weather_table,
    water_measurements_table,
    weather_table,
)

ALL_TABLES: dict[str, Table] = {
    "raw_generation": raw_generation_table,
    "raw_weather": raw_weather_table,
    "raw_water_data": raw_water_data_table,
    "generation": generation_table,
    "weather": weather_table,
    "water_measurements": water_measurements_table,
    "etl_watermarks": etl_watermarks_table,
}


def get_table_counts(engine: Engine) -> dict[str, int]:
    """Return current row counts for all ETL raw, clean, and metadata tables."""
    counts: dict[str, int] = {}
    with engine.connect() as conn:
        for name, table in ALL_TABLES.items():
            counts[name] = conn.execute(select(func.count()).select_from(table)).scalar_one()
    return counts


def fetch_raw_records_since(
    engine: Engine,
    table: Table,
    since_ingested_at: datetime,
) -> list[dict[str, Any]]:
    """Fetch raw rows ingested at or after since_ingested_at for decoupled transformation."""
    stmt = (
        select(table)
        .where(table.c.ingested_at >= since_ingested_at)
        .order_by(table.c.ingested_at.asc(), table.c.id.asc())
    )
    with engine.connect() as conn:
        rows = conn.execute(stmt).mappings().all()
    return [dict(row) for row in rows]
