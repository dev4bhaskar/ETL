"""Idempotent PostgreSQL bulk insert and upsert helpers."""

from __future__ import annotations

from collections.abc import Iterable, Sequence
from typing import Any

from sqlalchemy import Engine, Table, func
from sqlalchemy.dialects.postgresql import insert


def _chunk_rows(rows: Sequence[dict[str, Any]], chunk_size: int) -> Iterable[Sequence[dict[str, Any]]]:
    for start in range(0, len(rows), chunk_size):
        yield rows[start : start + chunk_size]


def insert_raw_records(
    engine: Engine,
    table: Table,
    records: Sequence[dict[str, Any]],
    chunk_size: int = 500,
) -> int:
    """Insert raw JSON payloads, skipping exact (source_record_id, payload_hash) duplicates."""
    if not records:
        return 0

    inserted = 0
    with engine.begin() as conn:
        for batch in _chunk_rows(records, chunk_size):
            stmt = (
                insert(table)
                .values(list(batch))
                .on_conflict_do_nothing(index_elements=["source_record_id", "payload_hash"])
                .returning(table.c.id)
            )
            inserted += len(conn.execute(stmt).scalars().all())
    return inserted


def upsert_clean_records(
    engine: Engine,
    table: Table,
    records: Sequence[dict[str, Any]],
    conflict_columns: Sequence[str],
    update_columns: Sequence[str],
    chunk_size: int = 500,
) -> int:
    """Upsert clean records into PostgreSQL using natural-key conflict resolution."""
    if not records:
        return 0

    affected = 0
    with engine.begin() as conn:
        for batch in _chunk_rows(records, chunk_size):
            stmt = insert(table).values(list(batch))
            update_mapping: dict[str, Any] = {
                col: getattr(stmt.excluded, col) for col in update_columns
            }
            update_mapping["updated_at"] = func.now()

            upsert_stmt = (
                stmt.on_conflict_do_update(
                    index_elements=list(conflict_columns),
                    set_=update_mapping,
                )
                .returning(table.c.id)
            )
            affected += len(conn.execute(upsert_stmt).scalars().all())
    return affected
