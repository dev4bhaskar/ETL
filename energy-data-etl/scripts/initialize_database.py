"""Apply Phase 1 SQL schema files idempotently against DATABASE_URL."""

from __future__ import annotations

from pathlib import Path

import psycopg

from energy_etl.config.settings import PROJECT_ROOT, get_settings

SQL_FILES: tuple[Path, ...] = (
    PROJECT_ROOT / "sql" / "schemas" / "raw.sql",
    PROJECT_ROOT / "sql" / "schemas" / "clean.sql",
    PROJECT_ROOT / "sql" / "indexes.sql",
    PROJECT_ROOT / "sql" / "metadata.sql",
)


def initialize_database() -> None:
    """Execute all schema, index, and metadata SQL scripts in order."""
    settings = get_settings()
    # psycopg.connect expects 'postgresql://...' without '+psycopg'.
    dsn = settings.database_url.replace("postgresql+psycopg://", "postgresql://", 1)

    with psycopg.connect(dsn) as conn:
        with conn.cursor() as cur:
            for sql_path in SQL_FILES:
                cur.execute(sql_path.read_text(encoding="utf-8"))
        conn.commit()
    print("Database schemas, indexes, and metadata initialized successfully.")


if __name__ == "__main__":
    initialize_database()
