"""PostgreSQL connection helper and Phase 1 verification entrypoint."""

from contextlib import contextmanager
from typing import Iterator

from sqlalchemy import Connection, Engine, create_engine, text

from energy_etl.config.settings import get_settings


def create_db_engine(database_url: str | None = None) -> Engine:
    """Create a SQLAlchemy Engine with pre-ping enabled for connection health."""
    url = database_url or get_settings().database_url
    return create_engine(url, pool_pre_ping=True)


@contextmanager
def get_connection(engine: Engine) -> Iterator[Connection]:
    """Yield a transactional database connection and commit or rollback safely."""
    with engine.begin() as conn:
        yield conn


def verify_connection() -> None:
    """Connect to PostgreSQL, run a simple query, and close resources safely."""
    engine = create_db_engine()
    try:
        with engine.connect() as conn:
            db_info = conn.execute(
                text("SELECT current_database(), current_user, version();")
            ).one()
            tables = conn.execute(
                text(
                    """
                    SELECT table_name
                    FROM information_schema.tables
                    WHERE table_schema = 'public'
                    ORDER BY table_name;
                    """
                )
            ).scalars().all()

        print("PostgreSQL connection successful!")
        print(f"Database : {db_info[0]}")
        print(f"User     : {db_info[1]}")
        print(f"Version  : {db_info[2]}")
        print(f"Tables   : {', '.join(tables)}")
    finally:
        engine.dispose()
        print("Connection closed safely.")


if __name__ == "__main__":
    verify_connection()
