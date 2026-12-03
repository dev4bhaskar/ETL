"""Database and configuration health checks."""

from __future__ import annotations

from dataclasses import dataclass

from sqlalchemy import Engine, text

from energy_etl.config.settings import Settings


@dataclass(frozen=True)
class HealthReport:
    """Snapshot of local database connectivity and API credential readiness."""

    database_ok: bool
    eia_key_configured: bool
    usgs_key_configured: bool
    nws_user_agent: str


def check_health(engine: Engine, settings: Settings) -> HealthReport:
    """Verify PostgreSQL connectivity and report configured API credentials."""
    db_ok = False
    with engine.connect() as conn:
        db_ok = conn.execute(text("SELECT 1")).scalar_one() == 1

    return HealthReport(
        database_ok=db_ok,
        eia_key_configured=settings.has_eia_key,
        usgs_key_configured=settings.has_usgs_key,
        nws_user_agent=settings.nws_user_agent,
    )
