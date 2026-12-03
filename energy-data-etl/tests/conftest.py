"""Shared pytest fixtures for unit and integration tests."""

from __future__ import annotations

import pytest
from sqlalchemy import Engine

from energy_etl.config.settings import Settings, get_settings
from energy_etl.database.connection import create_db_engine


@pytest.fixture(scope="session")
def app_settings() -> Settings:
    """Return loaded application settings from .env."""
    return get_settings()


@pytest.fixture(scope="session")
def db_engine(app_settings: Settings) -> Engine:
    """Create a session-scoped SQLAlchemy engine for database integration tests."""
    engine = create_db_engine(app_settings.database_url)
    try:
        yield engine
    finally:
        engine.dispose()
