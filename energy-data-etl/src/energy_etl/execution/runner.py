"""Pipeline runner coordinating one or all ETL sources in Python."""

from __future__ import annotations

from collections.abc import Callable
from typing import Literal

from sqlalchemy import Engine

from energy_etl.config.logging_config import get_logger
from energy_etl.config.settings import Settings, get_settings
from energy_etl.database.connection import create_db_engine
from energy_etl.pipelines import PipelineResult
from energy_etl.pipelines.generation_pipeline import run_generation_pipeline
from energy_etl.pipelines.water_pipeline import run_water_pipeline
from energy_etl.pipelines.weather_pipeline import run_weather_pipeline

logger = get_logger(__name__)

SourceName = Literal["eia", "weather", "usgs", "all"]
PipelineRunnerFn = Callable[[Engine, Settings, int | None], list[PipelineResult]]

_PIPELINE_DISPATCH: dict[str, PipelineRunnerFn] = {
    "eia": run_generation_pipeline,
    "weather": run_weather_pipeline,
    "usgs": run_water_pipeline,
}


def run_pipelines(
    source: SourceName = "all",
    lookback_hours: int | None = None,
    settings: Settings | None = None,
    engine: Engine | None = None,
) -> list[PipelineResult]:
    """Execute the requested ETL pipeline(s) and return per-source summaries."""
    active_settings = settings or get_settings()
    owns_engine = engine is None
    active_engine = engine or create_db_engine(active_settings.database_url)

    selected_keys = list(_PIPELINE_DISPATCH.keys()) if source == "all" else [source]
    all_results: list[PipelineResult] = []

    try:
        for key in selected_keys:
            runner = _PIPELINE_DISPATCH.get(key)
            if runner is None:
                raise ValueError(f"Unsupported pipeline source '{key}'.")
            logger.info("Executing '%s' pipeline...", key)
            all_results.extend(runner(active_engine, active_settings, lookback_hours))
    finally:
        if owns_engine:
            active_engine.dispose()

    return all_results
