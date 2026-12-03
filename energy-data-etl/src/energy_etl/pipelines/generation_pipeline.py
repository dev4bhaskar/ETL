"""EIA electricity generation & demand ETL pipeline."""

from __future__ import annotations

from sqlalchemy import Engine

from energy_etl.config.settings import Settings
from energy_etl.database.models import generation_table, raw_generation_table
from energy_etl.pipelines import PipelineResult, execute_source_pipeline
from energy_etl.sources.eia.client import EIAClient
from energy_etl.sources.eia.extractor import extract_eia_raw_records
from energy_etl.transformations.generation import transform_generation_records

PIPELINE_NAME = "eia_generation"


def run_generation_pipeline(
    engine: Engine,
    settings: Settings,
    lookback_hours: int | None = None,
) -> list[PipelineResult]:
    """Run the EIA generation ETL pipeline for all configured Balancing Authorities."""
    results: list[PipelineResult] = []
    window_hours = lookback_hours or settings.default_lookback_hours

    with EIAClient(
        api_key=settings.eia_api_key,
        timeout_seconds=settings.http_timeout_seconds,
    ) as client:
        for respondent in settings.eia_respondents:
            result = execute_source_pipeline(
                engine=engine,
                pipeline_name=PIPELINE_NAME,
                source_key=respondent,
                dataset_name="generation",
                raw_table=raw_generation_table,
                clean_table=generation_table,
                conflict_columns=("source_name", "respondent", "fuel_type", "metric_type", "observed_at"),
                update_columns=("source_record_id", "respondent_name", "measurement_value", "measurement_unit"),
                lookback_hours=window_hours,
                extract_fn=lambda start, end, r=respondent: extract_eia_raw_records(
                    client=client,
                    respondent=r,
                    start=start,
                    end=end,
                ),
                transform_fn=transform_generation_records,
            )
            results.append(result)

    return results
