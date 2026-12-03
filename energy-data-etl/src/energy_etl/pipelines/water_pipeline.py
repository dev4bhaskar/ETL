"""USGS Water Data OGC API streamflow and gage height ETL pipeline."""

from __future__ import annotations

from sqlalchemy import Engine

from energy_etl.config.settings import Settings
from energy_etl.database.models import raw_water_data_table, water_measurements_table
from energy_etl.pipelines import PipelineResult, execute_source_pipeline
from energy_etl.sources.usgs.client import USGSClient
from energy_etl.sources.usgs.extractor import extract_usgs_raw_records
from energy_etl.transformations.water import transform_water_records

PIPELINE_NAME = "usgs_water"


def run_water_pipeline(
    engine: Engine,
    settings: Settings,
    lookback_hours: int | None = None,
) -> list[PipelineResult]:
    """Run the USGS water measurements ETL pipeline for all configured stream gauges."""
    results: list[PipelineResult] = []
    window_hours = lookback_hours or settings.default_lookback_hours

    with USGSClient(
        api_key=settings.usgs_api_key,
        timeout_seconds=settings.http_timeout_seconds,
    ) as client:
        for location_id in settings.usgs_locations:
            result = execute_source_pipeline(
                engine=engine,
                pipeline_name=PIPELINE_NAME,
                source_key=location_id,
                dataset_name="water_measurements",
                raw_table=raw_water_data_table,
                clean_table=water_measurements_table,
                conflict_columns=("source_name", "monitoring_location_id", "parameter_code", "observed_at"),
                update_columns=(
                    "source_record_id",
                    "parameter_name",
                    "measurement_value",
                    "measurement_unit",
                    "approval_status",
                    "qualifier",
                    "source_last_modified",
                ),
                lookback_hours=window_hours,
                extract_fn=lambda start, end, loc=location_id: extract_usgs_raw_records(
                    client=client,
                    monitoring_location_id=loc,
                    parameter_codes=settings.usgs_parameters,
                    start=start,
                    end=end,
                ),
                transform_fn=transform_water_records,
            )
            results.append(result)

    return results
