"""Apache Airflow DAG orchestrating EIA, NWS Weather, and USGS Water ETL pipelines."""

from __future__ import annotations

from datetime import datetime, timedelta
from typing import Any

from airflow import DAG

try:
    from airflow.providers.standard.operators.python import PythonOperator
except ImportError:  # Fallback for Airflow 2.x
    from airflow.operators.python import PythonOperator

from energy_etl.execution.scheduler import (
    SourceKey,
    check_pipeline_prerequisites,
    extract_source_to_raw,
    transform_source_from_raw,
    verify_pipeline_counts,
)


def _run_transform(source: SourceKey, extract_task_id: str, **context: Any) -> dict[str, Any]:
    """Pull extract window metadata via XCom and transform raw_* -> clean tables."""
    ti = context["ti"]
    extract_meta = ti.xcom_pull(task_ids=extract_task_id) or {}
    return transform_source_from_raw(
        source=source,
        since_ingested_at=extract_meta.get("since_ingested_at"),
    )


default_args = {
    "owner": "energy-data-etl",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="energy_etl_pipeline",
    description="Multi-source ETL (every 2 days at 10:00 AM IST): EIA generation, NWS weather, and USGS water data",
    default_args=default_args,
    start_date=datetime(2026, 12, 1),
    schedule="30 4 */2 * *",  # 04:30 UTC = 10:00 AM IST, every 2 days
    catchup=False,
    max_active_runs=1,
    tags=["energy", "etl", "postgresql"],
) as dag:
    check_prerequisites = PythonOperator(
        task_id="check_prerequisites",
        python_callable=check_pipeline_prerequisites,
    )

    extract_eia_raw = PythonOperator(
        task_id="extract_eia_raw",
        python_callable=extract_source_to_raw,
        op_kwargs={"source": "eia"},
    )
    transform_eia_clean = PythonOperator(
        task_id="transform_eia_clean",
        python_callable=_run_transform,
        op_kwargs={"source": "eia", "extract_task_id": "extract_eia_raw"},
    )

    extract_weather_raw = PythonOperator(
        task_id="extract_weather_raw",
        python_callable=extract_source_to_raw,
        op_kwargs={"source": "weather"},
    )
    transform_weather_clean = PythonOperator(
        task_id="transform_weather_clean",
        python_callable=_run_transform,
        op_kwargs={"source": "weather", "extract_task_id": "extract_weather_raw"},
    )

    extract_usgs_raw = PythonOperator(
        task_id="extract_usgs_raw",
        python_callable=extract_source_to_raw,
        op_kwargs={"source": "usgs"},
    )
    transform_usgs_clean = PythonOperator(
        task_id="transform_usgs_clean",
        python_callable=_run_transform,
        op_kwargs={"source": "usgs", "extract_task_id": "extract_usgs_raw"},
    )

    verify_counts = PythonOperator(
        task_id="verify_table_counts",
        python_callable=verify_pipeline_counts,
    )

    check_prerequisites >> extract_eia_raw >> transform_eia_clean >> verify_counts
    check_prerequisites >> extract_weather_raw >> transform_weather_clean >> verify_counts
    check_prerequisites >> extract_usgs_raw >> transform_usgs_clean >> verify_counts
