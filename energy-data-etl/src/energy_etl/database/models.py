"""SQLAlchemy Core table definitions matching sql/schemas/*.sql and sql/metadata.sql."""

from sqlalchemy import (
    BigInteger,
    CheckConstraint,
    Column,
    DateTime,
    Integer,
    MetaData,
    Numeric,
    Table,
    Text,
    UniqueConstraint,
    func,
)
from sqlalchemy.dialects.postgresql import JSONB

metadata = MetaData()

raw_generation_table = Table(
    "raw_generation",
    metadata,
    Column("id", BigInteger, primary_key=True),
    Column("source_name", Text, nullable=False, server_default="eia"),
    Column("source_record_id", Text, nullable=False),
    Column("endpoint", Text, nullable=False),
    Column("observed_at", DateTime(timezone=True), nullable=True),
    Column("ingested_at", DateTime(timezone=True), nullable=False, server_default=func.now()),
    Column("payload_hash", Text, nullable=False),
    Column("raw_payload", JSONB, nullable=False),
    UniqueConstraint("source_record_id", "payload_hash", name="uq_raw_generation_record_hash"),
)

raw_weather_table = Table(
    "raw_weather",
    metadata,
    Column("id", BigInteger, primary_key=True),
    Column("source_name", Text, nullable=False, server_default="nws"),
    Column("source_record_id", Text, nullable=False),
    Column("station_id", Text, nullable=False),
    Column("observed_at", DateTime(timezone=True), nullable=True),
    Column("ingested_at", DateTime(timezone=True), nullable=False, server_default=func.now()),
    Column("payload_hash", Text, nullable=False),
    Column("raw_payload", JSONB, nullable=False),
    UniqueConstraint("source_record_id", "payload_hash", name="uq_raw_weather_record_hash"),
)

raw_water_data_table = Table(
    "raw_water_data",
    metadata,
    Column("id", BigInteger, primary_key=True),
    Column("source_name", Text, nullable=False, server_default="usgs"),
    Column("source_record_id", Text, nullable=False),
    Column("monitoring_location_id", Text, nullable=False),
    Column("observed_at", DateTime(timezone=True), nullable=True),
    Column("ingested_at", DateTime(timezone=True), nullable=False, server_default=func.now()),
    Column("payload_hash", Text, nullable=False),
    Column("raw_payload", JSONB, nullable=False),
    UniqueConstraint("source_record_id", "payload_hash", name="uq_raw_water_record_hash"),
)

generation_table = Table(
    "generation",
    metadata,
    Column("id", BigInteger, primary_key=True),
    Column("source_name", Text, nullable=False, server_default="eia"),
    Column("source_record_id", Text, nullable=False),
    Column("respondent", Text, nullable=False),
    Column("respondent_name", Text, nullable=True),
    Column("fuel_type", Text, nullable=False),
    Column("metric_type", Text, nullable=False),
    Column("observed_at", DateTime(timezone=True), nullable=False),
    Column("measurement_value", Numeric(14, 4), nullable=False),
    Column("measurement_unit", Text, nullable=False),
    Column("ingested_at", DateTime(timezone=True), nullable=False, server_default=func.now()),
    Column("updated_at", DateTime(timezone=True), nullable=False, server_default=func.now()),
    UniqueConstraint(
        "source_name",
        "respondent",
        "fuel_type",
        "metric_type",
        "observed_at",
        name="uq_generation_natural_key",
    ),
)

weather_table = Table(
    "weather",
    metadata,
    Column("id", BigInteger, primary_key=True),
    Column("source_name", Text, nullable=False, server_default="nws"),
    Column("source_record_id", Text, nullable=False),
    Column("station_id", Text, nullable=False),
    Column("metric_name", Text, nullable=False),
    Column("observed_at", DateTime(timezone=True), nullable=False),
    Column("measurement_value", Numeric(12, 4), nullable=False),
    Column("measurement_unit", Text, nullable=False),
    Column("text_description", Text, nullable=True),
    Column("ingested_at", DateTime(timezone=True), nullable=False, server_default=func.now()),
    Column("updated_at", DateTime(timezone=True), nullable=False, server_default=func.now()),
    UniqueConstraint(
        "source_name",
        "station_id",
        "metric_name",
        "observed_at",
        name="uq_weather_natural_key",
    ),
)

water_measurements_table = Table(
    "water_measurements",
    metadata,
    Column("id", BigInteger, primary_key=True),
    Column("source_name", Text, nullable=False, server_default="usgs"),
    Column("source_record_id", Text, nullable=False),
    Column("monitoring_location_id", Text, nullable=False),
    Column("parameter_code", Text, nullable=False),
    Column("parameter_name", Text, nullable=False),
    Column("observed_at", DateTime(timezone=True), nullable=False),
    Column("measurement_value", Numeric(14, 4), nullable=False),
    Column("measurement_unit", Text, nullable=False),
    Column("approval_status", Text, nullable=False),
    Column("qualifier", Text, nullable=True),
    Column("source_last_modified", DateTime(timezone=True), nullable=True),
    Column("ingested_at", DateTime(timezone=True), nullable=False, server_default=func.now()),
    Column("updated_at", DateTime(timezone=True), nullable=False, server_default=func.now()),
    UniqueConstraint(
        "source_name",
        "monitoring_location_id",
        "parameter_code",
        "observed_at",
        name="uq_water_natural_key",
    ),
)

etl_watermarks_table = Table(
    "etl_watermarks",
    metadata,
    Column("id", BigInteger, primary_key=True),
    Column("pipeline_name", Text, nullable=False),
    Column("source_key", Text, nullable=False),
    Column("last_observed_at", DateTime(timezone=True), nullable=True),
    Column("last_run_at", DateTime(timezone=True), nullable=False, server_default=func.now()),
    Column("last_status", Text, nullable=False, server_default="pending"),
    Column("records_loaded", Integer, nullable=False, server_default="0"),
    Column("error_message", Text, nullable=True),
    Column("updated_at", DateTime(timezone=True), nullable=False, server_default=func.now()),
    UniqueConstraint("pipeline_name", "source_key", name="uq_etl_watermarks_pipeline_source"),
    CheckConstraint(
        "last_status IN ('pending', 'running', 'success', 'failed')",
        name="chk_etl_watermarks_status",
    ),
)
