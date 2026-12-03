-- =============================================================================
-- Clean Analytics Tables (Phase 1)
-- Purpose: Typed, validated, UTC-standardized, and deduplicated records ready
--          for SQL queries, joins, and downstream analytics.
-- =============================================================================

-- 1. Clean Electricity Generation & Demand (EIA API v2)
CREATE TABLE IF NOT EXISTS generation (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    source_name TEXT NOT NULL DEFAULT 'eia',
    source_record_id TEXT NOT NULL,
    respondent TEXT NOT NULL,
    respondent_name TEXT,
    fuel_type TEXT NOT NULL,
    metric_type TEXT NOT NULL,
    observed_at TIMESTAMPTZ NOT NULL,
    measurement_value NUMERIC(14, 4) NOT NULL,
    measurement_unit TEXT NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_generation_natural_key
        UNIQUE (source_name, respondent, fuel_type, metric_type, observed_at)
);

-- 2. Clean Weather Observations (National Weather Service API)
CREATE TABLE IF NOT EXISTS weather (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    source_name TEXT NOT NULL DEFAULT 'nws',
    source_record_id TEXT NOT NULL,
    station_id TEXT NOT NULL,
    metric_name TEXT NOT NULL,
    observed_at TIMESTAMPTZ NOT NULL,
    measurement_value NUMERIC(12, 4) NOT NULL,
    measurement_unit TEXT NOT NULL,
    text_description TEXT,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_weather_natural_key
        UNIQUE (source_name, station_id, metric_name, observed_at)
);

-- 3. Clean Hydropower Water Measurements (USGS Water Data OGC API)
CREATE TABLE IF NOT EXISTS water_measurements (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    source_name TEXT NOT NULL DEFAULT 'usgs',
    source_record_id TEXT NOT NULL,
    monitoring_location_id TEXT NOT NULL,
    parameter_code TEXT NOT NULL,
    parameter_name TEXT NOT NULL,
    observed_at TIMESTAMPTZ NOT NULL,
    measurement_value NUMERIC(14, 4) NOT NULL,
    measurement_unit TEXT NOT NULL,
    approval_status TEXT NOT NULL,
    qualifier TEXT,
    source_last_modified TIMESTAMPTZ,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_water_natural_key
        UNIQUE (source_name, monitoring_location_id, parameter_code, observed_at)
);
