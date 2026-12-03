-- =============================================================================
-- Raw Landing Tables (Phase 1)
-- Purpose: Store exact, unmodified JSON payloads from each public API along
--          with ingestion metadata so transformations can always be replayed.
-- =============================================================================

-- 1. Raw EIA Electricity Generation & Demand Payloads
CREATE TABLE IF NOT EXISTS raw_generation (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    source_name TEXT NOT NULL DEFAULT 'eia',
    source_record_id TEXT NOT NULL,
    endpoint TEXT NOT NULL,
    observed_at TIMESTAMPTZ,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    payload_hash TEXT NOT NULL,
    raw_payload JSONB NOT NULL,
    CONSTRAINT uq_raw_generation_record_hash UNIQUE (source_record_id, payload_hash)
);

-- 2. Raw National Weather Service (NWS) Station Observations
CREATE TABLE IF NOT EXISTS raw_weather (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    source_name TEXT NOT NULL DEFAULT 'nws',
    source_record_id TEXT NOT NULL,
    station_id TEXT NOT NULL,
    observed_at TIMESTAMPTZ,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    payload_hash TEXT NOT NULL,
    raw_payload JSONB NOT NULL,
    CONSTRAINT uq_raw_weather_record_hash UNIQUE (source_record_id, payload_hash)
);

-- 3. Raw USGS Water Data OGC API Streamflow & Gage Height Features
CREATE TABLE IF NOT EXISTS raw_water_data (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    source_name TEXT NOT NULL DEFAULT 'usgs',
    source_record_id TEXT NOT NULL,
    monitoring_location_id TEXT NOT NULL,
    observed_at TIMESTAMPTZ,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    payload_hash TEXT NOT NULL,
    raw_payload JSONB NOT NULL,
    CONSTRAINT uq_raw_water_record_hash UNIQUE (source_record_id, payload_hash)
);
