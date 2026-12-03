-- =============================================================================
-- Performance Indexes (Phase 1)
-- Purpose: Speed up time-range queries, station/region filters, and status
--          lookups (such as re-checking Provisional USGS water records).
-- =============================================================================

-- Raw table indexes
CREATE INDEX IF NOT EXISTS idx_raw_generation_observed_at
    ON raw_generation (observed_at DESC);

CREATE INDEX IF NOT EXISTS idx_raw_generation_ingested_at
    ON raw_generation (ingested_at DESC);

CREATE INDEX IF NOT EXISTS idx_raw_weather_station_observed
    ON raw_weather (station_id, observed_at DESC);

CREATE INDEX IF NOT EXISTS idx_raw_water_location_observed
    ON raw_water_data (monitoring_location_id, observed_at DESC);

-- Clean table indexes
CREATE INDEX IF NOT EXISTS idx_generation_respondent_observed
    ON generation (respondent, observed_at DESC);

CREATE INDEX IF NOT EXISTS idx_generation_fuel_observed
    ON generation (fuel_type, observed_at DESC);

CREATE INDEX IF NOT EXISTS idx_weather_station_observed
    ON weather (station_id, observed_at DESC);

CREATE INDEX IF NOT EXISTS idx_water_location_param_observed
    ON water_measurements (monitoring_location_id, parameter_code, observed_at DESC);

CREATE INDEX IF NOT EXISTS idx_water_approval_status
    ON water_measurements (approval_status, observed_at DESC);
