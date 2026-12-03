-- =============================================================================
-- ETL Metadata & Watermarks (Phase 1)
-- Purpose: Track the newest successfully loaded observation timestamp
--          ("watermark") per pipeline and region/station for incremental loads.
-- =============================================================================

CREATE TABLE IF NOT EXISTS etl_watermarks (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    pipeline_name TEXT NOT NULL,
    source_key TEXT NOT NULL,
    last_observed_at TIMESTAMPTZ,
    last_run_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    last_status TEXT NOT NULL DEFAULT 'pending',
    records_loaded INTEGER NOT NULL DEFAULT 0,
    error_message TEXT,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_etl_watermarks_pipeline_source UNIQUE (pipeline_name, source_key),
    CONSTRAINT chk_etl_watermarks_status
        CHECK (last_status IN ('pending', 'running', 'success', 'failed'))
);
