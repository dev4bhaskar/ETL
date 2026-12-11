# Energy Data ETL Pipeline (`energy-data-etl`)

A production-structured, idempotent **Python + PostgreSQL + Apache Airflow** ETL platform that ingests, normalizes, validates, and stores real-world public energy, weather, and hydrology time-series data from three U.S. government APIs into a layered PostgreSQL warehouse (`raw_*` landing tables -> `clean` analytics tables + `etl_watermarks` metadata).

> **Project location in this repository:** All application source code, SQL schemas, Airflow DAGs, Docker setup, and tests live inside [`energy-data-etl/`](./energy-data-etl/). See also [`energy-data-etl/README.md`](./energy-data-etl/README.md).

---

## Table of Contents

1. [Overview & Key Capabilities](#1-overview--key-capabilities)
2. [High-Level System Architecture Flowchart](#2-high-level-system-architecture-flowchart)
3. [Data Sources & Public API Specifications](#3-data-sources--public-api-specifications)
4. [End-to-End ETL Workflow & Incremental Watermarking](#4-end-to-end-etl-workflow--incremental-watermarking)
5. [Execution Modes & Orchestration Workflows](#5-execution-modes--orchestration-workflows)
   - [Mode A: Standalone Python / CLI Runner](#mode-a-standalone-python--cli-runner)
   - [Mode B: Apache Airflow DAG (`energy_etl_pipeline`)](#mode-b-apache-airflow-dag-energy_etl_pipeline)
6. [PostgreSQL Database Architecture & Schema Diagram](#6-postgresql-database-architecture--schema-diagram)
7. [Transformations & Data Quality Validation Rules](#7-transformations--data-quality-validation-rules)
8. [Repository Structure](#8-repository-structure)
9. [Configuration & Environment Variables](#9-configuration--environment-variables)
10. [Setup, Running & Testing Guide](#10-setup-running--testing-guide)
11. [Monitoring, Health Checks & Raw Replay](#11-monitoring-health-checks--raw-replay)

---

## 1. Overview & Key Capabilities

This pipeline correlates **electricity grid generation & demand** with **surface weather** and **river/hydropower water telemetry** (defaulting to the Pacific Northwest: Balancing Authority `BPAT`, Portland station `KPDX`, and Columbia River USGS gauges `USGS-14105700` & `USGS-14128870`).

Key engineering features:
- **Two-Layer Storage (Raw + Clean):** Preserves exact unmodified API JSON payloads in `raw_*` `JSONB` landing tables so transformations can always be replayed, while loading typed, UTC-standardized, deduplicated records into clean analytics tables.
- **Idempotency at Every Layer:**
  - **Raw layer:** Canonical SHA-256 `payload_hash` + `UNIQUE (source_record_id, payload_hash)` with `ON CONFLICT DO NOTHING` prevents duplicate raw rows while automatically capturing upstream revisions (e.g., USGS `Provisional` -> `Approved` updates).
  - **Clean layer:** Natural-key `UNIQUE` constraints with `ON CONFLICT DO UPDATE` safely update revised measurements and refresh `updated_at`.
- **Watermark-Driven Incremental Extraction:** Tracks `last_observed_at` and run status (`pending`, `running`, `success`, `failed`) per `(pipeline_name, source_key)` in `etl_watermarks`, applying a configurable overlap window (`DEFAULT_LOOKBACK_HOURS`, default `48h`) to catch late-arriving or revised readings.
- **Resilient HTTP Client (`BaseAPIClient`):** Uses `httpx.Client` with configurable timeouts, redirect following, `Retry-After` header support, and exponential backoff (`1.5s * 2^(attempt-1)`, up to 3 attempts) for HTTP `429, 500, 502, 503, 504` and transport errors.
- **Dual Execution Modes:** Run directly via CLI (`python -m energy_etl.main` or `scripts/run_pipeline.py`) or schedule via **Apache Airflow** in Docker (`docker-compose.yml`).

---

## 2. High-Level System Architecture Flowchart

```mermaid
flowchart LR
    subgraph APIs["External Public APIs"]
        EIA["EIA Open Data API v2<br/>api.eia.gov/v2<br/>(Hourly Generation &amp; Demand)"]
        NWS["National Weather Service API<br/>api.weather.gov<br/>(Station Observations GeoJSON)"]
        USGS["USGS Water Data OGC API<br/>api.waterdata.usgs.gov/ogcapi/v1<br/>(Streamflow &amp; Gage Height)"]
    end

    subgraph Extract["Extract Layer (src/energy_etl/sources/)"]
        Base["BaseAPIClient<br/>HTTPX + Retries + Backoff"]
        EC["EIAClient &amp; Extractor"]
        WC["WeatherClient &amp; Extractor"]
        UC["USGSClient &amp; Extractor"]
        EIA --> Base
        NWS --> Base
        USGS --> Base
        Base --> EC & WC & UC
    end

    subgraph RawDB["PostgreSQL Raw Landing Layer"]
        RG[("raw_generation<br/>JSONB + payload_hash")]
        RW[("raw_weather<br/>JSONB + payload_hash")]
        RU[("raw_water_data<br/>JSONB + payload_hash")]
        WM[("etl_watermarks<br/>last_observed_at + status")]
    end

    subgraph Transform["Transform &amp; Validate (Pandas + Quality Checks)"]
        TG["transform_generation_records"]
        TW["transform_weather_records"]
        TU["transform_water_records"]
        VAL["validate_records()<br/>Required Fields + Bounds Rules"]
        TG & TW & TU --> VAL
    end

    subgraph CleanDB["PostgreSQL Clean Analytics Layer"]
        CG[("generation")]
        CW[("weather")]
        CU[("water_measurements")]
    end

    EC -->|"ON CONFLICT DO NOTHING"| RG
    WC -->|"ON CONFLICT DO NOTHING"| RW
    UC -->|"ON CONFLICT DO NOTHING"| RU

    RG --> TG
    RW --> TW
    RU --> TU

    VAL -->|"Valid rows: ON CONFLICT DO UPDATE"| CG & CW & CU
    VAL -.->|"Advance last_observed_at"| WM
```

---

## 3. Data Sources & Public API Specifications

| Source | Client & Extractor | Base URL & Endpoints | Default Scope | Auth / Headers | Pagination |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **EIA API v2** | `EIAClient`<br/>`extract_eia_raw_records` | `https://api.eia.gov/v2`<br/>• `/electricity/rto/fuel-type-data/data/`<br/>• `/electricity/rto/region-data/data/` | Respondent: `BPAT` (Bonneville Power Administration) | `api_key` query param (`EIA_API_KEY`, required) | Offset pagination (`length=5000`) |
| **NWS API** | `WeatherClient`<br/>`extract_weather_raw_records` | `https://api.weather.gov`<br/>• `/stations/{station_id}/observations` | Station: `KPDX` (Portland International Airport) | `User-Agent` header (`NWS_USER_AGENT`) + `Accept: application/geo+json` | Single call (`limit=100`, UTC `start`/`end`) |
| **USGS OGC API** | `USGSClient`<br/>`extract_usgs_raw_records` | `https://api.waterdata.usgs.gov/ogcapi/v1`<br/>• `/collections/continuous/items` | Gauges: `USGS-14105700`, `USGS-14128870`<br/>Params: `00060` (streamflow), `00065` (gage height) | Optional `X-Api-Key` header (`USGS_API_KEY`) + `Accept: application/geo+json` | Offset + `rel=next` link (`limit=1000`) |

---

## 4. End-to-End ETL Workflow & Incremental Watermarking

Every pipeline run follows a deterministic, fault-tolerant sequence for each configured `source_key` (e.g., `BPAT`, `KPDX`, `USGS-14105700`):

```mermaid
sequenceDiagram
    autonumber
    participant Runner as Orchestrator (CLI or Airflow)
    participant WM as WatermarkStore (etl_watermarks)
    participant API as Public API Client
    participant Raw as PostgreSQL raw_* Table
    participant Trans as Pandas Transform &amp; Validation
    participant Clean as PostgreSQL Clean Table

    Runner->>WM: get_last_observed_at(pipeline_name, source_key)
    WM-->>Runner: last_observed_at (or NULL on first run)
    Runner->>Runner: compute_incremental_window(last_observed_at, lookback_hours)
    Note over Runner: start = (last_observed_at or now) - lookback_hours<br/>end = now_utc

    Runner->>WM: mark_running(pipeline_name, source_key)
    Runner->>API: GET records for [start, end]
    API-->>Runner: Raw JSON / GeoJSON items + SHA-256 payload_hash
    Runner->>Raw: insert_raw_records() (chunks of 500, ON CONFLICT DO NOTHING)
    Raw-->>Runner: raw_inserted count

    Runner->>Trans: transform_*_records() -> normalize UTC &amp; numeric, dedupe natural key
    Trans->>Trans: validate_records() -> check required columns &amp; physical bounds
    Trans-->>Runner: ValidationReport(valid_records, rejected_count, rejection_reasons)

    Runner->>Clean: upsert_clean_records() (chunks of 500, ON CONFLICT DO UPDATE)
    Clean-->>Runner: clean_loaded count

    alt Success
        Runner->>WM: mark_success(pipeline_name, source_key, max(observed_at), records_loaded)
        Note over WM: Monotonic: never moves last_observed_at backwards
    else Any Exception
        Runner->>WM: mark_failed(pipeline_name, source_key, error_message[:2000])
        Note over WM: Preserves previous last_observed_at for safe retry
    end
```

### How Incremental Lookback Works
In `compute_incremental_window()` (`src/energy_etl/pipelines/__init__.py`):
- **First run (`last_observed_at is None`):** Queries `[now_utc - lookback_hours, now_utc]`.
- **Subsequent runs:** Queries `[last_observed_at - lookback_hours, now_utc]`.
- This intentional overlap (default `48` hours via `DEFAULT_LOOKBACK_HOURS`) guarantees that delayed EIA hourly postings or USGS `Provisional` -> `Approved` revisions are re-fetched, hashed, and updated without creating duplicates.

---

## 5. Execution Modes & Orchestration Workflows

### Mode A: Standalone Python / CLI Runner

Entrypoint: `energy-data-etl/src/energy_etl/main.py` (or wrapper `energy-data-etl/scripts/run_pipeline.py`).

```mermaid
flowchart TD
    CLI["CLI: python -m energy_etl.main --source all --lookback-hours 48"] --> Settings["get_settings() loads .env &amp; validates DATABASE_URL"]
    Settings --> Log["setup_logging(LOG_LEVEL)"]
    Log --> Run["run_pipelines(source, lookback_hours, settings)"]
    Run --> Engine["create_db_engine(database_url, pool_pre_ping=True)"]
    Engine --> Dispatch{"Select pipelines"}
    Dispatch -->|"eia / all"| E["run_generation_pipeline()"]
    Dispatch -->|"weather / all"| W["run_weather_pipeline()"]
    Dispatch -->|"usgs / all"| U["run_water_pipeline()"]
    E & W & U --> Exec["execute_source_pipeline() per source_key"]
    Exec --> Metrics["summarize_results() -> sources_run, raw_extracted, raw_inserted, clean_loaded, rejected_count"]
    Metrics --> Dispose["engine.dispose() &amp; print summary"]
```

### Mode B: Apache Airflow DAG (`energy_etl_pipeline`)

Defined in `energy-data-etl/dags/energy_etl_dag.py` calling decoupled stage functions from `energy_etl/execution/scheduler.py`.

- **DAG ID:** `energy_etl_pipeline`
- **Schedule:** `30 4 */2 * *` (04:30 UTC = **10:00 AM IST**, every 2 days), `catchup=False`, `max_active_runs=1`
- **Retries:** `2` retries with `5`-minute `retry_delay`
- **Stage Decoupling via XCom:** Each `extract_*_raw` task records `batch_started_utc = now_utc - 1 minute`, inserts into `raw_*`, and pushes `since_ingested_at` via XCom. The downstream `transform_*_clean` task reads only rows ingested since that timestamp (`fetch_raw_records_since`), transforms/validates them, upserts into clean tables, and advances `etl_watermarks`.

```mermaid
flowchart LR
    PRE["check_prerequisites<br/>(check_pipeline_prerequisites)<br/>Verify PostgreSQL &amp; log API keys"]

    subgraph EIA_Branch["EIA Generation Branch"]
        EE["extract_eia_raw<br/>(extract_source_to_raw)"]
        TE["transform_eia_clean<br/>(_run_transform via XCom)"]
        EE -->|"XCom: since_ingested_at"| TE
    end

    subgraph Weather_Branch["NWS Weather Branch"]
        EW["extract_weather_raw<br/>(extract_source_to_raw)"]
        TW["transform_weather_clean<br/>(_run_transform via XCom)"]
        EW -->|"XCom: since_ingested_at"| TW
    end

    subgraph USGS_Branch["USGS Water Branch"]
        EU["extract_usgs_raw<br/>(extract_source_to_raw)"]
        TU["transform_usgs_clean<br/>(_run_transform via XCom)"]
        EU -->|"XCom: since_ingested_at"| TU
    end

    VER["verify_table_counts<br/>(verify_pipeline_counts)<br/>Log counts across all 7 tables"]

    PRE --> EE & EW & EU
    TE & TW & TU --> VER
```

---

## 6. PostgreSQL Database Architecture & Schema Diagram

All 7 tables are defined idempotently in `energy-data-etl/sql/` and mirrored in SQLAlchemy Core metadata (`src/energy_etl/database/models.py`):

```mermaid
erDiagram
    raw_generation {
        BIGINT id PK
        TEXT source_name
        TEXT source_record_id "UK (with payload_hash)"
        TEXT endpoint
        TIMESTAMPTZ observed_at
        TIMESTAMPTZ ingested_at
        TEXT payload_hash "UK (with source_record_id)"
        JSONB raw_payload
    }
    generation {
        BIGINT id PK
        TEXT source_name "NK"
        TEXT source_record_id
        TEXT respondent "NK"
        TEXT respondent_name
        TEXT fuel_type "NK"
        TEXT metric_type "NK"
        TIMESTAMPTZ observed_at "NK"
        NUMERIC measurement_value
        TEXT measurement_unit
        TIMESTAMPTZ ingested_at
        TIMESTAMPTZ updated_at
    }
    raw_weather {
        BIGINT id PK
        TEXT source_name
        TEXT source_record_id "UK (with payload_hash)"
        TEXT station_id
        TIMESTAMPTZ observed_at
        TIMESTAMPTZ ingested_at
        TEXT payload_hash "UK (with source_record_id)"
        JSONB raw_payload
    }
    weather {
        BIGINT id PK
        TEXT source_name "NK"
        TEXT source_record_id
        TEXT station_id "NK"
        TEXT metric_name "NK"
        TIMESTAMPTZ observed_at "NK"
        NUMERIC measurement_value
        TEXT measurement_unit
        TEXT text_description
        TIMESTAMPTZ ingested_at
        TIMESTAMPTZ updated_at
    }
    raw_water_data {
        BIGINT id PK
        TEXT source_name
        TEXT source_record_id "UK (with payload_hash)"
        TEXT monitoring_location_id
        TIMESTAMPTZ observed_at
        TIMESTAMPTZ ingested_at
        TEXT payload_hash "UK (with source_record_id)"
        JSONB raw_payload
    }
    water_measurements {
        BIGINT id PK
        TEXT source_name "NK"
        TEXT source_record_id
        TEXT monitoring_location_id "NK"
        TEXT parameter_code "NK"
        TEXT parameter_name
        TIMESTAMPTZ observed_at "NK"
        NUMERIC measurement_value
        TEXT measurement_unit
        TEXT approval_status
        TEXT qualifier
        TIMESTAMPTZ source_last_modified
        TIMESTAMPTZ ingested_at
        TIMESTAMPTZ updated_at
    }
    etl_watermarks {
        BIGINT id PK
        TEXT pipeline_name "UK (with source_key)"
        TEXT source_key "UK (with pipeline_name)"
        TIMESTAMPTZ last_observed_at
        TIMESTAMPTZ last_run_at
        TEXT last_status "pending | running | success | failed"
        INTEGER records_loaded
        TEXT error_message
        TIMESTAMPTZ updated_at
    }

    raw_generation ||--o{ generation : "transforms & upserts"
    raw_weather ||--o{ weather : "unnests & upserts"
    raw_water_data ||--o{ water_measurements : "flattens & upserts"
```

### Table & Index Breakdown

| SQL Script | Objects Created | Conflict / Natural Keys & Indexes |
| :--- | :--- | :--- |
| `sql/schemas/raw.sql` | `raw_generation`, `raw_weather`, `raw_water_data` | `UNIQUE (source_record_id, payload_hash)` on every raw table |
| `sql/schemas/clean.sql` | `generation`, `weather`, `water_measurements` | • `generation`: `UNIQUE (source_name, respondent, fuel_type, metric_type, observed_at)`<br/>• `weather`: `UNIQUE (source_name, station_id, metric_name, observed_at)`<br/>• `water_measurements`: `UNIQUE (source_name, monitoring_location_id, parameter_code, observed_at)` |
| `sql/metadata.sql` | `etl_watermarks` | `UNIQUE (pipeline_name, source_key)` + `CHECK (last_status IN ('pending', 'running', 'success', 'failed'))` |
| `sql/indexes.sql` | 9 B-Tree performance indexes | Time-series descending indexes on `observed_at`, `ingested_at`, `(station_id, observed_at)`, `(respondent, observed_at)`, `(fuel_type, observed_at)`, `(monitoring_location_id, parameter_code, observed_at)`, and `(approval_status, observed_at)` |

---

## 7. Transformations & Data Quality Validation Rules

### Transformation Stage (`src/energy_etl/transformations/`)
All three transformers normalize via `normalize_numeric_dataframe()` and `dataframe_to_records()`:
1. Parse timestamps with `pd.to_datetime(..., utc=True, errors="coerce")` and coerce numeric values via `pd.to_numeric(..., errors="coerce")`.
2. Drop rows missing `observed_at` or `measurement_value`.
3. Sort by `observed_at` and deduplicate by each dataset's natural key (`keep="last"`).
4. **Source-specific normalization:**
   - **EIA (`generation.py`):** Distinguishes `/fuel-type-data/data/` (`metric_type="generation"`, `fuel_type` from `fueltype`) vs `/region-data/data/` (`fuel_type="ALL"`, mapping `D -> demand`, `DF -> demand_forecast`, `NG -> net_generation`, `TI -> total_interchange`). Normalizes `megawatthours -> MWh`, `megawatts -> MW`.
   - **NWS (`weather.py`):** Unnests `temperature`, `dewpoint`, `windSpeed` (`wind_speed`), `relativeHumidity` (`relative_humidity`), and `barometricPressure` (`barometric_pressure`), skipping `None` readings and normalizing `wmoUnit:*` strings (`degC`, `km/h`, `m/s`, `percent`, `Pa`).
   - **USGS (`water.py`):** Maps parameter codes (`00060 -> streamflow`, `00065 -> gage_height`), casts string measurements to numeric, parses `last_modified` to UTC, and preserves `approval_status` (defaulting to `"Provisional"`).

### Validation Stage (`src/energy_etl/validation/`)
`validate_records(dataset, records)` returns a `ValidationReport(valid_records, rejected_count, rejection_reasons)`:
- **Required Non-Null Columns (`REQUIRED_COLUMNS`):** Enforced per dataset (`generation`, `weather`, `water_measurements`).
- **Weather Physical Bounds (`WEATHER_METRIC_BOUNDS`):**
  - `temperature`: `[-90.0, 65.0]` (`degC`)
  - `dewpoint`: `[-90.0, 50.0]` (`degC`)
  - `wind_speed`: `[0.0, 450.0]`
  - `relative_humidity`: `[0.0, 100.0]` (`%`)
  - `barometric_pressure`: `[80000.0, 110000.0]` (`Pa`)
- **USGS Domain Rule:** Rejects negative streamflow readings (`parameter_code == "00060"` and `measurement_value < 0`).

---

## 8. Repository Structure

```text
ETL/
├── README.md                                  # Root repository documentation (this file)
└── energy-data-etl/
    ├── README.md                              # Package-level documentation
    ├── pyproject.toml                         # Build config, Python >=3.10 deps, pytest config
    ├── requirements.txt                       # Runtime & test dependencies
    ├── .env.example                           # Environment variable template
    ├── .gitignore                             # Excludes .env, .venv, airflow_data, caches
    ├── Dockerfile.airflow                     # Extends apache/airflow:latest with ETL deps
    ├── docker-compose.yml                     # Standalone Airflow container (port 8080)
    ├── dags/
    │   └── energy_etl_dag.py                  # Airflow DAG: energy_etl_pipeline
    ├── scripts/
    │   ├── initialize_database.py             # Idempotently executes sql/*.sql against PostgreSQL
    │   └── run_pipeline.py                    # Convenience CLI wrapper
    ├── sql/
    │   ├── schemas/
    │   │   ├── raw.sql                        # raw_generation, raw_weather, raw_water_data
    │   │   └── clean.sql                      # generation, weather, water_measurements
    │   ├── indexes.sql                        # 9 time-series & status indexes
    │   └── metadata.sql                       # etl_watermarks state table
    ├── src/energy_etl/
    │   ├── main.py                            # CLI parser & execution entrypoint
    │   ├── config/
    │   │   ├── settings.py                    # Dataclass Settings loader + URL normalization
    │   │   └── logging_config.py              # Structured logging configuration
    │   ├── sources/
    │   │   ├── base_client.py                 # HTTPX client with retries & exponential backoff
    │   │   ├── eia/                           # EIAClient, extractor, route schemas
    │   │   ├── weather/                       # WeatherClient, extractor, metric mapping
    │   │   └── usgs/                          # USGSClient, extractor, parameter mapping
    │   ├── transformations/
    │   │   ├── __init__.py                    # Shared Pandas UTC/numeric normalization & dedupe
    │   │   ├── generation.py                  # EIA fuel & region flattening
    │   │   ├── weather.py                     # NWS nested GeoJSON unnesting
    │   │   └── water.py                       # USGS GeoJSON flattening
    │   ├── validation/
    │   │   ├── schemas.py                     # Required columns & WEATHER_METRIC_BOUNDS
    │   │   └── quality_checks.py              # validate_records() & ValidationReport
    │   ├── database/
    │   │   ├── connection.py                  # create_db_engine, get_connection, verify_connection
    │   │   ├── models.py                      # SQLAlchemy Table definitions
    │   │   ├── bulk_loader.py                 # Chunked insert_raw_records & upsert_clean_records
    │   │   ├── watermark_store.py             # WatermarkStore (running/success/failed tracking)
    │   │   └── repositories.py                # get_table_counts & fetch_raw_records_since
    │   ├── pipelines/
    │   │   ├── __init__.py                    # compute_incremental_window & execute_source_pipeline
    │   │   ├── generation_pipeline.py         # EIA pipeline runner
    │   │   ├── weather_pipeline.py            # NWS pipeline runner
    │   │   └── water_pipeline.py              # USGS pipeline runner
    │   ├── execution/
    │   │   ├── runner.py                      # run_pipelines(source, lookback_hours)
    │   │   └── scheduler.py                   # Airflow task callables (prereqs, extract, transform, verify)
    │   └── monitoring/
    │       ├── health_checks.py               # check_health() DB & credential readiness
    │       └── metrics.py                     # summarize_results() run aggregation
    └── tests/
        ├── conftest.py                        # Session fixtures (app_settings, db_engine)
        ├── unit/
        │   ├── test_transformations.py        # Pandas transformation unit tests
        │   └── test_validation.py             # Data quality bounds & rule unit tests
        └── integration/
            ├── test_database.py               # PostgreSQL table, health & watermark tests
            └── test_pipeline.py               # End-to-end idempotency & raw replay tests
```

---

## 9. Configuration & Environment Variables

Copy `energy-data-etl/.env.example` to `energy-data-etl/.env` and configure:

| Variable | Required | Default | Description |
| :--- | :--- | :--- | :--- |
| `DATABASE_URL` | **Yes** | — | PostgreSQL DSN (auto-normalized to `postgresql+psycopg://...`) |
| `EIA_API_KEY` | **Yes** (for EIA) | `None` | Free API key from https://www.eia.gov/opendata/register.php |
| `USGS_API_KEY` | Optional | `None` | Free API key from https://api.waterdata.usgs.gov/signup (anonymous fallback is rate-limited) |
| `NWS_USER_AGENT` | Recommended | `(energy-data-etl, contact@example.com)` | Contact User-Agent required by `api.weather.gov` |
| `EIA_RESPONDENTS` | No | `BPAT` | Comma-separated Balancing Authority codes |
| `WEATHER_STATIONS` | No | `KPDX` | Comma-separated NWS station IDs |
| `USGS_LOCATIONS` | No | `USGS-14105700,USGS-14128870` | Comma-separated USGS monitoring location IDs |
| `USGS_PARAMETERS` | No | `00060,00065` | Comma-separated USGS parameter codes (`00060`=streamflow, `00065`=gage height) |
| `DEFAULT_LOOKBACK_HOURS` | No | `48` | Incremental overlap window in hours |
| `HTTP_TIMEOUT_SECONDS` | No | `90.0` | HTTP request timeout in seconds |
| `LOG_LEVEL` | No | `INFO` | Python logging level (`DEBUG`, `INFO`, `WARNING`, `ERROR`) |

---

## 10. Setup, Running & Testing Guide

### Prerequisites
- Python **3.10+**
- PostgreSQL database instance (e.g., database `etl`)
- Docker & Docker Compose (if running the Apache Airflow stack)

### 1. Local Python & Database Setup
```bash
cd energy-data-etl
python -m venv .venv

# Windows PowerShell:
.venv\Scripts\Activate.ps1
# macOS/Linux:
# source .venv/bin/activate

pip install -r requirements.txt
pip install -e .
cp .env.example .env   # Then edit .env with your DATABASE_URL & EIA_API_KEY
```

Initialize PostgreSQL schemas, indexes, and watermark metadata, then verify connectivity:
```bash
python scripts/initialize_database.py
python -m energy_etl.database.connection
```

### 2. Run Pipelines Manually (CLI)
```bash
# Run all 3 sources (eia, weather, usgs) with default 48h lookback
python -m energy_etl.main

# Run a single source with a custom 72h lookback window
python -m energy_etl.main --source eia --lookback-hours 72
python -m energy_etl.main --source weather
python -m energy_etl.main --source usgs

# Or using the convenience script:
python scripts/run_pipeline.py --source all
```

### 3. Run with Apache Airflow (Docker Compose)
> **Note:** `docker-compose.yml` overrides `DATABASE_URL` to `postgresql://postgres:postgres123@host.docker.internal:5432/etl` so the container reaches host PostgreSQL. Update `docker-compose.yml` if your PostgreSQL host/credentials differ.

```bash
cd energy-data-etl
docker compose up --build -d
```
- Access the Airflow UI at **http://localhost:8080** (default simple auth: `admin` / `admin`).
- Trigger or monitor the `energy_etl_pipeline` DAG (scheduled automatically every 2 days at 04:30 UTC / 10:00 AM IST).

### 4. Run Tests (`pytest`)
```bash
cd energy-data-etl

# Unit tests only (no database required):
pytest tests/unit

# Full unit + PostgreSQL integration suite (requires configured .env & initialized DB):
pytest
```

---

## 11. Monitoring, Health Checks & Raw Replay

- **Health Check (`energy_etl.monitoring.health_checks.check_health`):** Validates PostgreSQL connectivity (`SELECT 1`) and verifies whether `EIA_API_KEY` and `USGS_API_KEY` are configured (ignoring template placeholders).
- **Run Metrics (`energy_etl.monitoring.metrics.summarize_results`):** Aggregates `sources_run`, `raw_extracted`, `raw_inserted`, `clean_loaded`, and `rejected_count`.
- **Table Counts (`energy_etl.database.repositories.get_table_counts`):** Queries row counts across all 7 tables (`raw_generation`, `raw_weather`, `raw_water_data`, `generation`, `weather`, `water_measurements`, `etl_watermarks`).
- **Raw Replay (`energy_etl.database.repositories.fetch_raw_records_since`):** Reads historical `JSONB` payloads from any `raw_*` table by `ingested_at` so transformation or validation fixes can be replayed without re-calling external APIs.
