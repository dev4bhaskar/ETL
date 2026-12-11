# Multi-Source Energy Data ETL Pipeline (`energy-data-etl`)

A production-structured, idempotent **Python + PostgreSQL + Apache Airflow** ETL pipeline collecting real-world public data from:
1. **EIA Open Data API v2** — Hourly electricity generation, demand, demand forecast, net generation, and total interchange (`api.eia.gov/v2/`).
2. **National Weather Service (NWS) API** — Surface weather observations (`api.weather.gov`).
3. **USGS Water Data OGC API** — Continuous river streamflow and gage-height measurements (`api.waterdata.usgs.gov/ogcapi/v1/`).

---

## Table of Contents

1. [Key Capabilities](#1-key-capabilities)
2. [High-Level System Architecture Flowchart](#2-high-level-system-architecture-flowchart)
3. [Data Sources & API Specifications](#3-data-sources--api-specifications)
4. [End-to-End ETL Workflow & Incremental Watermarking](#4-end-to-end-etl-workflow--incremental-watermarking)
5. [Execution Modes & Orchestration Workflows](#5-execution-modes--orchestration-workflows)
6. [PostgreSQL Database Architecture & ER Diagram](#6-postgresql-database-architecture--er-diagram)
7. [Transformations & Data Quality Validation](#7-transformations--data-quality-validation)
8. [Project Directory Structure](#8-project-directory-structure)
9. [Configuration & Environment Variables](#9-configuration--environment-variables)
10. [Setup, Usage & Testing](#10-setup-usage--testing)

---

## 1. Key Capabilities

- **Two-Layer Storage (Raw Landing + Clean Analytics):** Stores exact unmodified API JSON payloads in `raw_*` `JSONB` tables so transformations can always be replayed, while loading typed, UTC-standardized, deduplicated records into clean tables.
- **Idempotency & Deduplication:**
  - **Raw layer:** Canonical SHA-256 `payload_hash` + `UNIQUE (source_record_id, payload_hash)` (`ON CONFLICT DO NOTHING`) skips identical payloads while capturing upstream revisions (such as USGS `Provisional` -> `Approved` updates).
  - **Clean layer:** Natural-key `UNIQUE` constraints (`ON CONFLICT DO UPDATE`) update revised measurements and refresh `updated_at`.
- **Watermark-Driven Incremental Loads:** `WatermarkStore` tracks `last_observed_at` and run status (`pending`, `running`, `success`, `failed`) per `(pipeline_name, source_key)` in `etl_watermarks`, applying a configurable overlap window (`DEFAULT_LOOKBACK_HOURS`, default `48h`).
- **Resilient HTTP Client (`BaseAPIClient`):** Built on `httpx.Client` with configurable timeouts, redirect following, `Retry-After` handling, and exponential backoff (`1.5s * 2^(attempt-1)`, up to 3 attempts) for HTTP `429, 500, 502, 503, 504` and transport errors.
- **Dual Execution Modes:** Run manually via CLI (`scripts/run_pipeline.py` / `python -m energy_etl.main`) or automatically via **Apache Airflow** in Docker (`docker-compose.yml`).

---

## 2. High-Level System Architecture Flowchart

```mermaid
flowchart LR
    subgraph APIs["External Public APIs"]
        EIA["EIA Open Data API v2<br/>api.eia.gov/v2"]
        NWS["National Weather Service API<br/>api.weather.gov"]
        USGS["USGS Water Data OGC API<br/>api.waterdata.usgs.gov/ogcapi/v1"]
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
        RG[("raw_generation")]
        RW[("raw_weather")]
        RU[("raw_water_data")]
        WM[("etl_watermarks")]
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

## 3. Data Sources & API Specifications

| Source | Client & Extractor | Base URL & Endpoints | Default Scope | Auth / Headers | Pagination |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **EIA API v2** | `EIAClient`<br/>`extract_eia_raw_records` | `https://api.eia.gov/v2`<br/>• `/electricity/rto/fuel-type-data/data/`<br/>• `/electricity/rto/region-data/data/` | Respondent: `BPAT` | `api_key` query param (`EIA_API_KEY`, required) | Offset pagination (`length=5000`) |
| **NWS API** | `WeatherClient`<br/>`extract_weather_raw_records` | `https://api.weather.gov`<br/>• `/stations/{station_id}/observations` | Station: `KPDX` | `User-Agent` (`NWS_USER_AGENT`) + `Accept: application/geo+json` | Single call (`limit=100`) |
| **USGS OGC API** | `USGSClient`<br/>`extract_usgs_raw_records` | `https://api.waterdata.usgs.gov/ogcapi/v1`<br/>• `/collections/continuous/items` | Gauges: `USGS-14105700`, `USGS-14128870`<br/>Params: `00060`, `00065` | Optional `X-Api-Key` (`USGS_API_KEY`) + `Accept: application/geo+json` | Offset + `rel=next` link (`limit=1000`) |

---

## 4. End-to-End ETL Workflow & Incremental Watermarking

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
    WM-->>Runner: last_observed_at (or NULL)
    Runner->>Runner: compute_incremental_window(last_observed_at, lookback_hours)
    Runner->>WM: mark_running(pipeline_name, source_key)
    Runner->>API: GET records for [start_utc, end_utc]
    API-->>Runner: Raw payloads + SHA-256 payload_hash
    Runner->>Raw: insert_raw_records() (batch 500, ON CONFLICT DO NOTHING)
    Runner->>Trans: transform_*_records() -> validate_records()
    Runner->>Clean: upsert_clean_records() (batch 500, ON CONFLICT DO UPDATE)

    alt Success
        Runner->>WM: mark_success(pipeline_name, source_key, max(observed_at), count)
    else Failure
        Runner->>WM: mark_failed(pipeline_name, source_key, error[:2000])
    end
```

---

## 5. Execution Modes & Orchestration Workflows

### Mode A: Standalone Python / CLI (`src/energy_etl/main.py`)
```mermaid
flowchart TD
    CLI["python -m energy_etl.main --source all --lookback-hours 48"] --> Settings["get_settings() (.env)"]
    Settings --> Run["run_pipelines(source, lookback_hours)"]
    Run --> Dispatch{"Source Selection"}
    Dispatch -->|"eia / all"| E["run_generation_pipeline()"]
    Dispatch -->|"weather / all"| W["run_weather_pipeline()"]
    Dispatch -->|"usgs / all"| U["run_water_pipeline()"]
    E & W & U --> Exec["execute_source_pipeline() per key"]
    Exec --> Summary["summarize_results() &amp; print summary"]
```

### Mode B: Apache Airflow DAG (`dags/energy_etl_dag.py`)
- **DAG ID:** `energy_etl_pipeline`
- **Schedule:** `30 4 */2 * *` (04:30 UTC / 10:00 AM IST every 2 days), `catchup=False`, `max_active_runs=1`, `retries=2` (`retry_delay=5m`)
- **Stage Decoupling:** `extract_*_raw` pushes `since_ingested_at` via XCom; `transform_*_clean` calls `fetch_raw_records_since()`, transforms/validates, upserts clean tables, and advances `etl_watermarks`.

```mermaid
flowchart LR
    PRE["check_prerequisites<br/>(DB + API key check)"]
    PRE --> EE["extract_eia_raw"] --> TE["transform_eia_clean"]
    PRE --> EW["extract_weather_raw"] --> TW["transform_weather_clean"]
    PRE --> EU["extract_usgs_raw"] --> TU["transform_usgs_clean"]
    TE & TW & TU --> VER["verify_table_counts"]
```

---

## 6. PostgreSQL Database Architecture & ER Diagram

```mermaid
erDiagram
    raw_generation {
        BIGINT id PK
        TEXT source_record_id "UK (with payload_hash)"
        TEXT payload_hash "UK (with source_record_id)"
        TEXT endpoint
        TIMESTAMPTZ observed_at
        TIMESTAMPTZ ingested_at
        JSONB raw_payload
    }
    generation {
        BIGINT id PK
        TEXT source_name "NK"
        TEXT respondent "NK"
        TEXT fuel_type "NK"
        TEXT metric_type "NK"
        TIMESTAMPTZ observed_at "NK"
        NUMERIC measurement_value
        TEXT measurement_unit
    }
    raw_weather {
        BIGINT id PK
        TEXT source_record_id "UK (with payload_hash)"
        TEXT payload_hash "UK (with source_record_id)"
        TEXT station_id
        TIMESTAMPTZ observed_at
        TIMESTAMPTZ ingested_at
        JSONB raw_payload
    }
    weather {
        BIGINT id PK
        TEXT source_name "NK"
        TEXT station_id "NK"
        TEXT metric_name "NK"
        TIMESTAMPTZ observed_at "NK"
        NUMERIC measurement_value
        TEXT measurement_unit
    }
    raw_water_data {
        BIGINT id PK
        TEXT source_record_id "UK (with payload_hash)"
        TEXT payload_hash "UK (with source_record_id)"
        TEXT monitoring_location_id
        TIMESTAMPTZ observed_at
        TIMESTAMPTZ ingested_at
        JSONB raw_payload
    }
    water_measurements {
        BIGINT id PK
        TEXT source_name "NK"
        TEXT monitoring_location_id "NK"
        TEXT parameter_code "NK"
        TIMESTAMPTZ observed_at "NK"
        NUMERIC measurement_value
        TEXT approval_status
    }
    etl_watermarks {
        BIGINT id PK
        TEXT pipeline_name "UK"
        TEXT source_key "UK"
        TIMESTAMPTZ last_observed_at
        TEXT last_status "pending | running | success | failed"
        INTEGER records_loaded
    }

    raw_generation ||--o{ generation : "transforms & upserts"
    raw_weather ||--o{ weather : "unnests & upserts"
    raw_water_data ||--o{ water_measurements : "flattens & upserts"
```

---

## 7. Transformations & Data Quality Validation

- **Pandas Normalization (`transformations/__init__.py`):** Parses timestamps to UTC, coerces numeric values, drops rows missing `observed_at` or `measurement_value`, and deduplicates on each table's natural key (`keep="last"`).
- **EIA (`transformations/generation.py`):** Maps region types (`D -> demand`, `DF -> demand_forecast`, `NG -> net_generation`, `TI -> total_interchange`) and units (`megawatthours -> MWh`, `megawatts -> MW`).
- **NWS (`transformations/weather.py`):** Unnests `temperature`, `dewpoint`, `windSpeed`, `relativeHumidity`, `barometricPressure` and normalizes `wmoUnit:*` units (`degC`, `km/h`, `m/s`, `percent`, `Pa`).
- **USGS (`transformations/water.py`):** Maps parameter codes (`00060 -> streamflow`, `00065 -> gage_height`) and preserves `approval_status` and `source_last_modified`.
- **Validation (`validation/quality_checks.py` & `validation/schemas.py`):**
  - Enforces required non-null columns (`REQUIRED_COLUMNS`) per dataset.
  - Enforces `WEATHER_METRIC_BOUNDS`: `temperature [-90, 65]`, `dewpoint [-90, 50]`, `wind_speed [0, 450]`, `relative_humidity [0, 100]`, `barometric_pressure [80000, 110000]`.
  - Rejects negative USGS streamflow (`parameter_code == "00060"` and `measurement_value < 0`).

---

## 8. Project Directory Structure

```text
energy-data-etl/
├── dags/energy_etl_dag.py         # Apache Airflow DAG (energy_etl_pipeline)
├── docker-compose.yml             # Airflow standalone container (port 8080)
├── Dockerfile.airflow             # Custom Airflow image with ETL dependencies
├── pyproject.toml                 # Package metadata & pytest settings
├── requirements.txt               # Python dependencies
├── scripts/
│   ├── initialize_database.py     # Applies sql/*.sql idempotently
│   └── run_pipeline.py            # CLI wrapper script
├── sql/
│   ├── schemas/raw.sql            # raw_generation, raw_weather, raw_water_data
│   ├── schemas/clean.sql          # generation, weather, water_measurements
│   ├── indexes.sql                # 9 performance indexes
│   └── metadata.sql               # etl_watermarks
├── src/energy_etl/
│   ├── config/                    # Settings (.env) & logging setup
│   ├── sources/                   # BaseAPIClient + EIA, NWS Weather, USGS clients/extractors
│   ├── transformations/           # Pandas flattening, unit mapping & UTC normalization
│   ├── validation/                # Required columns & domain quality checks
│   ├── database/                  # SQLAlchemy engine, models, bulk upserts, watermarks, replay
│   ├── pipelines/                 # Per-source pipelines + incremental window runner
│   ├── execution/                 # CLI runner & Airflow scheduler callables
│   └── monitoring/                # DB/credential health checks & run metrics
└── tests/
    ├── unit/                      # Transformation & validation unit tests
    └── integration/               # PostgreSQL schema, watermark & idempotency tests
```

---

## 9. Configuration & Environment Variables

Copy `.env.example` to `.env`:
- `DATABASE_URL` (required) — PostgreSQL connection string (auto-normalized to `postgresql+psycopg://...`).
- `EIA_API_KEY` (required for EIA) — Register at https://www.eia.gov/opendata/register.php.
- `USGS_API_KEY` (optional) — Register at https://api.waterdata.usgs.gov/signup.
- `NWS_USER_AGENT` — Contact User-Agent string for `api.weather.gov` (default: `(energy-data-etl, contact@example.com)`).
- `EIA_RESPONDENTS` (`BPAT`), `WEATHER_STATIONS` (`KPDX`), `USGS_LOCATIONS` (`USGS-14105700,USGS-14128870`), `USGS_PARAMETERS` (`00060,00065`).
- `DEFAULT_LOOKBACK_HOURS` (`48`), `HTTP_TIMEOUT_SECONDS` (`90.0`), `LOG_LEVEL` (`INFO`).

---

## 10. Setup, Usage & Testing

```bash
# 1. Create virtual environment & install
python -m venv .venv
.venv\Scripts\Activate.ps1
pip install -r requirements.txt
pip install -e .
cp .env.example .env

# 2. Initialize PostgreSQL tables & verify connection
python scripts/initialize_database.py
python -m energy_etl.database.connection

# 3. Run ETL manually
python -m energy_etl.main --source all --lookback-hours 48

# 4. Run Apache Airflow via Docker Compose (UI at http://localhost:8080, admin/admin)
docker compose up --build -d

# 5. Run tests
pytest tests/unit   # Unit tests (no DB required)
pytest              # Full unit + PostgreSQL integration suite
```
