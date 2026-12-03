# Multi-Source Power Generation ETL Pipeline

A beginner-friendly, production-structured Python + PostgreSQL ETL pipeline collecting real-world public data from:
1. **EIA Open Data API v2** — Hourly electricity generation, demand, and fuel mix (`api.eia.gov/v2/`).
2. **National Weather Service (NWS) API** — Surface weather observations (`api.weather.gov`).
3. **USGS Water Data OGC API** — River streamflow and water-level measurements (`api.waterdata.usgs.gov/ogcapi/v1/`).

## Phase 1 Scope
- Project architecture & verified API selection
- Clean `src/energy_etl/` project structure
- PostgreSQL raw, clean, and watermark schema (`sql/`)
- Python virtual environment, PostgreSQL database setup, and DB connection check
