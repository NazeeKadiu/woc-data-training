## Module 1: Introduction and Setup

- **Date:** 2026-12-21
- **Decision:** Decided to work locally on Mac (Python, local PySpark, DuckDB/Postgress)
- **Why:** No cloud cost and set-up friction, allows quick start with the required modules. If I have time, I might consider re-reviewing this and look at deploying to Azure
- **Consequences:** Compute limited to my Mac RAM/CPU


## Module 2: Git and Engineering Practice

- ## Decision 002: Project Layout and Engineering Setup
- **Date:** 2026-12-21
- **Decision:** Keep the repo organised with a `src/` layout so scripts, SQL, tests, data, and docs each have their own spot (`src/`, `sql/`, `tests/`, `data/`, `docs/`), while config files like `.pre-commit-config.yaml`, `.env.example`, and `.github/` stay in the root folder.
- **Why:** Makes it easy to find things as the project grows and stops scripts from piling up in the root folder. Also added `pre-commit` (Ruff, SQLFluff, secret/large-file checks) and a PR template so changes are checked before review.
- **Consequences:** All new scripts go inside `src/`, and changes go through a branch + PR with automated checks passing before merging.



## Module 3: Data Modelling

- ## Decision 003: SCD choices
| Topic | Decision | Why / Trade-off |
| --- | --- | --- |
| Schema | 4-table normalized (`customers`, `fish`, `orders`, `order_items`) | Avoids repeating customer/order header info on every line item; keeps `orders` grain at 1 row per `order_id`. |
| Customer Identity | 5-tier rule (Name+Email → Name+Phone → Name+Postcode → Name-only if unique → Unlinked) | Safely resolves 7 of 8 blank Walk-ins without guessing on `mohammed wilson` (2 distinct emails/phones). |
| Price History / Snowflake | Flat SCD Type 2 `fish` table (rejected snowflake variant) | Preserves historical pricing (`price_from`, `price_to`, `is_current`) without extra joins for a small product catalog. |
| Refunds | Keep in `order_items` with `is_refund` flag | Simple net revenue calculation (`SUM(line_total)`) without adding a 5th table. |


## Module 4: Batch Ingestion

## Module 4: Bronze Ingestion — Decision Log

* **Date:** 2026-12-24
* **Scope:** `scripts/ingest.py`, `scripts/mock_api.py`, `bronze/_watermark.json`, `_metadata.json`, `_run_report.json`

| Decision Area | Choice Made | Why (Rationale) | Trade-off / Production Note |
| :--- | :--- | :--- | :--- |
| **Bronze Layout & Metadata** | `bronze/ingest_date=YYYY-MM-DD/run_ts=HHMMSS/` with raw files unchanged alongside `_metadata.json` (source filename, SHA-256 checksum, record count, ingestion timestamp, batch ID) and `_run_report.json` | Keeps every file from a run together and immutable, with full traceability and auditability under one `BATCH_ID` | Production pipelines often append run summaries to a central Delta audit table for SQL monitoring |
| **Tool Choice** | Python + `requests` for HTTP calls, pagination, and retry logging | Lightweight local setup without Docker or Airbyte overhead | Larger teams may adopt orchestrators (Airflow, ADF, Databricks Workflows) or ingestion tools in prod |
| **Static vs. API Ingestion** | Land 4 static files (`fish_market_sales.csv`, `stores.csv`, `fish_catalogue.json`, `price_list.json`) + 3 API endpoints (`/fish`, `/prices`, `/reviews`) in the same run | Aligns all raw Bronze sources under one timestamped run folder and `BATCH_ID` | High-scale pipelines often decouple static batch loads from API polling jobs |
| **Fault Tolerance (Retries)** | Wrap all API calls in `fetch_with_retry()` (`max_retries=5`) with exponential backoff (`1s, 2s, 4s, 8s`) on `503` / network errors | Absorbs transient server failures (5% simulated failure rate in `mock_api.py`) without crashing the entire run | Non-transient errors (e.g., `404`) still fail loudly after max attempts |
| **Pagination** | Traverse `/reviews` using `while page is not None:` with `page_size=100` following `next_page` metadata | Avoids overloading the API with huge single responses while pulling all 1,800 rows cleanly | Stops automatically when `next_page` returns `null` (`None`) |
| **Full vs. Incremental Load** | **Full snapshot** for small reference endpoints (`/fish`, `/prices`); **incremental watermark** (`?since=<posted_at>`) for growing transactional data (`/reviews`) | Reference data is small and may change in place (full snapshot is safer); event data grows continuously (incremental avoids duplicates and wasted bandwidth) | On a fresh run with no watermark, `/reviews` automatically performs a full load first |
| **Watermark Persistence** | Store `reviews_posted_at` outside the run folder at `bronze/_watermark.json`; only update when new rows are returned | Each run creates a new `run_ts=...` folder, so the bookmark needs a fixed path; skipping overwrites on 0 rows preserves idempotency | In production, store watermarks in a database/Delta metadata table rather than a local JSON file |
| **Runtime Observability** | Measure `duration_seconds` with `time.monotonic()`, track `total_retries`, and record per-source counts/checksums in `_run_report.json` | Measures true elapsed duration (immune to clock jumps) and surfaces flaky upstream APIs or unexpected 0-row drops | Easy to inspect locally or ingest into monitoring dashboards |
