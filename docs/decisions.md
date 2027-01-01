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


# Module 5: Lakehouse — Decision Log

## 1. Table Format: Delta Lake
- **Date:** 2026-12-26
- **Decision:** Chose **Delta Lake** for this training module over Apache Iceberg and is the native default in Databricks.
- **Why:** It runs easily locally with the `deltalake` Python library and gives me hands-on practice with ACID updates, time travel via `_delta_log/`, and schema evolution without extra setup.
- **Consequences:** I can test versioning, updates, and schema changes directly in my repo. Iceberg solves the same problems in other ecosystems, so the core concepts carry over either way.

## 2. File Format: CSV vs. Parquet
- **Date:** 2026-12-26
- **Decision:** Store Silver data in **Parquet** instead of CSV.
- **Why:** In my benchmark, Parquet was **7.04x smaller** and **~14.1x faster** on an aggregate query because it stores data column-by-column with compression.
- **Consequences:** Faster queries and much lower storage footprint. The trade-off is that Parquet is binary, so I need a tool like DuckDB or pandas to inspect it rather than opening it as plain text.

## 3. Time Travel & Schema Evolution
- **Date:** 2026-12-26
- **Decision:** Use Delta Lake updates, history logging, and schema merging (`schema_mode="merge"`) instead of overwriting or rebuilding tables.
- **Why:** Updating a record creates a new version while keeping previous versions accessible through `_delta_log/`, and adding a new column (`is_promotion`) works without breaking existing rows.
- **Consequences:** Built-in audit trail, rollback safety, and flexible schema changes (existing rows simply get `None` for the new column). The trade-off is keeping older file versions on disk until cleaned up.

## 4. Partitioning Strategy
- **Date:** 2026-12-26
- **Decision:** Keep small datasets **unpartitioned** in Silver.
- **Why:** Partitioning my small Parquet file by month split `1` file into **`708` tiny files** and created messy folder names because the date column was still stored as raw strings.
- **Consequences:** Avoids the small-files problem and unnecessary metadata overhead at this scale. I'll only revisit partitioning on larger datasets after properly typing dates.


## Decision Log — Module 6: Transformation

**Date:** 2026-12-30

| Decision | Why | Consequences |
| --- | --- | --- |
| **Route invalid rows to `silver_sales_quarantine` with a `quarantine_reason` column** | 72 rows failed the line-total calculation (`quantity × unit_price ≠ line_total`, off by 10×). Isolating them with `quarantine_reason = 'line_total_math_mismatch'` keeps bad data out of Gold while remaining auditable. | Zero rows are silently dropped; every rejected row has a documented reason (0 nulls), and revenue reporting stays accurate. |
| **Deduplicate raw sales in the Silver layer** | Remove 101 exact duplicate records before loading Gold fact and dimension tables. | Preserves exact row-count reconciliation: `17,005 raw = 16,904 silver + 72 quarantine + 101 duplicates`. |
| **Implement SCD Type 2 in `dim_customer` partitioned by `customer_key`** | Partitioning by `customer_key` and using `lead(valid_from) - interval 1 day` for `valid_to` (with `is_current` derived from `valid_to is null`) tracks address moves accurately without merging different people who share a name. | Preserves historical addresses for point-in-time order reporting (e.g., Ella Williams's move on `2024-12-22`). Note: postcode formatting differences (`SE19XZ` vs. `SE1 9XZ`) can still create separate keys if not standardized upstream. |
| **Implement SCD Type 2 in `dim_fish` for price history** | Track unit price changes over time using `valid_from`, `valid_to`, and `is_current` rather than overwriting the old price. | Enables accurate before-and-after analysis of the Carp price cut (`£35 → £15` on `2024-07-06`). |
| **Roll up weekly revenue from `gold_daily_sales` using the GBP revenue column** | Summing `total_orders` produced order counts (e.g., 78 orders in week 1) instead of monetary revenue. | Weekly sales figures accurately reflect GBP revenue (e.g., £5,704.05 in week 1). |
| **Generate documentation with `dbt docs generate` and validate with `dbt test`** | Provide automated data quality checks and a browsable data dictionary/lineage view in `target/`. | All tests pass and Gold table schemas, column types, and lineage are documented for review. |


## Decision Log — Module 7: Orchestration

**Date:** 2026-12-30

| Decision | Why | Consequences |
| :--- | :--- | :--- |
| **Choose Dagster as the local orchestrator** | Lightweight to install in an existing Python `.venv` (via `dagster`, `dagster-webserver`, and `dagster-dbt`) without spinning up a heavy multi-service Airflow stack. Fits naturally with our dbt + DuckDB project and gives us native asset lineage, built-in retries, cron schedules, date-partitioned backfills, and a clean local web UI (`dagster dev`). | Fast local iteration and clear visual run graphs for every stage (`ingest_files` + `ingest_api` → `bronze_to_silver` → `silver_to_gold` → `run_tests` → `publish_report`). The core orchestration concepts (dependencies, retries, schedules, backfills, alerts) transfer directly to Airflow or Databricks Workflows later. |
| **Schedule daily at 06:00 UK time (`Europe/London`)** | Matches the assignment requirement and ensures the pipeline runs at 06:00 local time year-round, automatically adjusting for GMT/BST daylight saving changes. | Uses `ScheduleDefinition` with `cron_schedule="0 6 * * *"` and `execution_timezone="Europe/London"`. |
| **Add retry policy to `ingest_api`** | External/mock API calls can fail transiently (e.g., deliberate mock failures or network blips). Retrying automatically avoids manual intervention for temporary errors. | Uses Dagster's `RetryPolicy(max_retries=2, delay=5)` so failed API runs retry visibly in the UI before failing the pipeline. |
| **Parameterise & backfill by date** | Passing a logical run date makes runs reproducible and allows re-processing historical dates without creating duplicate rows. | Uses `DailyPartitionsDefinition` so `context.partition_key` drives ingestion/backfills idempotently. |
| **Alert on failure via sensor** | Pipelines running on a schedule need clear visibility when something breaks so bad or stale data isn't ignored. | Uses `@dg.run_failure_sensor` to emit a clearly visible `ALERT` log (and provides a single hook to plug in Slack/email later). |
| **Generate timestamped run reports** | Overwriting a single file loses run history. Keeping timestamped summaries under `lake/reports/` provides an audit trail of row counts, test results, and duration. | Downstream stakeholders and debugging sessions can compare snapshots across runs directly from disk or Dagster logs. |
