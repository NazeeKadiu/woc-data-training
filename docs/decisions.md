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

* **Bronze layout:** `bronze/ingest_date=YYYY-MM-DD/` — keeps all raw files from a daily batch together, unchanged, alongside a `_metadata.json` file (source filename, SHA-256 checksum, ingestion timestamp, batch ID).
* **Tool choice:** Python + `requests` for HTTP calls, pagination, and retry logging (lightweight local setup without Docker/Airbyte overhead).
