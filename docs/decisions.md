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
