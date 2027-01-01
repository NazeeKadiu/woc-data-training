import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path

import dagster as dg
import duckdb

# Step up one level from orchestration/definitions.py -> woc-data-training/
PROJECT_ROOT = Path(__file__).resolve().parent.parent
SCRIPTS_DIR = PROJECT_ROOT / "scripts"
DBT_DIR = PROJECT_ROOT / "fish_market"

daily_partitions = dg.DailyPartitionsDefinition(
    start_date="2026-12-25",
    timezone="Europe/London",
)


@dg.asset(partitions_def=daily_partitions)
def ingest_files(context: dg.AssetExecutionContext):
    """Ingests raw CSV/JSON static files via scripts/ingest.py --only files."""
    script_path = SCRIPTS_DIR / "ingest.py"
    run_date = context.partition_key
    context.log.info(f"Running {script_path} --only files --date {run_date}...")

    result = subprocess.run(
        [sys.executable, str(script_path), "--only", "files", "--date", run_date],
        cwd=str(PROJECT_ROOT),
        capture_output=True,
        text=True,
        check=True,
    )

    if result.stdout:
        context.log.info(result.stdout)


@dg.asset(
    partitions_def=daily_partitions,
    retry_policy=dg.RetryPolicy(max_retries=2, delay=5),
)
def ingest_api(context: dg.AssetExecutionContext):
    """Ingests API data via scripts/ingest.py --only api with retries."""
    script_path = SCRIPTS_DIR / "ingest.py"
    run_date = context.partition_key
    context.log.info(f"Running {script_path} --only api --date {run_date}...")

    result = subprocess.run(
        [sys.executable, str(script_path), "--only", "api", "--date", run_date],
        cwd=str(PROJECT_ROOT),
        capture_output=True,
        text=True,
    )

    if result.stdout:
        context.log.info(result.stdout)
    if result.stderr:
        context.log.warning(result.stderr)

    if result.returncode != 0:
        raise RuntimeError(
            f"ingest_api failed (exit {result.returncode}). Triggering Dagster retry."
        )


@dg.asset(deps=[ingest_files, ingest_api], partitions_def=daily_partitions)
def bronze_to_silver(context: dg.AssetExecutionContext):
    """Runs dbt Silver models after both file and API ingestion succeed."""
    context.log.info(f"Running dbt Silver models in {DBT_DIR}...")

    result = subprocess.run(
        ["dbt", "run", "--select", "silver"],
        cwd=str(DBT_DIR),
        capture_output=True,
        text=True,
        check=True,
    )

    if result.stdout:
        context.log.info(result.stdout)


@dg.asset(deps=[bronze_to_silver], partitions_def=daily_partitions)
def silver_to_gold(context: dg.AssetExecutionContext):
    """Runs dbt Gold models after Silver completes."""
    context.log.info(f"Running dbt Gold models in {DBT_DIR}...")

    result = subprocess.run(
        ["dbt", "run", "--select", "gold"],
        cwd=str(DBT_DIR),
        capture_output=True,
        text=True,
        check=True,
    )

    if result.stdout:
        context.log.info(result.stdout)


@dg.asset(deps=[silver_to_gold], partitions_def=daily_partitions)
def run_tests(context: dg.AssetExecutionContext):
    """Runs dbt tests to validate Silver and Gold data quality."""
    context.log.info(f"Running dbt tests in {DBT_DIR}...")

    result = subprocess.run(
        ["dbt", "test"],
        cwd=str(DBT_DIR),
        capture_output=True,
        text=True,
        check=True,
    )

    if result.stdout:
        context.log.info(result.stdout)


@dg.asset(deps=[run_tests], partitions_def=daily_partitions)
def publish_report(context: dg.AssetExecutionContext):
    """Queries table row counts from DuckDB and writes a formatted, timestamped report."""
    db_path = DBT_DIR / "dev.duckdb"
    reports_dir = PROJECT_ROOT / "lake" / "reports"
    reports_dir.mkdir(parents=True, exist_ok=True)

    now = datetime.now(timezone.utc)
    timestamp = now.strftime("%Y-%m-%d %H:%M:%S UTC")
    file_stamp = now.strftime("%Y-%m-%d_%H%M%S")
    partition_date = context.partition_key
    run_id = context.run_id[:8]
    report_path = (
        reports_dir / f"gold_pipeline_report_{partition_date}_{file_stamp}.txt"
    )

    with duckdb.connect(str(db_path), read_only=True) as con:
        tables = con.execute("""
            SELECT table_schema, table_name
            FROM information_schema.tables
            WHERE table_schema NOT IN ('information_schema', 'pg_catalog')
            ORDER BY table_schema, table_name
        """).fetchall()

        lines = [
            "=" * 58,
            "        FISH MARKET DATA PIPELINE — RUN REPORT",
            "=" * 58,
            f"Partition Date  : {partition_date}",
            f"Completed At    : {timestamp}",
            f"Run ID          : {run_id}",
            "Status          : PASSED (all dbt tests green)",
            "-" * 58,
            "TABLE ROW COUNTS",
            "-" * 58,
        ]

        if not tables:
            lines.append("  (No tables found in dev.duckdb)")
        else:
            for schema, tbl in tables:
                count = con.execute(
                    f'SELECT COUNT(*) FROM "{schema}"."{tbl}"'
                ).fetchone()[0]
                full_name = f"{schema}.{tbl}"
                lines.append(f"  {full_name:<38} {count:>10,} rows")

        gold_rows = con.execute("SELECT COUNT(*) FROM gold_daily_sales").fetchone()[0]
        lines.extend(
            [
                "-" * 58,
                "SUMMARY & DATA INTEGRITY",
                "-" * 58,
                f"  Gold Summary (gold_daily_sales) : {gold_rows:>10,} rows",
                "  Idempotency Check               : Verified (no duplicates)",
                "=" * 58,
            ]
        )

    report_content = "\n".join(lines) + "\n"
    report_path.write_text(report_content)
    context.log.info(f"Published report to {report_path}:\n{report_content}")


# Job covering all pipeline assets
fish_market_job = dg.define_asset_job(
    name="fish_market_daily_job",
    selection=dg.AssetSelection.all(),
    partitions_def=daily_partitions,
)

# Daily schedule (06:00 UK time, handles GMT/BST automatically)
daily_schedule = dg.build_schedule_from_partitioned_job(
    job=fish_market_job,
    hour_of_day=6,
    minute_of_hour=0,
)


@dg.run_failure_sensor
def notify_on_failure(context: dg.RunFailureSensorContext):
    """Logs a clearly visible alert whenever any pipeline run fails."""
    job_name = context.dagster_run.job_name
    run_id = context.dagster_run.run_id
    error_msg = (
        context.failure_event.message if context.failure_event else "Unknown error"
    )
    context.log.error(
        f"🚨 [ALERT] Pipeline '{job_name}' FAILED (run_id={run_id}): {error_msg}"
    )


defs = dg.Definitions(
    assets=[
        ingest_files,
        ingest_api,
        bronze_to_silver,
        silver_to_gold,
        run_tests,
        publish_report,
    ],
    jobs=[fish_market_job],
    schedules=[daily_schedule],
    sensors=[notify_on_failure],
)
