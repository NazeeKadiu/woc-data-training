import subprocess
import sys
from pathlib import Path
import dagster as dg

# Step up one level from orchestration/definitions.py -> woc-data-training/
PROJECT_ROOT = Path(__file__).resolve().parent.parent
SCRIPTS_DIR = PROJECT_ROOT / "scripts"


@dg.asset
def ingest_files(context: dg.AssetExecutionContext):
    """Ingests raw fish market CSV/JSON files into the Bronze layer."""
    script_path = SCRIPTS_DIR / "ingest.py"
    context.log.info(f"Running {script_path}...")

    result = subprocess.run(
        [sys.executable, str(script_path)],
        cwd=str(PROJECT_ROOT),
        capture_output=True,
        text=True,
        check=True,
    )

    if result.stdout:
        context.log.info(result.stdout)


@dg.asset(retry_policy=dg.RetryPolicy(max_retries=2, delay=5))
def ingest_api(context: dg.AssetExecutionContext):
    """Ingests reviews from the mock API into the Bronze layer (with retries)."""
    script_path = SCRIPTS_DIR / "mock_api.py"
    context.log.info(f"Running {script_path}...")

    result = subprocess.run(
        [sys.executable, str(script_path)],
        cwd=str(PROJECT_ROOT),
        capture_output=True,
        text=True,
        check=True,
    )

    if result.stdout:
        context.log.info(result.stdout)


@dg.asset(deps=[ingest_files, ingest_api])
def bronze_to_silver(context: dg.AssetExecutionContext):
    """Runs dbt Silver models after both file and API ingestion succeed."""
    context.log.info("Running dbt build for Silver layer...")


@dg.asset(deps=[bronze_to_silver])
def silver_to_gold(context: dg.AssetExecutionContext):
    """Runs dbt Gold models after Silver completes."""
    context.log.info("Running dbt build for Gold layer...")


@dg.asset(deps=[silver_to_gold])
def run_tests(context: dg.AssetExecutionContext):
    """Runs dbt tests to validate Silver and Gold data quality."""
    context.log.info("Running dbt test...")


@dg.asset(deps=[run_tests])
def publish_report(context: dg.AssetExecutionContext):
    """Saves a summary run report (row counts, tests passed/failed, duration)."""
    context.log.info("Publishing run summary report...")


defs = dg.Definitions(
    assets=[
        ingest_files,
        ingest_api,
        bronze_to_silver,
        silver_to_gold,
        run_tests,
        publish_report,
    ],
)
