import argparse
import hashlib
import json
import shutil
import uuid
from datetime import datetime, timezone
from pathlib import Path
import time
import requests

RETRY_COUNT = 0

SOURCE_DIR = Path("data")
INGEST_DATE = datetime.now(timezone.utc).strftime("%Y-%m-%d")
RUN_TS = datetime.now(timezone.utc).strftime("%H%M%S")
BRONZE_DIR = Path(f"lake/bronze/ingest_date={INGEST_DATE}/run_ts={RUN_TS}")

STATIC_FILES = [
    Path("data/raw/fish_market_sales.csv"),
    Path("data/reference/stores.csv"),
    Path("data/reference/fish_catalogue.json"),
    Path("data/reference/price_list.json"),
]

API_BASE_URL = "http://localhost:8000"

WATERMARK_FILE = Path("lake/bronze/_watermark.json")


def load_watermark() -> str | None:
    if not WATERMARK_FILE.exists():
        return None
    data = json.loads(WATERMARK_FILE.read_text())
    return data.get("reviews_posted_at")


def save_watermark(value: str) -> None:
    WATERMARK_FILE.parent.mkdir(parents=True, exist_ok=True)
    WATERMARK_FILE.write_text(json.dumps({"reviews_posted_at": value}, indent=2))


def fetch_with_retry(
    url: str, params: dict | None = None, max_retries: int = 5
) -> dict:
    """GET a JSON endpoint with exponential backoff for transient 503/5xx errors."""
    global RETRY_COUNT

    for attempt in range(1, max_retries + 1):
        try:
            response = requests.get(url, params=params, timeout=10)
            if response.status_code == 503:
                wait = 2 ** (attempt - 1)  # 1s, 2s, 4s, 8s, ...
                RETRY_COUNT += 1
                print(
                    f"[RETRY {attempt}/{max_retries}] 503 on {url} — sleeping {wait}s"
                )
                time.sleep(wait)
                continue
            response.raise_for_status()
            return response.json()
        except requests.RequestException as exc:
            if attempt == max_retries:
                raise RuntimeError(
                    f"Failed {url} after {max_retries} attempts: {exc}"
                ) from exc
            wait = 2 ** (attempt - 1)
            RETRY_COUNT += 1
            print(f"[RETRY {attempt}/{max_retries}] {exc} on {url} — sleeping {wait}s")
            time.sleep(wait)

    raise RuntimeError(
        f"Failed {url} after {max_retries} attempts due to repeated 503s"
    )


def fetch_all_reviews() -> list[dict]:
    """Fetch new pages from /reviews using next_page pagination and a watermark."""
    since = load_watermark()
    all_reviews = []
    page = 1

    while page is not None:
        params = {"page": page, "page_size": 100}
        if since:
            params["since"] = since

        payload = fetch_with_retry(f"{API_BASE_URL}/reviews", params=params)
        batch = payload.get("data", [])
        all_reviews.extend(batch)
        print(
            f"[API] /reviews page {page}: got {len(batch)} rows (total so far: {len(all_reviews)})"
        )
        page = payload.get("next_page")

    if all_reviews:
        latest_ts = max(r["posted_at"] for r in all_reviews)
        save_watermark(latest_ts)
        print(f"[WATERMARK] Updated reviews_posted_at -> {latest_ts}")
    else:
        print(f"[WATERMARK] No new reviews since {since}")

    return all_reviews


def land_api_data() -> list[dict]:
    """Pull /fish, /prices, and paginated /reviews into Bronze with metadata."""
    BRONZE_DIR.mkdir(parents=True, exist_ok=True)
    api_records = []

    endpoints = {
        "api_fish.json": lambda: fetch_with_retry(f"{API_BASE_URL}/fish"),
        "api_prices.json": lambda: fetch_with_retry(f"{API_BASE_URL}/prices"),
        "api_reviews.json": fetch_all_reviews,
    }

    for filename, loader in endpoints.items():
        data = loader()
        dst = BRONZE_DIR / filename
        dst.write_text(json.dumps(data, indent=2))

        api_records.append(
            {
                "source_file": filename,
                "source_path": f"{API_BASE_URL}/{filename.removeprefix('api_').removesuffix('.json')}",
                "bronze_path": str(dst),
                "checksum_sha256": sha256_checksum(dst),
                "record_count": len(data) if isinstance(data, list) else None,
                "ingested_at": INGESTED_AT,
                "batch_id": BATCH_ID,
            }
        )
        print(f"[OK] Landed {filename} -> {dst}")

    return api_records


BATCH_ID = str(uuid.uuid4())
INGESTED_AT = datetime.now(timezone.utc).isoformat()


def sha256_checksum(file_path: Path) -> str:
    """Calculate SHA-256 hash of a file without loading it all into RAM."""
    h = hashlib.sha256()
    with file_path.open("rb") as f:
        for chunk in iter(lambda: f.read(8192), b""):
            h.update(chunk)
    return h.hexdigest()


def land_static_files() -> list[dict]:
    BRONZE_DIR.mkdir(parents=True, exist_ok=True)
    metadata_records = []

    for src in STATIC_FILES:
        if not src.exists():
            print(f"[SKIP] Missing source file: {src}")
            continue

        dst = BRONZE_DIR / src.name
        shutil.copy2(src, dst)

        metadata_records.append(
            {
                "source_file": src.name,
                "source_path": str(src),
                "bronze_path": str(dst),
                "checksum_sha256": sha256_checksum(dst),
                "ingested_at": INGESTED_AT,
                "batch_id": BATCH_ID,
            }
        )
        print(f"[OK] Landed {src.name} -> {dst}")

    meta_path = BRONZE_DIR / "_metadata.json"
    meta_path.write_text(json.dumps(metadata_records, indent=2))
    print(f"[OK] Wrote metadata -> {meta_path}")
    return metadata_records


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Ingest Fish Market Bronze data.")
    parser.add_argument(
        "--only",
        choices=["files", "api", "all"],
        default="all",
        help="Run only static file ingestion, only API ingestion, or both.",
    )
    parser.add_argument(
        "--date",
        default=INGEST_DATE,
        help="Logical run date (YYYY-MM-DD) for the Bronze partition.",
    )
    args = parser.parse_args()

    # Override the partition directory using the logical run date
    INGEST_DATE = args.date
    BRONZE_DIR = Path(f"lake/bronze/ingest_date={INGEST_DATE}/run_ts={RUN_TS}")

    start_time = time.monotonic()
    meta = []

    if args.only in ("files", "all"):
        meta.extend(land_static_files())

    if args.only in ("api", "all"):
        meta.extend(land_api_data())

    duration_s = round(time.monotonic() - start_time, 2)

    meta_path = (
        BRONZE_DIR / f"_metadata_{args.only}.json"
        if args.only != "all"
        else BRONZE_DIR / "_metadata.json"
    )
    meta_path.write_text(json.dumps(meta, indent=2))
    print(f"[OK] Wrote metadata -> {meta_path}")

    report = {
        "batch_id": BATCH_ID,
        "mode": args.only,
        "ingested_at": INGESTED_AT,
        "bronze_dir": str(BRONZE_DIR),
        "duration_seconds": duration_s,
        "total_retries": RETRY_COUNT,
        "sources": [
            {
                "source_file": item["source_file"],
                "record_count": item.get("record_count"),
                "checksum_sha256": item["checksum_sha256"][:12] + "...",
            }
            for item in meta
        ],
    }

    report_path = (
        BRONZE_DIR / f"_run_report_{args.only}.json"
        if args.only != "all"
        else BRONZE_DIR / "_run_report.json"
    )
    report_path.write_text(json.dumps(report, indent=2))

    print("\n=== RUN REPORT ===")
    print(json.dumps(report, indent=2))
