import hashlib
import json
import shutil
import uuid
from datetime import datetime, timezone
from pathlib import Path

# 1. Where are the raw files located? (Adjust if yours are in data/ or raw/)
SOURCE_DIR = Path("data")
INGEST_DATE = datetime.now(timezone.utc).strftime("%Y-%m-%d")
RUN_TS = datetime.now(timezone.utc).strftime("%H%M%S")
BRONZE_DIR = Path(f"bronze/ingest_date={INGEST_DATE}/run_ts={RUN_TS}")

STATIC_FILES = [
    Path("data/raw/fish_market_sales.csv"),
    Path("data/reference/stores.csv"),
    Path("data/reference/fish_catalogue.json"),
    Path("data/reference/price_list.json"),
]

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
    land_static_files()
