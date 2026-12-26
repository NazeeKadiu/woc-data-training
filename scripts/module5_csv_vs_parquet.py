import time
from pathlib import Path
import duckdb

# Adjust this path to your latest raw sales CSV inside lake/bronze
csv_files = sorted(Path("lake/bronze").rglob("fish_market_sales.csv"))
if not csv_files:
    raise FileNotFoundError("Could not find fish_market_sales.csv under lake/bronze/")

csv_path = csv_files[-1]
parquet_path = Path("lake/silver/fish_market_sales_strings.parquet")
parquet_path.parent.mkdir(parents=True, exist_ok=True)

con = duckdb.connect()

# 1. Convert CSV -> Parquet with ALL columns read as VARCHAR (strings)
con.execute(f"""
    COPY (
        SELECT * FROM read_csv_auto('{csv_path}', all_varchar=true)
    ) TO '{parquet_path}' (FORMAT PARQUET);
""")

# 2. Compare file sizes
csv_bytes = csv_path.stat().st_size
parquet_bytes = parquet_path.stat().st_size
ratio = csv_bytes / parquet_bytes if parquet_bytes else 0

print("=== FILE SIZE COMPARISON ===")
print(f"CSV:     {csv_path} ({csv_bytes:,} bytes / {csv_bytes / 1024:.2f} KB)")
print(
    f"Parquet: {parquet_path} ({parquet_bytes:,} bytes / {parquet_bytes / 1024:.2f} KB)"
)
print(f"Parquet is {ratio:.2f}x smaller than CSV\n")

# 3. Inspect columns so we pick one for an aggregate query
cols = [
    row[0] for row in con.execute(f"DESCRIBE SELECT * FROM '{parquet_path}'").fetchall()
]
print(f"Columns: {cols}\n")

# Pick a simple aggregate query (COUNT(*) + COUNT(DISTINCT first_col))
target_col = cols[0]

# Time CSV aggregate query
t0 = time.perf_counter()
csv_res = con.execute(f"""
    SELECT COUNT(*) AS total_rows, COUNT(DISTINCT "{target_col}") AS distinct_vals
    FROM read_csv_auto('{csv_path}', all_varchar=true)
""").fetchone()
csv_ms = (time.perf_counter() - t0) * 1000

# Time Parquet aggregate query
t0 = time.perf_counter()
pq_res = con.execute(f"""
    SELECT COUNT(*) AS total_rows, COUNT(DISTINCT "{target_col}") AS distinct_vals
    FROM '{parquet_path}'
""").fetchone()
pq_ms = (time.perf_counter() - t0) * 1000

print("=== AGGREGATE QUERY COMPARISON ===")
print(f"CSV query:     {csv_ms:.2f} ms | result={csv_res}")
print(f"Parquet query: {pq_ms:.2f} ms | result={pq_res}")
