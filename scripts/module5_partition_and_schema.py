from pathlib import Path
import duckdb
from deltalake import DeltaTable, write_deltalake

# ------------------------------------------------------------------
# TASK 5: Partitioning experiment
# ------------------------------------------------------------------
parquet_src = Path("lake/silver/fish_market_sales_strings.parquet")
partition_dir = Path("lake/silver/sales_partitioned_by_month")
partition_dir.mkdir(parents=True, exist_ok=True)

con = duckdb.connect()
# Extract YYYY-MM from "Order Date" and write partitioned Parquet files
con.execute(f"""
    COPY (
        SELECT
            *,
            SUBSTR("Order Date", 1, 7) AS order_month
        FROM '{parquet_src}'
    ) TO '{partition_dir}' (FORMAT PARQUET, PARTITION_BY (order_month), OVERWRITE_OR_IGNORE 1);
""")

part_files = list(partition_dir.rglob("*.parquet"))
print("=== TASK 5: PARTITIONING EXPERIMENT ===")
print(f"Single unpartitioned file: 1 file ({parquet_src.stat().st_size / 1024:.2f} KB)")
print(f"Partitioned by order_month: {len(part_files)} files")
for f in sorted(part_files)[:5]:
    print(f"  - {f} ({f.stat().st_size / 1024:.2f} KB)")
if len(part_files) > 5:
    print(f"  ... and {len(part_files) - 5} more files")

# ------------------------------------------------------------------
# TASK 6: Schema evolution
# ------------------------------------------------------------------
delta_path = "lake/silver/prices"
dt = DeltaTable(delta_path)
df_existing = dt.to_pandas()

# Add a new row with a brand-new column: is_promotion
new_row = df_existing.iloc[[0]].copy()
new_row["fish_id"] = "F99"
new_row["fish"] = "Promo Salmon"
new_row["price_gbp"] = 12.5
new_row["is_promotion"] = True

write_deltalake(delta_path, new_row, mode="append", schema_mode="merge")

dt_after = DeltaTable(delta_path).to_pandas()
print("\n=== TASK 6: SCHEMA EVOLUTION ===")
print("Columns after merge:", list(dt_after.columns))
print(
    dt_after[["fish_id", "fish", "price_gbp", "is_promotion"]]
    .head(5)
    .to_string(index=False)
)
