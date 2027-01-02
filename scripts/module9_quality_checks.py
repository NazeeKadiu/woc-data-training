from pathlib import Path
import duckdb

# 1. Point to your latest Bronze sales CSV (adjust path if needed)
bronze_candidates = sorted(Path("lake/bronze").rglob("fish_market_sales.csv"))
if not bronze_candidates:
    raise FileNotFoundError(
        "FAIL [Bronze]: fish_market_sales.csv not found in lake/bronze/"
    )

latest_sales_csv = bronze_candidates[-1]
expected_cols = {
    "Order ID",
    "Order Date",
    "Customer Name",
    "Email",
    "Phone",
    "Delivery Address",
    "Postcode",
    "Fish",
    "Quantity",
    "Unit Price",
    "Discount",
    "Line Total",
    "Sales Channel",
    "Store",
    "Payment Method",
    "Notes",
}

con = duckdb.connect()
row_count = con.execute(
    f"SELECT COUNT(*) FROM read_csv_auto('{latest_sales_csv}', all_varchar=true)"
).fetchone()[0]
actual_cols = {
    row[0]
    for row in con.execute(
        f"DESCRIBE SELECT * FROM read_csv_auto('{latest_sales_csv}', all_varchar=true)"
    ).fetchall()
}
missing_cols = expected_cols - actual_cols

print("=== TASK 1: BRONZE CHECKS ===")
print(f"File: {latest_sales_csv}")
print(f"Exists & non-empty: {'PASS' if row_count > 0 else 'FAIL'} ({row_count} rows)")
print(
    f"Expected columns:   {'PASS' if not missing_cols else f'FAIL (missing: {missing_cols})'}"
)


# --- STEP 1B: SILVER CHECKS ---
print("\n=== TASK 1: SILVER CHECKS ===")

DUCKDB_PATH = "fish_market/dev.duckdb"  # <-- adjust to your actual .duckdb path
REJECTED_RATE_THRESHOLD = 0.02  # 2.0% max allowed quarantine rate

db = duckdb.connect(DUCKDB_PATH, read_only=True)

silver_rows = db.execute("SELECT COUNT(*) FROM silver_sales").fetchone()[0]
quarantine_rows = db.execute("SELECT COUNT(*) FROM silver_sales_quarantine").fetchone()[
    0
]
total_silver_input = silver_rows + quarantine_rows
rejected_rate = quarantine_rows / total_silver_input if total_silver_input > 0 else 0.0

print(f"Silver rows:        {silver_rows}")
print(f"Quarantined rows:   {quarantine_rows}")
print(
    f"Rejected-row rate:  {rejected_rate:.2%} (threshold: < {REJECTED_RATE_THRESHOLD:.2%})"
)
print(
    f"Quarantine gate:    {'PASS' if rejected_rate < REJECTED_RATE_THRESHOLD else 'FAIL'}"
)

# --- STEP 1C: GOLD CHECKS ---
print("\n=== TASK 1: GOLD CHECKS ===")

# 1. Revenue reconciliation: Gold vs. Silver
# 1. Revenue reconciliation: Gold vs. Silver (matching Gold's math filter)
silver_rev = db.execute("""
    SELECT ROUND(SUM(line_total), 2)
    FROM silver_sales
    WHERE abs((quantity * unit_price * (1 - discount_rate)) - line_total) <= 0.05
""").fetchone()[0]

excluded_rev = db.execute("""
    SELECT ROUND(SUM(line_total), 2)
    FROM silver_sales
    WHERE abs((quantity * unit_price * (1 - discount_rate)) - line_total) > 0.05
""").fetchone()[0]

gold_rev = db.execute(
    "SELECT ROUND(SUM(total_revenue), 2) FROM gold_daily_sales"
).fetchone()[0]
rev_diff = abs((gold_rev or 0) - (silver_rev or 0))

print(f"Silver revenue (valid math): £{silver_rev}")
print(f"Silver excluded (>5p diff):  £{excluded_rev}")
print(f"Gold revenue:                £{gold_rev}")
print(
    f"Revenue reconcile:           {'PASS' if rev_diff == 0 else f'FAIL (diff: £{rev_diff})'}"
)
