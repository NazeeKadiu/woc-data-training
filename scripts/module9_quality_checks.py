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


# --- TASK 2: FRESHNESS CHECK ---
print("\n=== TASK 2: FRESHNESS CHECK ===")

latest_order = db.execute("SELECT MAX(order_date) FROM gold_daily_sales").fetchone()[0]
max_age_days = 7  # adjust threshold to fit your dataset/SLA

# Calculate age in days relative to today (or your dataset's expected run date)
age_days = db.execute("""
    SELECT DATE_DIFF('day', MAX(order_date), CURRENT_DATE)
    FROM gold_daily_sales
""").fetchone()[0]

print(f"Latest order_date:  {latest_order}")
print(f"Age (vs today):     {age_days} days (threshold: <= {max_age_days} days)")
is_fresh = age_days is not None and 0 <= age_days <= max_age_days
print(f"Freshness gate:     {'PASS' if is_fresh else 'FAIL (stale or future-dated)'}")


# --- TASK 3: VOLUME ANOMALY CHECK ---
print("\n=== TASK 3: VOLUME ANOMALY CHECK ===")

stats = db.execute("""
    WITH daily AS (
        SELECT order_date, total_orders
        FROM gold_daily_sales
        WHERE order_date <= CURRENT_DATE  -- ignore future-dated typos like 2052-12-27
    ),
    baseline AS (
        SELECT
            AVG(total_orders) AS avg_orders,
            STDDEV(total_orders) AS std_orders
        FROM daily
    ),
    latest AS (
        SELECT order_date, total_orders
        FROM daily
        ORDER BY order_date DESC
        LIMIT 1
    )
    SELECT
        l.order_date,
        l.total_orders,
        ROUND(b.avg_orders, 2) AS avg_orders,
        ROUND(b.std_orders, 2) AS std_orders
    FROM latest l
    CROSS JOIN baseline b
""").fetchone()

latest_dt, latest_orders, avg_orders, std_orders = stats
lower_bound = round(max(0, avg_orders - 2 * std_orders), 2)
upper_bound = round(avg_orders + 2 * std_orders, 2)
is_normal_volume = lower_bound <= latest_orders <= upper_bound

print(f"Latest valid date:  {latest_dt}")
print(f"Latest orders:      {latest_orders}")
print(f"Baseline avg:       {avg_orders} (±2 std band: {lower_bound} – {upper_bound})")
print(
    f"Volume gate:        {'PASS' if is_normal_volume else 'FAIL (anomaly detected)'}"
)
