import json
from pathlib import Path
import pandas as pd
from deltalake import DeltaTable, write_deltalake

# 1. Load latest price_list.json from lake/bronze
price_files = sorted(Path("lake/bronze").rglob("price_list.json"))
if not price_files:
    raise FileNotFoundError("Could not find price_list.json under lake/bronze/")

raw_data = json.loads(price_files[-1].read_text())
# Handle list or dict-wrapped JSON
df = pd.DataFrame(
    raw_data
    if isinstance(raw_data, list)
    else next(v for v in raw_data.values() if isinstance(v, list))
)

delta_path = "lake/silver/prices"

# 2. Write Version 0 (initial insert)
write_deltalake(delta_path, df, mode="overwrite")
print("=== VERSION 0 (INITIAL) ===")
print(df.head(3).to_string(index=False))

# 3. Load Delta table and UPDATE one price (Version 1)
dt = DeltaTable(delta_path)
cols = [c for c in df.columns]
print(f"\nColumns: {cols}")

id_col = cols[0]
price_col = [c for c in cols if "price" in c.lower()][0]
target_id = df.iloc[0][id_col]
old_price = df.iloc[0][price_col]
new_price = round(float(old_price) + 1.00, 2)

dt.update(
    predicate=f"{id_col} = '{target_id}'",
    updates={
        price_col: str(new_price) if df[price_col].dtype == object else f"{new_price}"
    },
)

print(f"\nUpdated {id_col}='{target_id}': {price_col} {old_price} -> {new_price}")

# 4. List table history
print("\n=== DELTA HISTORY ===")
for entry in dt.history():
    print(
        f"Version {entry['version']} | operation={entry['operation']} | timestamp={entry['timestamp']}"
    )

# 5. Time travel: query Version 0 (before the update) vs Version 1 (latest)
dt_v0 = DeltaTable(delta_path, version=0).to_pandas()
dt_v1 = DeltaTable(delta_path, version=1).to_pandas()

print("\n=== TIME TRAVEL CHECK ===")
print("Version 0 (before update):")
print(dt_v0[dt_v0[id_col] == target_id].to_string(index=False))
print("\nVersion 1 (after update):")
print(dt_v1[dt_v1[id_col] == target_id].to_string(index=False))
