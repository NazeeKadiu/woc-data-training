# Data Profiling Findings (`data/raw/fish_market_sales.csv`)

## Overview
- **Source:** `data/raw/fish_market_sales.csv` (loaded into DuckDB table `raw` with `all_varchar = true`)
- **Total Rows:** 17,005
- **Objective:** Document key data quality issues prior to designing the data model and transformation pipeline.

---

## Summary of Data Quality Issues

| # | Column(s) | Issue Type | Impact |
|---|-----------|------------|--------|
| 1 | `Fish` | Mixed casing & whitespace | 47 distinct variants for ~10 species |
| 2 | `Fish` | Typos & naming variants | Fragmented product counts |
| 3 | `Customer Name` | Formatting inconsistencies | Same email maps to multiple name strings |
| 4 | `Customer Name`, `Email` | Name collisions & `NULL`s | Risk of merging distinct customers |
| 5 | `Sales Channel` | Synonyms, casing & spacing | 11 variants representing 3 real channels |
| 6 | `Unit Price` | Mixed currency symbols & outliers | Stored as `VARCHAR`; extreme prices (`100.00`) |
| 7 | `Discount` | Text formatting & `NULL`s | Stored as `'10%'` / `NULL` instead of numeric |
| 8 | `Quantity` | Negative values | 64 negative rows requiring refund verification |

---

## Detailed Findings

### 1. Inconsistent `Fish` Casing & Whitespace
The same fish species appears with mixed capitalization and leading/trailing spaces, causing `GROUP BY` to treat them as separate values (47 distinct variants in total).
- **`Cod`:** `Cod` (2,291), `cod` (69), `COD` (31), ` Cod` (44)
- **`Haddock`:** `Haddock` (1,430), ` Haddock` (18), `HADDOCK` (19), `haddock` (20)
- **`Trout`:** Appears twice (`1,632` and `23`), indicating a hidden trailing space

### 2. `Fish` Typos & Naming Variants
Several fish species are misspelled, inconsistently pluralized, or labeled differently.
- **Typos:** `Samon` (45), `Makerel` (32), `Hadock` (1)
- **Naming / Plural Variants:**
  - `Seabass` (32) vs. `Sea Bass`
  - `Sardine` (20) vs. `Sardines` (1,246)
  - `Tuna fish` (20) vs. `Tuna`

### 3. Inconsistent `Customer Name` Formatting (Same Email)
The same customer email address is linked to multiple casing and whitespace variants of the customer's name.
- `adam.hughes624@example.com`: `Adam Hughes` (30), `adam hughes` (1), `  Adam Hughes` (1)
- `adam.ali786@example.com`: `Adam Ali` (21), `ADAM ALI` (1)
- `adam.moore587@example.com`: `Adam Moore` (9), `ADAM MOORE` (1)

### 4. Customer Name Collisions & Missing Emails
Some distinct customers share the exact same name (differentiated only by email), while other rows are missing an email address entirely (`NULL`).
- **Name Collisions:**
  - `Adam Hall`: `adam.hall066@example.com` (11) vs. `adam.hall541@example.com` (42)
  - `Adam Murphy`: `adam.murphy524@example.com` (6) vs. `adam.murphy812@example.com` (10)
- **Missing Emails (`NULL`):** Observed across rows such as `Arthur Wood`, `George Murphy`, and `Finn Okafor`

### 5. Fragmented `Sales Channel` Values (11 Variants → 3 Channels)
Mixed casing, hyphenation, spacing, and synonyms split revenue and row counts across 11 values for only 3 actual sales channels:
- **Walk-in:** `Walk-in` (8,636), `walk in` (247), `Store` (241), `WALK-IN` (234)
- **Online:** `Online` (5,385), `online` (180), `Website` (145), `web` (142)
- **Phone:** `Phone` (1,645), `phone order` (81), `Telephone` (69)

### 6. Inconsistent `Unit Price` Currency Formatting & Outliers
Some prices include a `£` symbol while others are plain numeric strings, forcing the column to be stored as text (`VARCHAR`). Additionally, `Tuna` and `Marlin` are priced significantly higher than other fish.
- **Currency Symbols:** `£9.98`, `£9.50`, `£8.40`, `£8.00`, `£4.73` vs. `10.00`, `10.50`, `12.00`, `100.00`
- **Price Outliers:** `Tuna` and `Marlin` are `100.00` vs. `£4.73`–`12.00` for other species

### 7. `Discount` Stored as Text with Missing Values as `NULL`
`Discount` is stored as text rather than a numeric rate, and missing discounts are recorded as `NULL` instead of `0`:
- `'10%'`: 1,113 rows (~6.5%) — applied exclusively to `Phone` / `Telephone` / `phone order` sales
- `NULL`: 15,892 rows (~93.5%)

### 8. Negative `Quantity` Values
While most rows contain positive quantities (`1` to `20`), **64 rows** contain negative quantities that need to be verified (e.g., whether they correspond to refunds/returns in `Notes` or data entry errors):
- `-1` (34 rows), `-2` (16 rows), `-3` (7 rows), `-6` (2 rows)
- Single occurrences: `-9`, `-10`, `-15`, `-18`, `-19`

---

## Additional Note
- **`Order Date`:** Mixes timestamp formats (e.g., `2024-01-01 09:08`) with date-only formats (e.g., `01/01/2024`).


order_items (1 row per line item)

order_item_id (PK), order_id (FK → orders), fish_id (FK → fish), quantity, unit_price, discount, line_total

Here is the quick cheat sheet for the relationship lines:

|| = One (exact)

o{ = Zero or many (the { looks like the crow's foot / forked tail)

|{ = One or many

When you connect two tables, you combine the left side, -- (a solid line), and the right side. For example:

||--o{ means "one-to-many" (one row on the left can link to zero or many rows on the right).


erDiagram

orders{
  order_id: PK
  order_items:
}

order_items
