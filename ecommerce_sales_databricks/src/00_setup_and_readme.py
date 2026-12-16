# Databricks notebook source
# MAGIC %md
# MAGIC # E-commerce Sales Data Processing - Setup and README
# MAGIC
# MAGIC ## How to run (Databricks Free Edition, serverless, environment version 6)
# MAGIC 0. Clone the repository into a Git folder (Workspace → Create → Git folder) and open the notebooks from `src/`.
# MAGIC    They import from the `functions` package next to them, so it must be there as plain Python files, not notebooks.
# MAGIC 1. Run this notebook once. It creates the schema `workspace.ecommerce` and the volume `workspace.ecommerce.raw_files`.
# MAGIC 2. Upload `Orders.json`, `Products.csv` and `Customer.xlsx` into that volume
# MAGIC    (Catalog → workspace → ecommerce → raw_files → **Upload to this volume**).
# MAGIC 3. Run the notebooks in order:
# MAGIC
# MAGIC | Notebook | Task | Output |
# MAGIC |---|---|---|
# MAGIC | `01_raw_tables` | 1. Raw tables for each source dataset | `raw_orders`, `raw_products`, `raw_customers` |
# MAGIC | `02_enriched_customers_products` | 2. Enriched customer and product tables | `enriched_customers`, `enriched_products` |
# MAGIC | `03_enriched_orders` | 3. Enriched order table (master table) | `enriched_orders` |
# MAGIC | `04_aggregate_profit` | 4. Profit aggregate by year, category, sub-category, customer | `agg_profit` |
# MAGIC | `05_sql_aggregates` | 5. SQL aggregates | query results |
# MAGIC | `06_unit_tests` | Unit tests for tasks 1-5 | test report |
# MAGIC
# MAGIC The `functions` package (`functions/__init__.py`) holds the configuration and all transformation logic; every notebook
# MAGIC imports from it. Python caches imported modules, so after editing `functions/__init__.py`, restart Python
# MAGIC (or detach and reattach) in any notebook that already imported it. `06_unit_tests` runs the pytest suite in
# MAGIC `test_functions/`, which uses small in-memory DataFrames only, so it can run before or after the pipeline.
# MAGIC
# MAGIC ## Data quality findings and assumptions
# MAGIC **Customers (`Customer.xlsx`)**
# MAGIC - Customer names contain injected junk such as `Gary567 Hansen`, `Tam&^*ara Willing___)ham`, `   _Mike Vitt 12313orini`.
# MAGIC   Names are cleaned by keeping letters (accented letters included, e.g. `Bühler`), spaces, and apostrophes or hyphens that sit
# MAGIC   between two letters (`O'Rourke`, `Corey-Lock`). Whitespace is collapsed and trimmed.
# MAGIC   Digits typed in place of letters (`Bi1l`, `N0ra`) cannot be restored reliably, so they are removed (`Bil`, `Nra`).
# MAGIC - 8 customers have no name in the source. They are kept with a NULL name; their orders and profit are still counted under `customer_id`.
# MAGIC - `phone` mixes numbers and text, so it is stored as a string. It is not used in any output.
# MAGIC
# MAGIC **Products (`Products.csv`)**
# MAGIC - 33 Product IDs appear more than once with a different name, state or price, but always the same category and sub-category.
# MAGIC   Joining orders straight to this file would duplicate order rows and overstate profit, so `enriched_products`
# MAGIC   keeps one row per `product_id` (alphabetically first product name, chosen deterministically).
# MAGIC - Product names contain quoted commas and `""` escaped quotes; the CSV reader is set up for that.
# MAGIC
# MAGIC **Orders (`Orders.json`)**
# MAGIC - Dates are `d/M/yyyy` (e.g. `21/8/2016`). Unparseable dates become NULL rather than failing the job.
# MAGIC - `Profit` has up to 17 decimal places; it is rounded to 2 decimal places in `enriched_orders` (Task 3.1).
# MAGIC - 204 orders reference a Product ID that is not in the product file. They are kept (LEFT join) so total profit stays complete,
# MAGIC   with `category` and `sub_category` set to `Unknown`.
# MAGIC - Duplicate `row_id` records are removed and rows missing `order_id`, `customer_id` or `product_id` are dropped (none in the given data).
# MAGIC - "Year" in the aggregates is the year of the **order date**.
# MAGIC
# MAGIC **Aggregates**
# MAGIC - Customers are grouped by `customer_id` (names are not unique); `customer_name` is shown alongside.
# MAGIC - Task 5 queries run on the Task 4 aggregate table; profits are summed and rounded to 2 decimal places.
# MAGIC - All tables are full-refresh (overwrite) Unity Catalog managed Delta tables.
# MAGIC - Task 5 uses SQL as the task asks; everything else uses the PySpark DataFrame API. The `CREATE SCHEMA` / `CREATE VOLUME`
# MAGIC   statements below are one-time setup DDL, not transformations.

# COMMAND ----------

from functions import CATALOG, SCHEMA, VOLUME, VOLUME_PATH

# COMMAND ----------

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{SCHEMA}.{VOLUME}")
print(f"Upload Orders.json, Products.csv and Customer.xlsx to: {VOLUME_PATH}")

# COMMAND ----------

# Check which source files are already in the volume
expected = {"Orders.json", "Products.csv", "Customer.xlsx"}
present = {f.name for f in dbutils.fs.ls(VOLUME_PATH)}
missing = expected - present
print("Missing files: " + ", ".join(sorted(missing)) if missing else "All source files are present.")
