# Databricks notebook source
# MAGIC %md
# MAGIC # Task 3 - Create the enriched order table (master table)
# MAGIC `enriched_orders` has:
# MAGIC 1. Order information, with profit rounded to 2 decimal places
# MAGIC 2. Customer name and country
# MAGIC 3. Product category and sub-category
# MAGIC
# MAGIC Logic is in `build_enriched_orders` in the `functions` package.

# COMMAND ----------

from pyspark.sql import functions as F

from functions import (
    ENRICHED_CUSTOMERS_TABLE, ENRICHED_ORDERS_TABLE, ENRICHED_PRODUCTS_TABLE, RAW_ORDERS_TABLE, UNKNOWN,
    build_enriched_orders, write_table,
)

# COMMAND ----------

enriched_orders = build_enriched_orders(
    spark.table(RAW_ORDERS_TABLE),
    spark.table(ENRICHED_CUSTOMERS_TABLE),
    spark.table(ENRICHED_PRODUCTS_TABLE),
)
write_table(enriched_orders, ENRICHED_ORDERS_TABLE)

# COMMAND ----------

# Data quality checks
raw = spark.table(RAW_ORDERS_TABLE)
eo = spark.table(ENRICHED_ORDERS_TABLE)

valid_raw = (raw.dropDuplicates(["row_id"])
                .filter(F.col("order_id").isNotNull()
                        & F.col("customer_id").isNotNull()
                        & F.col("product_id").isNotNull()))
valid_raw_count = valid_raw.count()
eo_count = eo.count()
assert eo_count == valid_raw_count, f"Row count changed in joins: {valid_raw_count} -> {eo_count}"

raw_profit = valid_raw.select(F.round(F.sum(F.round("profit", 2)), 2).alias("p")).first()["p"]
eo_profit = eo.select(F.round(F.sum("profit"), 2).alias("p")).first()["p"]
assert abs(raw_profit - eo_profit) < 0.01, f"Profit does not reconcile: {raw_profit} vs {eo_profit}"

print(f"Rows: {eo_count:,} (matches raw)   Total profit: {eo_profit:,.2f} (matches raw)")
print(f"Orders with unparseable order_date: {eo.filter(F.col('order_date').isNull()).count()}")
print(f"Orders with product not in product master (category = '{UNKNOWN}'): "
      f"{eo.filter(F.col('category') == UNKNOWN).count()}")
print(f"Orders with customer not in customer master: {eo.filter(F.col('country').isNull()).count()}")

# COMMAND ----------

display(eo.limit(20))
