# Databricks notebook source
# MAGIC %md
# MAGIC # Task 2 - Create enriched tables for customers and products
# MAGIC - `enriched_customers`: one row per customer_id, cleaned customer name, trimmed text fields.
# MAGIC - `enriched_products`: one row per product_id (the source repeats some Product IDs).
# MAGIC
# MAGIC Logic is in `build_enriched_customers` and `build_enriched_products` in the `functions` package.

# COMMAND ----------

from pyspark.sql import functions as F

from functions import (
    ENRICHED_CUSTOMERS_TABLE, ENRICHED_PRODUCTS_TABLE, RAW_CUSTOMERS_TABLE, RAW_PRODUCTS_TABLE,
    build_enriched_customers, build_enriched_products, write_table,
)

# COMMAND ----------

enriched_customers = build_enriched_customers(spark.table(RAW_CUSTOMERS_TABLE))
write_table(enriched_customers, ENRICHED_CUSTOMERS_TABLE)

enriched_products = build_enriched_products(spark.table(RAW_PRODUCTS_TABLE))
write_table(enriched_products, ENRICHED_PRODUCTS_TABLE)

# COMMAND ----------

# Data quality checks: keys must be unique and not null, otherwise the order joins would multiply rows
for table, key in [(ENRICHED_CUSTOMERS_TABLE, "customer_id"), (ENRICHED_PRODUCTS_TABLE, "product_id")]:
    df = spark.table(table)
    total = df.count()
    distinct_keys = df.select(key).distinct().count()
    null_keys = df.filter(F.col(key).isNull()).count()
    assert total == distinct_keys, f"{table}: {total - distinct_keys} duplicate {key} values"
    assert null_keys == 0, f"{table}: {null_keys} null {key} values"
    print(f"{table}: {total:,} rows, {key} unique and not null")

# COMMAND ----------

display(spark.table(ENRICHED_CUSTOMERS_TABLE).limit(20))
display(spark.table(ENRICHED_PRODUCTS_TABLE).limit(20))
