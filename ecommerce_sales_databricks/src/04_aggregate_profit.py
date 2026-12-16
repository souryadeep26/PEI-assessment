# Databricks notebook source
# MAGIC %md
# MAGIC # Task 4 - Create an aggregate table of profit
# MAGIC `agg_profit` holds total profit by:
# MAGIC 1. Year (of order date)
# MAGIC 2. Product category
# MAGIC 3. Product sub-category
# MAGIC 4. Customer (`customer_id`, with `customer_name` shown alongside)
# MAGIC
# MAGIC Logic is in `build_profit_aggregate` in the `functions` package.

# COMMAND ----------

from pyspark.sql import functions as F

from functions import ENRICHED_ORDERS_TABLE, PROFIT_AGG_TABLE, build_profit_aggregate, write_table

# COMMAND ----------

agg_profit = build_profit_aggregate(spark.table(ENRICHED_ORDERS_TABLE))
write_table(agg_profit, PROFIT_AGG_TABLE)

# COMMAND ----------

# Data quality checks: one row per grain, and total profit matches the master table
agg = spark.table(PROFIT_AGG_TABLE)
grain = ["order_year", "category", "sub_category", "customer_id"]
assert agg.count() == agg.select(*grain).distinct().count(), "Duplicate rows at the aggregate grain"

agg_total = agg.select(F.round(F.sum("total_profit"), 2).alias("p")).first()["p"]
eo_total = spark.table(ENRICHED_ORDERS_TABLE).select(F.round(F.sum("profit"), 2).alias("p")).first()["p"]
assert abs(agg_total - eo_total) < 0.01, f"Profit does not reconcile: {agg_total} vs {eo_total}"
print(f"Aggregate total profit {agg_total:,.2f} matches enriched_orders")

# COMMAND ----------

display(agg.orderBy("order_year", "category", "sub_category", "customer_id"))
