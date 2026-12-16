# Databricks notebook source
# MAGIC %md
# MAGIC # Task 5 - Aggregates using SQL
# MAGIC Runs on the Task 4 aggregate table `workspace.ecommerce.agg_profit`.
# MAGIC The queries are defined once in the `functions` package (also used by the unit tests) and shown here.

# COMMAND ----------

from functions import (
    PROFIT_AGG_TABLE, SQL_PROFIT_BY_CUSTOMER, SQL_PROFIT_BY_CUSTOMER_YEAR, SQL_PROFIT_BY_YEAR,
    SQL_PROFIT_BY_YEAR_CATEGORY,
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5.1 Profit by Year

# COMMAND ----------

print(SQL_PROFIT_BY_YEAR.format(table=PROFIT_AGG_TABLE))
display(spark.sql(SQL_PROFIT_BY_YEAR.format(table=PROFIT_AGG_TABLE)))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5.2 Profit by Year + Product Category

# COMMAND ----------

print(SQL_PROFIT_BY_YEAR_CATEGORY.format(table=PROFIT_AGG_TABLE))
display(spark.sql(SQL_PROFIT_BY_YEAR_CATEGORY.format(table=PROFIT_AGG_TABLE)))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5.3 Profit by Customer

# COMMAND ----------

print(SQL_PROFIT_BY_CUSTOMER.format(table=PROFIT_AGG_TABLE))
display(spark.sql(SQL_PROFIT_BY_CUSTOMER.format(table=PROFIT_AGG_TABLE)))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5.4 Profit by Customer + Year

# COMMAND ----------

print(SQL_PROFIT_BY_CUSTOMER_YEAR.format(table=PROFIT_AGG_TABLE))
display(spark.sql(SQL_PROFIT_BY_CUSTOMER_YEAR.format(table=PROFIT_AGG_TABLE)))
