# Databricks notebook source
# MAGIC %md
# MAGIC # Task 1 - Create raw tables for each source dataset
# MAGIC Loads each file as it is into a Delta table. The only change is snake_case column names
# MAGIC (Delta does not allow spaces in column names without column mapping). No values are changed here.

# COMMAND ----------

from functions import (
    CUSTOMERS_FILE, ORDERS_FILE, ORDERS_SCHEMA, PRODUCTS_FILE, PRODUCTS_SCHEMA,
    RAW_CUSTOMERS_TABLE, RAW_ORDERS_TABLE, RAW_PRODUCTS_TABLE, VOLUME_PATH,
    standardize_column_names, write_table,
)

# COMMAND ----------

def read_source(name: str, reader):
    """Run a reader and fail with a clear message if the file is missing or unreadable."""
    try:
        df = reader()
    except Exception as e:
        raise RuntimeError(
            f"Could not read {name}. Check that it was uploaded to {VOLUME_PATH} (see 00_setup_and_readme). "
            f"Original error: {e}"
        ) from e
    if df.isEmpty():
        raise ValueError(f"{name} has no rows.")
    return df

# COMMAND ----------

# Orders: a JSON array spread over many lines, so multiLine is needed
raw_orders = read_source(
    "Orders.json",
    lambda: spark.read.schema(ORDERS_SCHEMA).option("multiLine", "true").json(ORDERS_FILE),
)
write_table(standardize_column_names(raw_orders), RAW_ORDERS_TABLE)

# COMMAND ----------

# Products: product names contain commas and "" escaped quotes
raw_products = read_source(
    "Products.csv",
    lambda: (spark.read
             .schema(PRODUCTS_SCHEMA)
             .option("header", "true")
             .option("quote", '"')
             .option("escape", '"')
             .csv(PRODUCTS_FILE)),
)
write_table(standardize_column_names(raw_products), RAW_PRODUCTS_TABLE)

# COMMAND ----------

# Customers: built-in Excel reader (Databricks Runtime 17.1+ / serverless), no extra library needed
raw_customers = read_source(
    "Customer.xlsx",
    lambda: spark.read.format("excel").option("headerRows", 1).load(CUSTOMERS_FILE),
)
write_table(standardize_column_names(raw_customers), RAW_CUSTOMERS_TABLE)

# COMMAND ----------

display(spark.table(RAW_ORDERS_TABLE).limit(10))
display(spark.table(RAW_PRODUCTS_TABLE).limit(10))
display(spark.table(RAW_CUSTOMERS_TABLE).limit(10))
