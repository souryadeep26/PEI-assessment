"""Configuration and transformation functions for the e-commerce sales pipeline.

Every pipeline notebook imports what it needs from here (`from functions import ...`), and the unit tests in
`test_functions` import the same code.

All transformations are pure functions: they take DataFrames and return DataFrames, with no reads or writes
inside. That keeps them unit-testable with small in-memory DataFrames.
"""
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
)

# ---------------------------------------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------------------------------------

CATALOG = "workspace"          # default catalog in Databricks Free Edition
SCHEMA = "ecommerce"
VOLUME = "raw_files"

VOLUME_PATH = f"/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}"
ORDERS_FILE = f"{VOLUME_PATH}/Orders.json"
PRODUCTS_FILE = f"{VOLUME_PATH}/Products.csv"
CUSTOMERS_FILE = f"{VOLUME_PATH}/Customer.xlsx"

# Task 1 - raw tables
RAW_ORDERS_TABLE = f"{CATALOG}.{SCHEMA}.raw_orders"
RAW_PRODUCTS_TABLE = f"{CATALOG}.{SCHEMA}.raw_products"
RAW_CUSTOMERS_TABLE = f"{CATALOG}.{SCHEMA}.raw_customers"

# Task 2 - enriched customers and products
ENRICHED_CUSTOMERS_TABLE = f"{CATALOG}.{SCHEMA}.enriched_customers"
ENRICHED_PRODUCTS_TABLE = f"{CATALOG}.{SCHEMA}.enriched_products"

# Task 3 - enriched orders (master table)
ENRICHED_ORDERS_TABLE = f"{CATALOG}.{SCHEMA}.enriched_orders"

# Task 4 - aggregate table
PROFIT_AGG_TABLE = f"{CATALOG}.{SCHEMA}.agg_profit"

UNKNOWN = "Unknown"
DATE_FORMAT = "d/M/yyyy"       # source dates look like 21/8/2016

# ---------------------------------------------------------------------------------------------------------
# Source schemas
# Explicit schemas for JSON and CSV avoid a schema-inference pass over the files and keep types stable
# between runs. The Excel reader infers its schema from the header row.
# ---------------------------------------------------------------------------------------------------------

ORDERS_SCHEMA = StructType([
    StructField("Row ID", LongType()),
    StructField("Order ID", StringType()),
    StructField("Order Date", StringType()),
    StructField("Ship Date", StringType()),
    StructField("Ship Mode", StringType()),
    StructField("Customer ID", StringType()),
    StructField("Product ID", StringType()),
    StructField("Quantity", LongType()),
    StructField("Price", DoubleType()),
    StructField("Discount", DoubleType()),
    StructField("Profit", DoubleType()),
])

PRODUCTS_SCHEMA = StructType([
    StructField("Product ID", StringType()),
    StructField("Category", StringType()),
    StructField("Sub-Category", StringType()),
    StructField("Product Name", StringType()),
    StructField("State", StringType()),
    StructField("Price per product", DoubleType()),
])

# ---------------------------------------------------------------------------------------------------------
# Task 1 helpers - raw layer
# ---------------------------------------------------------------------------------------------------------

def to_snake_case(name: str) -> str:
    """'Sub-Category' -> 'sub_category', 'Row ID' -> 'row_id'.
    Delta column names cannot contain spaces unless column mapping is enabled,
    so raw tables use snake_case names; the values are left as they are."""
    cleaned = "".join(ch if ch.isalnum() else "_" for ch in name.strip().lower())
    while "__" in cleaned:
        cleaned = cleaned.replace("__", "_")
    return cleaned.strip("_")


def standardize_column_names(df: DataFrame) -> DataFrame:
    return df.toDF(*[to_snake_case(c) for c in df.columns])


def write_table(df: DataFrame, table_name: str) -> None:
    """Full refresh of a Unity Catalog managed table (Delta by default on Databricks; the pipeline is a batch reload)."""
    (df.write
       .mode("overwrite")
       .option("overwriteSchema", "true")
       .saveAsTable(table_name))
    print(f"Wrote {table_name}: {df.sparkSession.table(table_name).count():,} rows")

# ---------------------------------------------------------------------------------------------------------
# Task 2 helpers - enriched customers and products
# ---------------------------------------------------------------------------------------------------------

def clean_customer_name(col):
    """Remove junk characters that were injected into customer names.

    1. Keep only letters (any language, so 'Bühler' survives), whitespace, apostrophes and hyphens.
    2. Drop an apostrophe or hyphen that is not between two letters
       (keeps O'Rourke and Corey-Lock, drops a stray '-' or trailing "Fortune-").
    3. Collapse repeated whitespace and trim.
    4. An empty result becomes NULL.

    Digits used in place of letters ('Bi1l', 'N0ra') cannot be recovered reliably, so they are removed.
    """
    letters_only = F.regexp_replace(col, r"[^\p{L}\s'\-]", "")
    no_stray_punct = F.regexp_replace(letters_only, r"(?<!\p{L})['\-]|['\-](?!\p{L})", "")
    single_spaced = F.trim(F.regexp_replace(no_stray_punct, r"\s+", " "))
    return F.when(single_spaced == "", F.lit(None).cast(StringType())).otherwise(single_spaced)


def build_enriched_customers(raw_customers: DataFrame) -> DataFrame:
    """One clean row per customer_id."""
    return (
        raw_customers
        .filter(F.col("customer_id").isNotNull())
        .select(
            F.trim("customer_id").alias("customer_id"),
            clean_customer_name(F.col("customer_name")).alias("customer_name"),
            F.trim("email").alias("email"),
            F.col("phone").cast(StringType()).alias("phone"),   # source mixes numbers and text
            F.trim("address").alias("address"),
            F.trim("segment").alias("segment"),
            F.trim("country").alias("country"),
            F.trim("city").alias("city"),
            F.trim("state").alias("state"),
            F.col("postal_code").cast(StringType()).alias("postal_code"),
            F.trim("region").alias("region"),
        )
        .dropDuplicates(["customer_id"])
    )


def build_enriched_products(raw_products: DataFrame) -> DataFrame:
    """One row per product_id.

    The source has Product IDs that appear more than once (different name/state/price, same
    category and sub-category). Joining orders to it directly would multiply order rows and
    overstate profit, so one row is kept per product_id, chosen deterministically
    (alphabetically first product_name, then state).
    """
    cleaned = (
        raw_products
        .filter(F.col("product_id").isNotNull())
        .select(
            F.trim("product_id").alias("product_id"),
            F.trim("category").alias("category"),
            F.trim("sub_category").alias("sub_category"),
            F.trim("product_name").alias("product_name"),
            F.trim("state").alias("state"),
            F.col("price_per_product").cast(DoubleType()).alias("price_per_product"),
        )
    )
    w = Window.partitionBy("product_id").orderBy(F.col("product_name").asc_nulls_last(),
                                                 F.col("state").asc_nulls_last())
    return (
        cleaned
        .withColumn("_rn", F.row_number().over(w))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )

# ---------------------------------------------------------------------------------------------------------
# Task 3 helpers - enriched orders
# ---------------------------------------------------------------------------------------------------------

def parse_date(col):
    """'21/8/2016' -> date. Unparseable values become NULL instead of failing the job
    (serverless runs with ANSI mode on, where to_date would raise)."""
    return F.to_date(F.try_to_timestamp(col, F.lit(DATE_FORMAT)))


def build_enriched_orders(raw_orders: DataFrame,
                          enriched_customers: DataFrame,
                          enriched_products: DataFrame) -> DataFrame:
    """Order information + profit rounded to 2 dp + customer name and country
    + product category and sub-category.

    - Duplicate row_id records are removed.
    - Rows missing order_id, customer_id or product_id are dropped (they cannot be attributed).
    - LEFT joins keep every valid order so total profit is not lost; orders whose product
      is not in the product master get category / sub_category = 'Unknown'.
    - Dimensions are small, so they are broadcast to avoid shuffling the orders.
    """
    orders = (
        raw_orders
        .dropDuplicates(["row_id"])
        .filter(F.col("order_id").isNotNull()
                & F.col("customer_id").isNotNull()
                & F.col("product_id").isNotNull())
        .select(
            F.col("row_id"),
            F.trim("order_id").alias("order_id"),
            parse_date(F.col("order_date")).alias("order_date"),
            parse_date(F.col("ship_date")).alias("ship_date"),
            F.trim("ship_mode").alias("ship_mode"),
            F.trim("customer_id").alias("customer_id"),
            F.trim("product_id").alias("product_id"),
            F.col("quantity"),
            F.col("price"),
            F.col("discount"),
            F.round(F.col("profit"), 2).alias("profit"),
        )
        .withColumn("order_year", F.year("order_date"))
    )

    customers = enriched_customers.select("customer_id", "customer_name", "country")
    products = enriched_products.select("product_id", "category", "sub_category")

    return (
        orders
        .join(F.broadcast(customers), on="customer_id", how="left")
        .join(F.broadcast(products), on="product_id", how="left")
        .withColumn("category", F.coalesce(F.col("category"), F.lit(UNKNOWN)))
        .withColumn("sub_category", F.coalesce(F.col("sub_category"), F.lit(UNKNOWN)))
        .select(
            "row_id", "order_id", "order_date", "order_year", "ship_date", "ship_mode",
            "customer_id", "customer_name", "country",
            "product_id", "category", "sub_category",
            "quantity", "price", "discount", "profit",
        )
    )

# ---------------------------------------------------------------------------------------------------------
# Task 4 helper - aggregate table
# ---------------------------------------------------------------------------------------------------------

def build_profit_aggregate(enriched_orders: DataFrame) -> DataFrame:
    """Total profit by year, product category, product sub-category and customer.
    customer_id is the grouping key (names are not unique); customer_name is carried for readability."""
    return (
        enriched_orders
        .groupBy("order_year", "category", "sub_category", "customer_id", "customer_name")
        .agg(F.round(F.sum("profit"), 2).alias("total_profit"))
    )

# ---------------------------------------------------------------------------------------------------------
# Task 5 - SQL queries
# Kept here so `05_sql_aggregates` and the unit tests run the exact same SQL.
# `{table}` is filled in with the aggregate table name.
# ---------------------------------------------------------------------------------------------------------

SQL_PROFIT_BY_YEAR = """
SELECT order_year,
       ROUND(SUM(total_profit), 2) AS total_profit
FROM {table}
GROUP BY order_year
ORDER BY order_year
"""

SQL_PROFIT_BY_YEAR_CATEGORY = """
SELECT order_year,
       category,
       ROUND(SUM(total_profit), 2) AS total_profit
FROM {table}
GROUP BY order_year, category
ORDER BY order_year, category
"""

SQL_PROFIT_BY_CUSTOMER = """
SELECT customer_id,
       customer_name,
       ROUND(SUM(total_profit), 2) AS total_profit
FROM {table}
GROUP BY customer_id, customer_name
ORDER BY total_profit DESC, customer_id
"""

SQL_PROFIT_BY_CUSTOMER_YEAR = """
SELECT customer_id,
       customer_name,
       order_year,
       ROUND(SUM(total_profit), 2) AS total_profit
FROM {table}
GROUP BY customer_id, customer_name, order_year
ORDER BY customer_id, order_year
"""
