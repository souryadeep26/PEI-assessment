"""Unit tests for every transformation in the `functions` package.

Small in-memory DataFrames cover normal cases and the data quality edge cases found in the source data
(junk in names, duplicate Product IDs, orders with unknown products, unparseable dates, long-decimal profits,
duplicate rows, null keys). No table is read or written.

DataFrame results are compared with `pyspark.testing.assertDataFrameEqual`, which ignores row order unless
`checkRowOrder=True` and prints a row-level diff on failure. Values that must match exactly, such as rounded
profits, are checked with plain asserts.

Run them on Databricks with the `06_unit_tests` notebook.
"""
import datetime

import pytest
from pyspark.sql import (
    Row,
    SparkSession,
)
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
)
from pyspark.testing import assertDataFrameEqual

from functions import (
    ORDERS_SCHEMA,
    PRODUCTS_SCHEMA,
    SQL_PROFIT_BY_CUSTOMER,
    SQL_PROFIT_BY_CUSTOMER_YEAR,
    SQL_PROFIT_BY_YEAR,
    SQL_PROFIT_BY_YEAR_CATEGORY,
    UNKNOWN,
    build_enriched_customers,
    build_enriched_orders,
    build_enriched_products,
    build_profit_aggregate,
    clean_customer_name,
    standardize_column_names,
    to_snake_case,
)


@pytest.fixture(scope="session")
def spark():
    return SparkSession.builder.getOrCreate()   # the notebook's serverless session


# Column layouts of the raw tables (after snake_case renaming in Task 1)
RAW_CUSTOMER_COLS = ["customer_id", "customer_name", "email", "phone", "address", "segment",
                     "country", "city", "state", "postal_code", "region"]
RAW_PRODUCT_COLS = ["product_id", "category", "sub_category", "product_name", "state", "price_per_product"]
RAW_ORDER_COLS = ["row_id", "order_id", "order_date", "ship_date", "ship_mode", "customer_id",
                  "product_id", "quantity", "price", "discount", "profit"]

RAW_CUSTOMER_SCHEMA = StructType([StructField(c, StringType()) for c in RAW_CUSTOMER_COLS])
RAW_PRODUCT_SCHEMA = StructType(
    [StructField(c, StringType()) for c in RAW_PRODUCT_COLS[:-1]] + [StructField("price_per_product", DoubleType())]
)
RAW_ORDER_SCHEMA = StructType([
    StructField("row_id", LongType()), StructField("order_id", StringType()),
    StructField("order_date", StringType()), StructField("ship_date", StringType()),
    StructField("ship_mode", StringType()), StructField("customer_id", StringType()),
    StructField("product_id", StringType()), StructField("quantity", LongType()),
    StructField("price", DoubleType()), StructField("discount", DoubleType()),
    StructField("profit", DoubleType()),
])


def customer(cid, name, country="United States"):
    return (cid, name, "a@b.com", "123", "addr", "Consumer", country, "City", "State", "12345", "West")


def product(pid, category, sub_category, name="Prod", state="Texas", price=1.0):
    return (pid, category, sub_category, name, state, price)


def order(row_id, cid, pid, profit, order_date="21/8/2016", order_id="CA-1"):
    return (row_id, order_id, order_date, "25/8/2016", "Standard Class", cid, pid, 1, 10.0, 0.0, profit)


CUSTOMERS = [customer("C1", "Ann Lee", "United States"), customer("C2", "Bob5 Ray", "Canada")]
PRODUCTS = [product("FUR-1", "Furniture", "Chairs"), product("TEC-1", "Technology", "Phones")]


@pytest.fixture
def customers_df(spark):
    return lambda rows: spark.createDataFrame(rows, RAW_CUSTOMER_SCHEMA)


@pytest.fixture
def products_df(spark):
    return lambda rows: spark.createDataFrame(rows, RAW_PRODUCT_SCHEMA)


@pytest.fixture
def orders_df(spark):
    return lambda rows: spark.createDataFrame(rows, RAW_ORDER_SCHEMA)


@pytest.fixture
def enrich(customers_df, products_df, orders_df):
    """Runs the Task 2 and Task 3 functions on raw rows and returns enriched orders."""
    def _enrich(order_rows, customer_rows=CUSTOMERS, product_rows=PRODUCTS):
        return build_enriched_orders(
            orders_df(order_rows),
            build_enriched_customers(customers_df(customer_rows)),
            build_enriched_products(products_df(product_rows)),
        )
    return _enrich


# ---------------------------------------------------------------------------------------------------------
# Task 1 - raw layer
# ---------------------------------------------------------------------------------------------------------

class TestRawLayer:

    @pytest.mark.parametrize("raw, expected", [
        ("Row ID", "row_id"),
        ("Sub-Category", "sub_category"),
        ("Price per product", "price_per_product"),
        (" Postal Code ", "postal_code"),
        ("email", "email"),
    ])
    def test_to_snake_case(self, raw, expected):
        assert to_snake_case(raw) == expected

    def test_standardize_column_names_keeps_values(self, spark):
        df = spark.createDataFrame([("FUR-1", "Chairs")], ["Product ID", "Sub-Category"])
        out = standardize_column_names(df)
        assert out.columns == ["product_id", "sub_category"]
        assertDataFrameEqual(out, [Row(product_id="FUR-1", sub_category="Chairs")])

    @pytest.mark.parametrize("source_schema, raw_cols", [
        pytest.param(ORDERS_SCHEMA, RAW_ORDER_COLS, id="orders"),
        pytest.param(PRODUCTS_SCHEMA, RAW_PRODUCT_COLS, id="products"),
    ])
    def test_source_schema_matches_raw_columns(self, source_schema, raw_cols):
        assert [to_snake_case(f.name) for f in source_schema.fields] == raw_cols


# ---------------------------------------------------------------------------------------------------------
# Task 2 - enriched customers and products
# ---------------------------------------------------------------------------------------------------------

class TestEnrichedCustomers:

    @pytest.mark.parametrize("cases", [
        pytest.param([("Gary567 Hansen", "Gary Hansen"),
                      ("Pete@#$ Takahito", "Pete Takahito"),
                      ("Tam&^*ara Willing___)ham", "Tamara Willingham"),
                      ("Neil Knudson%^&*(", "Neil Knudson"),
                      (")(*&Sung Pak", "Sung Pak"),
                      ("5467Ben Wallace", "Ben Wallace")],
                     id="removes_digits_and_symbols"),
        pytest.param([("             Dorothy Wardle", "Dorothy Wardle"),
                      (" Elpida Rittenbach ", "Elpida Rittenbach"),
                      ("Ad.       ..am Hart", "Ad am Hart")],
                     id="collapses_and_trims_whitespace"),
        pytest.param([("Mary O'Rourke", "Mary O'Rourke"),
                      ("Corey-Lock", "Corey-Lock"),
                      ("Peter Bühler", "Peter Bühler"),
                      ("Neil Französisch", "Neil Französisch")],
                     id="keeps_valid_apostrophes_hyphens_and_accents"),
        pytest.param([("Jason Fortune-", "Jason Fortune"),
                      ("[]-=;''Becky Pak", "Becky Pak"),
                      ("         =--Katharine Harms", "Katharine Harms")],
                     id="drops_stray_apostrophes_and_hyphens"),
        pytest.param([(None, None), ("  ", None), ("123 !!", None)],
                     id="null_and_all_junk_names_become_null"),
    ])
    def test_clean_customer_name(self, spark, cases):
        expected = spark.createDataFrame(cases, "raw STRING, cleaned STRING")
        actual = expected.select("raw", clean_customer_name(F.col("raw")).alias("cleaned"))
        assertDataFrameEqual(actual, expected)

    def test_one_row_per_customer_and_null_ids_dropped(self, customers_df):
        out = build_enriched_customers(customers_df([
            customer("C1", "Ann Lee"),
            customer("C1", "Ann Lee"),
            customer(None, "No Id"),
            customer(" C2 ", "Bob Ray"),
        ]))
        assertDataFrameEqual(out.select("customer_id"), [Row(customer_id="C1"), Row(customer_id="C2")])

    def test_phone_and_postal_code_are_strings(self, spark):
        # numeric phone and postal code, as the Excel reader can infer them
        raw = spark.createDataFrame(
            [("C1", "Ann", "a@b.com", 7185624866, "addr", "Consumer", "United States", "City", "State", 80027, "West")],
            RAW_CUSTOMER_COLS,
        )
        out = build_enriched_customers(raw)
        dtypes = dict(out.dtypes)
        assert (dtypes["phone"], dtypes["postal_code"]) == ("string", "string")
        assert (out.first()["phone"], out.first()["postal_code"]) == ("7185624866", "80027")


class TestEnrichedProducts:

    def test_duplicate_product_ids_reduced_to_one_row(self, products_df):
        out = build_enriched_products(products_df([
            product("FUR-1", "Furniture", "Chairs", name="Zeta Chair", state="Texas"),
            product("FUR-1", "Furniture", "Chairs", name="Alpha Chair", state="Ohio"),
            product("OFF-1", "Office Supplies", "Paper"),
        ]))
        # deterministic pick: alphabetically first product name
        assertDataFrameEqual(
            out.select("product_id", "product_name", "state", "category", "sub_category"),
            [Row(product_id="FUR-1", product_name="Alpha Chair", state="Ohio",
                 category="Furniture", sub_category="Chairs"),
             Row(product_id="OFF-1", product_name="Prod", state="Texas",
                 category="Office Supplies", sub_category="Paper")],
        )

    def test_null_product_id_dropped_and_values_trimmed(self, products_df):
        out = build_enriched_products(products_df([
            product(None, "Furniture", "Chairs"),
            product(" TEC-1 ", " Technology ", " Phones "),
        ]))
        assertDataFrameEqual(
            out.select("product_id", "category", "sub_category"),
            [Row(product_id="TEC-1", category="Technology", sub_category="Phones")],
        )


# ---------------------------------------------------------------------------------------------------------
# Task 3 - enriched orders
# ---------------------------------------------------------------------------------------------------------

class TestEnrichedOrders:

    @pytest.mark.parametrize("column", [
        "order_id", "order_date", "profit", "customer_name", "country", "category", "sub_category",
    ])
    def test_has_required_column(self, enrich, column):
        assert column in enrich([order(1, "C1", "FUR-1", 1.0)]).columns

    def test_profit_rounded_to_2_decimals(self, enrich):
        out = enrich([
            order(1, "C1", "FUR-1", 63.6912345678),
            order(2, "C1", "FUR-1", -14.926),
            order(3, "C1", "FUR-1", 5.0),
        ])
        # exact comparison: assertDataFrameEqual would tolerate small float differences
        assert {r["row_id"]: r["profit"] for r in out.collect()} == {1: 63.69, 2: -14.93, 3: 5.0}

    def test_customer_and_product_attributes_joined(self, enrich):
        out = enrich([order(1, "C2", "TEC-1", 1.0)])
        assertDataFrameEqual(
            out.select("customer_name", "country", "category", "sub_category"),
            [Row(customer_name="Bob Ray", country="Canada", category="Technology", sub_category="Phones")],
        )

    def test_dates_parsed_and_year_derived(self, enrich):
        out = enrich([
            order(1, "C1", "FUR-1", 1.0, order_date="21/8/2016"),
            order(2, "C1", "FUR-1", 1.0, order_date="3/10/2014"),
        ])
        assertDataFrameEqual(
            out.select("row_id", "order_date", "ship_date", "order_year"),
            [Row(row_id=1, order_date=datetime.date(2016, 8, 21), ship_date=datetime.date(2016, 8, 25),
                 order_year=2016),
             Row(row_id=2, order_date=datetime.date(2014, 10, 3), ship_date=datetime.date(2016, 8, 25),
                 order_year=2014)],
        )

    def test_unparseable_date_becomes_null_without_failing(self, enrich):
        r = enrich([order(1, "C1", "FUR-1", 1.0, order_date="31/2/2016")]).first()
        assert r["order_date"] is None
        assert r["order_year"] is None

    def test_unknown_product_kept_and_labelled(self, enrich):
        out = enrich([order(1, "C1", "XXX-9", 7.0)])
        assertDataFrameEqual(
            out.select("row_id", "category", "sub_category", "profit"),
            [Row(row_id=1, category=UNKNOWN, sub_category=UNKNOWN, profit=7.0)],
        )

    def test_unknown_customer_kept(self, enrich):
        out = enrich([order(1, "C9", "FUR-1", 2.0)])
        assertDataFrameEqual(out.select("row_id", "customer_name"), [Row(row_id=1, customer_name=None)])

    def test_duplicate_product_ids_do_not_multiply_orders(self, enrich):
        products = PRODUCTS + [product("FUR-1", "Furniture", "Chairs", name="Another name")]
        out = enrich([order(1, "C1", "FUR-1", 10.0)], product_rows=products)
        assert out.count() == 1
        assert out.agg(F.sum("profit")).first()[0] == 10.0

    def test_duplicate_rows_and_null_keys_removed(self, enrich):
        out = enrich([
            order(1, "C1", "FUR-1", 1.0),
            order(1, "C1", "FUR-1", 1.0),            # duplicate row_id
            order(2, None, "FUR-1", 1.0),            # no customer
            order(3, "C1", None, 1.0),               # no product
            order(4, "C1", "FUR-1", 1.0, order_id=None),
        ])
        assertDataFrameEqual(out.select("row_id"), [Row(row_id=1)])


# ---------------------------------------------------------------------------------------------------------
# Task 4 - aggregate table
# ---------------------------------------------------------------------------------------------------------

class TestProfitAggregate:

    @pytest.fixture
    def enriched(self, enrich):
        return enrich(
            [
                order(1, "C1", "FUR-1", 10.111, "1/1/2016"),
                order(2, "C1", "FUR-1", 5.005, "5/6/2016"),
                order(3, "C1", "FUR-2", -3.0, "5/6/2016"),
                order(4, "C2", "TEC-1", 20.0, "1/1/2017"),
                order(5, "C1", "FUR-1", 1.0, "1/1/2017"),
            ],
            customer_rows=[customer("C1", "Ann Lee"), customer("C2", "Bob Ray")],
            product_rows=[product("FUR-1", "Furniture", "Chairs"), product("FUR-2", "Furniture", "Tables"),
                          product("TEC-1", "Technology", "Phones")],
        )

    @pytest.fixture
    def agg(self, enriched):
        return build_profit_aggregate(enriched)

    def test_columns_and_types(self, agg):
        assert agg.dtypes == [
            ("order_year", "int"), ("category", "string"), ("sub_category", "string"),
            ("customer_id", "string"), ("customer_name", "string"), ("total_profit", "double"),
        ]

    def test_profit_summed_per_group(self, agg):
        # one row per year, category, sub-category and customer;
        # 2016 Chairs is 10.11 + 5.01 because each order is rounded first (Task 3)
        assertDataFrameEqual(agg, [
            Row(order_year=2016, category="Furniture", sub_category="Chairs",
                customer_id="C1", customer_name="Ann Lee", total_profit=15.12),
            Row(order_year=2016, category="Furniture", sub_category="Tables",
                customer_id="C1", customer_name="Ann Lee", total_profit=-3.0),
            Row(order_year=2017, category="Technology", sub_category="Phones",
                customer_id="C2", customer_name="Bob Ray", total_profit=20.0),
            Row(order_year=2017, category="Furniture", sub_category="Chairs",
                customer_id="C1", customer_name="Ann Lee", total_profit=1.0),
        ])

    def test_total_profit_reconciles(self, agg, enriched):
        agg_total = agg.agg(F.round(F.sum("total_profit"), 2)).first()[0]
        enriched_total = enriched.agg(F.round(F.sum("profit"), 2)).first()[0]
        assert agg_total == enriched_total


# ---------------------------------------------------------------------------------------------------------
# Task 5 - SQL aggregates
# ---------------------------------------------------------------------------------------------------------

AGG_VIEW = "test_agg_profit_view"
ALL_QUERIES = [SQL_PROFIT_BY_YEAR, SQL_PROFIT_BY_YEAR_CATEGORY, SQL_PROFIT_BY_CUSTOMER, SQL_PROFIT_BY_CUSTOMER_YEAR]


class TestSqlAggregates:

    @pytest.fixture(autouse=True)
    def agg_view(self, spark):
        rows = [
            (2016, "Furniture", "Chairs", "C1", "Ann Lee", 15.12),
            (2016, "Furniture", "Tables", "C1", "Ann Lee", -3.0),
            (2016, "Technology", "Phones", "C2", "Bob Ray", 4.5),
            (2017, "Technology", "Phones", "C2", "Bob Ray", 20.0),
            (2017, "Furniture", "Chairs", "C1", "Ann Lee", 1.0),
        ]
        schema = ("order_year INT, category STRING, sub_category STRING, customer_id STRING, "
                  "customer_name STRING, total_profit DOUBLE")
        spark.createDataFrame(rows, schema).createOrReplaceTempView(AGG_VIEW)
        yield
        spark.catalog.dropTempView(AGG_VIEW)

    @pytest.mark.parametrize("query, expected", [
        pytest.param(SQL_PROFIT_BY_YEAR,
                     [(2016, 16.62), (2017, 21.0)],
                     id="by_year"),
        pytest.param(SQL_PROFIT_BY_YEAR_CATEGORY,
                     [(2016, "Furniture", 12.12), (2016, "Technology", 4.5),
                      (2017, "Furniture", 1.0), (2017, "Technology", 20.0)],
                     id="by_year_and_category"),
        pytest.param(SQL_PROFIT_BY_CUSTOMER,
                     [("C2", "Bob Ray", 24.5), ("C1", "Ann Lee", 13.12)],
                     id="by_customer"),
        pytest.param(SQL_PROFIT_BY_CUSTOMER_YEAR,
                     [("C1", "Ann Lee", 2016, 12.12), ("C1", "Ann Lee", 2017, 1.0),
                      ("C2", "Bob Ray", 2016, 4.5), ("C2", "Bob Ray", 2017, 20.0)],
                     id="by_customer_and_year"),
    ])
    def test_query_returns_expected_rows_in_order(self, spark, query, expected):
        actual = spark.sql(query.format(table=AGG_VIEW))
        assertDataFrameEqual(actual, [Row(*values) for values in expected], checkRowOrder=True)

    def test_all_queries_reconcile_to_same_total(self, spark):
        totals = {
            round(sum(r[-1] for r in spark.sql(q.format(table=AGG_VIEW)).collect()), 2)
            for q in ALL_QUERIES
        }
        assert totals == {37.62}
