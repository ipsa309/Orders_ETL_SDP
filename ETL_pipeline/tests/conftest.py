# tests/conftest.py

import sys
import pytest
from pyspark.sql import SparkSession

@pytest.fixture(scope="session")
def spark() -> SparkSession:
    return (SparkSession.builder.appName("test").config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate())


# ---------------------------------------------------------------------------
# Shared column-name schemas, matching the bronze table shapes silver_logic
# expects. Centralized here (not per test file) 
# ---------------------------------------------------------------------------

CUSTOMER_COLS = [
    "Customer ID", "Customer Name", "email", "phone", "address", "Segment",
    "Country", "City", "State", "Postal Code", "Region", "_source_file", "_ingested_at",
]

PRODUCT_COLS = ["Product ID", "Category", "Sub-Category", "Product Name",
                 "Price per product", "_ingested_at"]

ORDER_COLS = ["Row ID", "Order ID", "Order Date", "Ship Date", "Ship Mode",
              "Customer ID", "Product ID", "Quantity", "Price", "Discount", "Profit"]


# ---------------------------------------------------------------------------
# Reusable "one known-good record" fixtures. These represent a generic
# valid dimension row -- useful as a join target in ANY test (silver or,
# later, gold) that needs "a customer/product that definitely exists" 
# ---------------------------------------------------------------------------

@pytest.fixture
def valid_customers_df(spark):
    from silver_logic import clean_customers
    df = spark.createDataFrame(
        [("C1", "Name", "a@x.com", "4155551234", "Addr", "Consumer",
          "USA", "NYC", "NY", "10001", "East", "/f1", "2024-01-01T00:00:00")],
        CUSTOMER_COLS,
    )
    return clean_customers(df)


@pytest.fixture
def valid_products_df(spark):
    from silver_logic import clean_products
    df = spark.createDataFrame(
        [("P1", "Furniture", "Chairs", "Chair", "81.88", "2024-01-01T00:00:00")],
        PRODUCT_COLS,
    )
    return clean_products(df)


@pytest.fixture
def valid_orders_df(spark):
    """DataFrame fixture with a single valid order row.
    
    Returns a DataFrame with one order matching the ORDER_COLS schema.
    Default values: order_id="O1", customer_id="C1", product_id="P1",
    quantity="7", price="573.17", discount="0.3", profit="63.69",
    order_date="21/8/2016", ship_date="25/8/2016"
    """
    return spark.createDataFrame(
        [("1", "O1", "21/8/2016", "25/8/2016", "Standard", 
          "C1", "P1", "7", "573.17", "0.3", "63.69")],
        ORDER_COLS,
    )
