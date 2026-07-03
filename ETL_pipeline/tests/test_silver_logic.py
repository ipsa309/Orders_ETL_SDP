import sys
import pytest
from pyspark.sql import functions as F
from pathlib import Path

# Add the transformations directory to sys.path so we can import silver_logic
sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "transformations"))

from silver_logic import (
    clean_name,
    clean_phone,
    extract_phone_extension,
    standardize_postal_code,
    safe_cast,
    parse_order_date,
    clean_customers,
    clean_products,
    clean_orders,
    enrich_orders
)

# ===========================================================================
# Resused_Schema
# ===========================================================================
CUSTOMER_COLS = [
    "Customer ID", "Customer Name", "email", "phone", "address", "Segment",
    "Country", "City", "State", "Postal Code", "Region", "_source_file", "_ingested_at",
]

PRODUCT_COLS = ["Product ID", "Category", "Sub-Category", "Product Name",
                 "Price per product", "_ingested_at"]

ORDER_COLS = ["Row ID", "Order ID", "Order Date", "Ship Date", "Ship Mode",
              "Customer ID", "Product ID", "Quantity", "Price", "Discount", "Profit"]


# ===========================================================================
# clean_name
# ===========================================================================

@pytest.mark.parametrize(
    "raw, expected",
    [
        ("5467Ben Wallace", "Ben Wallace"),
        ("B*#^%ruce Geld", "Bruce Geld"),
        ("Ad.       ..am Hart", "Ad am Hart"),
        ("Mary O'Rourke-Smith", "Mary O'Rourke-Smith"),
    ],
    ids=["strips_embedded_digits", "strips_symbols", "collapses_internal_whitespace", "preserves_hyphen_and_apostrophe"],
)
def test_clean_name(spark, raw, expected):
    df = spark.createDataFrame([(raw,)], ["name"])
    result = df.select(clean_name(F.col("name")).alias("n")).collect()[0]["n"]
    assert result == expected


# ===========================================================================
# clean_phone / extract_phone_extension
# ===========================================================================

@pytest.mark.parametrize(
    "raw, expected",
    [
        ("#ERROR!", None),
        ("-6181", None),
        ("7185624866", "7185624866"),
        ("12345", None),
    ],
    ids=["error_marker_becomes_null", "negative_value_becomes_null", "no_extension_present", "too_short_becomes_null"],
)
def test_clean_phone(spark, raw, expected):
    df = spark.createDataFrame([(raw,)], ["phone"])
    result = df.select(clean_phone(F.col("phone")).alias("p")).collect()[0]["p"]
    assert result == expected


def test_clean_phone_extension_excluded_from_main_number(spark):
    df = spark.createDataFrame([("421.580.0902x9815",)], ["phone"])
    result = df.select(clean_phone(F.col("phone")).alias("p")).collect()[0]["p"]
    assert result == "4215800902"
    assert result != "42158009029815"  # the regression this guards against


@pytest.mark.parametrize(
    "raw, expected",
    [
        ("421.580.0902x9815", "9815"),
        ("7185624866", None),
    ],
    ids=["extracts_extension_digits", "no_extension_returns_null"],
)
def test_extract_phone_extension(spark, raw, expected):
    df = spark.createDataFrame([(raw,)], ["phone"])
    result = df.select(extract_phone_extension(F.col("phone")).alias("e")).collect()[0]["e"]
    assert result == expected


# ===========================================================================
# standardize_postal_code
# ===========================================================================

@pytest.mark.parametrize(
    "raw, expected",
    [
        ("6824", "06824"),
        ("90210", "90210"),
        ("APO AE 48020", "APO AE 48020"),
    ],
    ids=["pads_short_numeric_zip", "leaves_full_length_zip_untouched", "leaves_alpha_military_codes_untouched"],
)
def test_standardize_postal_code(spark, raw, expected):
    df = spark.createDataFrame([(raw,)], ["zip"])
    result = df.select(standardize_postal_code(F.col("zip")).alias("z")).collect()[0]["z"]
    assert result == expected



# ===========================================================================
# safe_cast -- ANSI-safe casting
# ===========================================================================

@pytest.mark.parametrize(
    "raw, target_type, expected",
    [
        ("81.882", "decimal(10,2)", 81.88),   # rounds to declared scale
        ("#ERROR!", "decimal(10,2)", None),   # malformed string -- must NOT raise
        ("99.99", "decimal(3,2)", None),      # decimal(3,2) max is +/-9.99 -- this overflows it
        ("7", "int", 7),
        (None, "decimal(10,2)", None),        # null input stays null
    ],
    ids=[
        "valid_string_casts_to_decimal",
        "malformed_string_becomes_null_not_exception",
        "decimal_overflow_becomes_null_not_exception",
        "valid_int_cast",
        "null_input_stays_null",
    ],
)
def test_safe_cast(spark, raw, target_type, expected):
    from pyspark.sql.types import StructType, StructField, StringType
    schema = StructType([StructField("v", StringType(), True)])
    df = spark.createDataFrame([(raw,)], schema)
    result = df.select(safe_cast("v", target_type).alias("r")).collect()[0]["r"]
    if expected is None:
        assert result is None
    else:
        assert float(result) == expected


# ===========================================================================
# parse_order_date
# ===========================================================================

@pytest.mark.parametrize(
    "raw, expected",
    [
        ("21/8/2016", "2016-08-21"),
        ("6/10/2016", "2016-10-06"),
        ("2016-08-21", "2016-08-21"),
        ("08/21/2016", "2016-08-21"),
        ("05/08/2016", "2016-08-05"),
        ("not-a-date", None),
    ],
)
def test_parse_order_date(spark, raw, expected):
    df = spark.createDataFrame([(raw,)], ["d"])
    result = df.select(parse_order_date(F.col("d")).alias("r")).collect()[0]["r"]
    assert (str(result) if result is not None else None) == expected


# ===========================================================================
# clean_customers - Shared Fixture
# ===========================================================================

@pytest.fixture
def customer_raw_df(spark):
    """Single fixture containing all customer test scenarios:
    - C1: Duplicate customer with different ingestion times (Old Name vs New Name)
    - C2: Customer with null name (to test Unknown Customer default)
    - C3: Customer with short postal code (to test padding)
    """
    from pyspark.sql.types import StructType, StructField, StringType
    schema = StructType([StructField(c, StringType(), True) for c in CUSTOMER_COLS])
    return spark.createDataFrame(
        [
            ("C1", "Old Name", "a@x.com", "4155551234", "Addr", "Consumer",
             "USA", "NYC", "NY", "10001", "East", "/f1", "2024-01-01T00:00:00"),
            ("C1", "New Name", "a@x.com", "4155551234", "Addr", "Consumer",
             "USA", "NYC", "NY", "10001", "East", "/f2", "2024-06-01T00:00:00"),
            ("C2", None, "a@x.com", "4155551234", "Addr", "Consumer",
             "USA", "NYC", "NY", "10001", "East", "/f1", "2024-01-01T00:00:00"),
            ("C3", "Name", "a@x.com", "4155551234", "Addr", "Consumer",
             "USA", "NYC", "CT", "6824", "East", "/f1", "2024-01-01T00:00:00"),
        ],
        schema,
    )


class TestCleanCustomers:
    def test_dedup_keeps_most_recently_ingested_row(self, customer_raw_df):
        result = clean_customers(customer_raw_df).collect()
        # After dedup, should have 3 customers (C1, C2, C3)
        assert len(result) == 3
        # C1 should have the "New Name" (most recent ingestion)
        c1_row = [r for r in result if r["customer_id"] == "C1"][0]
        assert c1_row["customer_name"] == "New Name"

    def test_null_name_becomes_unknown_customer(self, customer_raw_df):
        result = clean_customers(customer_raw_df).collect()
        # Find C2 which has null name
        c2_row = [r for r in result if r["customer_id"] == "C2"][0]
        assert c2_row["customer_name"] == "Unknown Customer"

    def test_postal_code_stays_string_and_padded(self, customer_raw_df):
        result = clean_customers(customer_raw_df).collect()
        # Find C3 which has short postal code
        c3_row = [r for r in result if r["customer_id"] == "C3"][0]
        assert c3_row["postal_code"] == "06824"


# ===========================================================================
# clean_products - Shared Fixture
# ===========================================================================

@pytest.fixture
def product_raw_df(spark):
    """Single fixture containing all product test scenarios:
    - P1: Duplicate product with different prices and ingestion times
    - P2: Product with valid price that needs rounding (81.882)
    - P3: Product with zero price (invalid)
    - P4: Product with malformed price (#ERROR!)
    - P5: Product with whitespace in name
    """
    return spark.createDataFrame(
        [
            ("P1", "Furniture", "Chairs", "Chair", "50.00", "2024-01-01T00:00:00"),
            ("P1", "Furniture", "Chairs", "Chair", "62.50", "2024-06-01T00:00:00"),
            ("P2", "Furniture", "Tables", "Table", "81.882", "2024-01-01T00:00:00"),
            ("P3", "Office", "Supplies", "Pen", "0", "2024-01-01T00:00:00"),
            ("P4", "Office", "Storage", "Binder", "#ERROR!", "2024-01-01T00:00:00"),
            ("P5", "Furniture", "Chairs", "Eldon   200   Class", "100.00", "2024-01-01T00:00:00"),
        ],
        PRODUCT_COLS,
    )


class TestCleanProducts:
    def test_dedup_keeps_most_recently_ingested_row(self, product_raw_df):
        result = clean_products(product_raw_df).collect()
        # After dedup, should have 5 products (P1, P2, P3, P4, P5)
        assert len(result) == 5
        # P1 should have the newer price (62.50)
        p1_row = [r for r in result if r["product_id"] == "P1"][0]
        assert float(p1_row["price_per_product"]) == 62.50

    @pytest.mark.parametrize(
        "product_id, expected_price, expected_valid",
        [
            ("P2", 81.88, True),   # rounds to declared scale, valid
            ("P3", 0.00, False),   # castable, but zero is not a valid price
            ("P4", None, False),   # uncastable -- price stays null
        ],
        ids=["valid_price_rounds_and_flags_true", "zero_price_flags_false", "malformed_price_stays_null_flags_false"],
    )
    def test_price_and_valid_price_flag(self, product_raw_df, product_id, expected_price, expected_valid):
        result = clean_products(product_raw_df).collect()
        # Find the specific product
        product_row = [r for r in result if r["product_id"] == product_id][0]
        if expected_price is None:
            assert product_row["price_per_product"] is None
        else:
            assert float(product_row["price_per_product"]) == expected_price
        assert product_row["has_valid_price"] == expected_valid

    def test_product_name_whitespace_collapsed(self, product_raw_df):
        result = clean_products(product_raw_df).collect()
        # Find P5 which has whitespace in product name
        p5_row = [r for r in result if r["product_id"] == "P5"][0]
        assert p5_row["product_name"] == "Eldon 200 Class"


# ===========================================================================
# clean_orders - Helper function to generate order row tuples
# ===========================================================================

def _order_row(order_id="O1", customer_id="C1", product_id="P1",
                quantity="7", price="573.17", discount="0.3", profit="63.69",
                order_date="21/8/2016", ship_date="25/8/2016"):
    """Helper to create order row tuples with custom parameters."""
    return (order_id[-1] if order_id[-1].isdigit() else "1", order_id, order_date, ship_date,
            "Standard", customer_id, product_id, quantity, price, discount, profit)


class TestCleanOrders:
    def test_fully_valid_order(self,spark,valid_customers_df, valid_products_df):
        df = spark.createDataFrame([_order_row()], ORDER_COLS)
        result = clean_orders(df, valid_customers_df, valid_products_df).collect()[0]
        assert result["is_valid_order"] is True

    @pytest.mark.parametrize(
        "price, expected_price_valid",
        [
            ("0", False),
            ("-10.00", False),
            ("573.17", True),
        ],
        ids=["zero_price_invalid", "negative_price_invalid", "positive_price_valid"],
    )
    def test_price_validity(self, spark, valid_customers_df, valid_products_df, price, expected_price_valid):
        df = spark.createDataFrame([_order_row(price=price)], ORDER_COLS)
        result = clean_orders(df, valid_customers_df, valid_products_df).collect()[0]
        assert result["price_valid"] == expected_price_valid
        assert result["is_valid_order"] == expected_price_valid

    def test_quantity_zero_is_invalid(self, spark, valid_customers_df, valid_products_df):
        df = spark.createDataFrame([_order_row(quantity="0")], ORDER_COLS)
        result = clean_orders(df, valid_customers_df, valid_products_df).collect()[0]
        assert result["quantity_valid"] is False
        assert result["quantity"] is None

    @pytest.mark.parametrize(
        "discount, expected_valid",
        [
            ("1.5", False),
            ("0", True),
            ("1", True),
            ("0.3", True),
        ],
        ids=["above_one_invalid", "zero_boundary_valid", "one_boundary_valid", "ordinary_value_valid"],
    )
    def test_discount_validity(self, spark, valid_customers_df, valid_products_df, discount, expected_valid):
        df = spark.createDataFrame([_order_row(discount=discount)], ORDER_COLS)
        result = clean_orders(df, valid_customers_df, valid_products_df).collect()[0]
        assert result["discount_valid"] == expected_valid

    def test_negative_profit_is_valid(self, spark, valid_customers_df, valid_products_df):
        df = spark.createDataFrame([_order_row(profit="-42.50")], ORDER_COLS)
        result = clean_orders(df, valid_customers_df, valid_products_df).collect()[0]
        assert result["profit_valid"] is True
        assert float(result["profit"]) == -42.50

    @pytest.mark.parametrize(
        "ship_date, expected_valid",
        [
            ("20/8/2016", False),
            ("21/8/2016", True),
            ("25/8/2016", True),
        ],
        ids=["before_order_date_invalid", "same_day_boundary_valid", "after_order_date_valid"],
    )
    def test_ship_date_validity(self, spark, valid_customers_df, valid_products_df, ship_date, expected_valid):
        df = spark.createDataFrame(
            [_order_row(order_date="21/8/2016", ship_date=ship_date)], ORDER_COLS
        )
        result = clean_orders(df, valid_customers_df, valid_products_df).collect()[0]
        assert result["ship_date_valid"] == expected_valid

    @pytest.mark.parametrize(
        "override_kwargs, exists_flag",
        [
            ({"customer_id": "C_MISSING"}, "customer_exists"),
            ({"product_id": "P_MISSING"}, "product_exists"),
        ],
        ids=["missing_customer_fk", "missing_product_fk"],
    )
    def test_missing_fk_flagged_not_dropped(
        self, spark, valid_customers_df, valid_products_df, override_kwargs, exists_flag
    ):
        df = spark.createDataFrame([_order_row(**override_kwargs)], ORDER_COLS)
        result = clean_orders(df, valid_customers_df, valid_products_df).collect()
        assert len(result) == 1
        row = result[0]
        assert row[exists_flag] is False
        assert row["is_valid_order"] is False

    def test_customer_exists_is_boolean_not_null_for_unmatched_row(
        self, spark, valid_customers_df, valid_products_df
    ):
        df = spark.createDataFrame([_order_row(customer_id="C_MISSING")], ORDER_COLS)
        row = clean_orders(df, valid_customers_df, valid_products_df).collect()[0]
        assert row["customer_exists"] is not None
        assert isinstance(row["customer_exists"], bool)

    def test_malformed_numeric_string_flagged_not_crashed(self, spark, valid_customers_df, valid_products_df):
        df = spark.createDataFrame([_order_row(price="#ERROR!")], ORDER_COLS)
        result = clean_orders(df, valid_customers_df, valid_products_df).collect()[0]
        assert result["price"] is None
        assert result["price_valid"] is False
        assert result["is_valid_order"] is False

    def test_dedup_removes_exact_duplicate_order_rows(self, spark, valid_customers_df, valid_products_df):
        row = _order_row()
        df = spark.createDataFrame([row, row], ORDER_COLS)
        result = clean_orders(df, valid_customers_df, valid_products_df).collect()
        assert len(result) == 1

    def test_numeric_column_types_match_spec(self, spark, valid_customers_df, valid_products_df):
        df = spark.createDataFrame([_order_row()], ORDER_COLS)
        result_df = clean_orders(df, valid_customers_df, valid_products_df)
        schema = {f.name: f.dataType.simpleString() for f in result_df.schema.fields}
        assert schema["quantity"] == "int"
        assert schema["price"] == "decimal(10,2)"
        assert schema["discount"] == "decimal(3,2)"
        assert schema["profit"] == "decimal(10,2)"

class TestEnrichOrders:
    def test_valid_order_gets_customer_and_product_attributes(
        self, spark, valid_customers_df, valid_products_df
    ):
        df = spark.createDataFrame([_order_row()], ORDER_COLS)
        clean = clean_orders(df, valid_customers_df, valid_products_df)
        result = enrich_orders(clean, valid_customers_df, valid_products_df).collect()[0]
        assert result["customer_name"] == "Name"
        assert result["country"] == "USA"
        assert result["product_category"] == "Furniture"
        assert result["product_sub_category"] == "Chairs"

    def test_invalid_order_excluded_from_enrichment(
        self, spark, valid_customers_df, valid_products_df
    ):
        df = spark.createDataFrame([_order_row(customer_id="C_MISSING")], ORDER_COLS)
        clean = clean_orders(df, valid_customers_df, valid_products_df)
        result = enrich_orders(clean, valid_customers_df, valid_products_df).collect()
        assert len(result) == 0

    def test_output_grain_is_still_one_row_per_order(
        self, spark, valid_customers_df, valid_products_df
    ):
        df = spark.createDataFrame([_order_row(order_id="O1"), _order_row(order_id="O2")], ORDER_COLS)
        clean = clean_orders(df, valid_customers_df, valid_products_df)
        result = enrich_orders(clean, valid_customers_df, valid_products_df).collect()
        assert len(result) == 2
