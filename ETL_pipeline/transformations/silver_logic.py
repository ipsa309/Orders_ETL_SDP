from pyspark.sql import DataFrame, functions as F
from pyspark.sql.window import Window


# ---------------------------------------------------------------------------
# Reusable cleaning helpers
# ---------------------------------------------------------------------------

def clean_name(col):
    """Strip embedded digits/symbols from a person's name.
    Handles '5467Ben Wallace', 'B*#^%ruce Geld', 'Ad.   ..am Hart'.
    """
    stripped = F.regexp_replace(col, r"[0-9]", "")
    stripped = F.regexp_replace(stripped, r"[^a-zA-Z\s'\-]", "")
    return F.trim(F.regexp_replace(stripped, r"\s+", " "))


def clean_phone(col):
    """Extract the main number, excluding any extension, as digits-only.
    #ERROR!, negatives, and anything under 10 digits become null.
    """
    main_number_part = F.regexp_replace(col, r"x\d+$", "")
    digits_only = F.regexp_replace(main_number_part, r"[^0-9]", "")
    return F.when(
        col.isNull()
        | (col == "#ERROR!")
        | (F.trim(col) == "")
        | col.startswith("-")
        | (F.length(digits_only) < 10)
        | (F.length(digits_only) > 15),
        F.lit(None),
    ).otherwise(digits_only)


def extract_phone_extension(col):
    """Companion to clean_phone -- pulls the extension into its own column
    rather than discarding it.
    """
    ext = F.regexp_extract(col, r"x(\d+)$", 1)
    return F.when(ext == "", None).otherwise(ext)


def standardize_postal_code(col):
    """Zero-pad numeric US zips to 5 digits; leave alpha codes (APO/FPO) untouched."""
    is_numeric = col.rlike(r"^\d+$")
    return F.when(is_numeric, F.lpad(col, 5, "0")).otherwise(col)




def safe_cast(column_name: str, target_type: str):
    """try_cast(column_name AS target_type) -- ANSI-safe numeric casting."""


    return F.expr(f"try_cast(`{column_name}` as {target_type})")


def parse_order_date(col):
    """
    Source format is d/M/yyyy (e.g. "21/8/2016")
  
    """
    return F.coalesce(
        F.try_to_date(col, "d/M/yyyy"),      # primary, confirmed source format
        F.try_to_date(col, "yyyy-MM-dd"),    # safe: different separator, no collision risk
        F.try_to_date(col, "MM/dd/yyyy"),    # ISO date
    )


# ---------------------------------------------------------------------------
# clean_customers -- pure transform, takes bronze_customer DataFrame in
# ---------------------------------------------------------------------------

def clean_customers(bronze_customers: DataFrame) -> DataFrame:
    """Dedup by customer_id (keep most recently ingested), clean name/phone/
    postal_code, sanitize multiline address."""
    renamed = bronze_customers.select(
        F.col("`Customer ID`").alias("customer_id"),
        F.col("`Customer Name`").alias("customer_name"),
        F.col("email"),
        F.col("phone"),
        F.col("address"),
        F.col("Segment").alias("segment"),
        F.col("Country").alias("country"),
        F.col("City").alias("city"),
        F.col("State").alias("state"),
        F.col("`Postal Code`").cast("string").alias("postal_code"),
        F.col("Region").alias("region"),
        F.col("_ingested_at"),
        F.col("_source_file"),
    )

    deduped = (
        renamed
        .withColumn(
            "_rank",
            F.row_number().over(
                Window.partitionBy("customer_id").orderBy(F.col("_ingested_at").desc())
            ),
        )
        .filter(F.col("_rank") == 1)
        .drop("_rank")
    )

    return (
        deduped
        .withColumn("customer_name", F.coalesce(clean_name(F.col("customer_name")), F.lit("Unknown Customer")))
        .withColumn("phone_extension", extract_phone_extension(F.col("phone")))
        .withColumn("phone", clean_phone(F.col("phone")))
        .withColumn("postal_code", standardize_postal_code(F.col("postal_code")))
        .select(
            "customer_id", "customer_name", "email", "phone", "phone_extension",
            "address", "segment", "country", "city", "state", "postal_code", "region",
        )
    )


# ---------------------------------------------------------------------------
# clean_products -- pure transform, takes bronze_product DataFrame in
# ---------------------------------------------------------------------------

def clean_products(bronze_products: DataFrame) -> DataFrame:
    """Dedup by product_id (keep most recently ingested), whitespace-normalize
    product_name, cast price_per_product to DECIMAL(10,2). Source has 33
    duplicate product_ids from state-level pricing -- category/sub_category/
    product_name are consistent across duplicates, so row_number-based
    dedup (keep latest) is safe for those columns. price_per_product
    genuinely DOES vary by state across duplicates, so the "keep latest
    ingested" row's price is retained as a representative value -- this
    dimension isn't state-grained, so some precision is deliberately
    dropped here rather than carried as an array/struct.
    """
    renamed = bronze_products.select(
        F.col("`Product ID`").alias("product_id"),
        F.col("Category").alias("category"),
        F.col("`Sub-Category`").alias("sub_category"),
        F.col("`Product Name`").alias("product_name"),
        F.col("`Price per product`").alias("price_per_product"),
        F.col("_ingested_at"),
    )

    deduped = (
        renamed
        .withColumn(
            "_rank",
            F.row_number().over(
                Window.partitionBy("product_id").orderBy(F.col("_ingested_at").desc())
            ),
        )
        .filter(F.col("_rank") == 1)
        .drop("_rank")
    )

    return (
        deduped
        .withColumn("product_name", F.trim(F.regexp_replace(F.col("product_name"), r"\s+", " ")))
        .withColumn("price_per_product", safe_cast("price_per_product", "decimal(10,2)"))
        .withColumn(
            "has_valid_price",
            F.col("price_per_product").isNotNull() & (F.col("price_per_product") > 0),
        )
        .select("product_id", "category", "sub_category", "product_name",
                "price_per_product", "has_valid_price")
    )


# ---------------------------------------------------------------------------
# clean_orders -- pure transform, takes bronze_order + the two CLEANED
# dimension DataFrames in (so it can validate foreign keys against them)
# ---------------------------------------------------------------------------

def clean_orders(bronze_orders: DataFrame, clean_customers_df: DataFrame,
                  clean_products_df: DataFrame) -> DataFrame:
    """Dedup, parse dates, validate numeric fields, and flag (not drop)
    rows with invalid foreign keys or unparseable dates -- is_valid_order
    lets downstream consumers decide whether to include them, rather than
    silently losing rows or silently keeping bad ones.
    """
    renamed = bronze_orders.select(
        F.col("`Row ID`").alias("row_id"),
        F.col("`Order ID`").alias("order_id"),
        F.col("`Order Date`").alias("order_date"),
        F.col("`Ship Date`").alias("ship_date"),
        F.col("`Ship Mode`").alias("ship_mode"),
        F.col("`Customer ID`").alias("customer_id"),
        F.col("`Product ID`").alias("product_id"),
        F.col("Quantity").alias("quantity"),
        F.col("Price").alias("price"),
        F.col("Discount").alias("discount"),
        F.col("Profit").alias("profit"),
    )

    orders = renamed.dropDuplicates(
        ["order_id", "customer_id", "product_id", "quantity", "order_date"]
    )

    cleaned = (
        orders
        .withColumn("order_date", parse_order_date(F.col("order_date")))
        .withColumn("ship_date", parse_order_date(F.col("ship_date")))
        .withColumn("quantity", safe_cast("quantity", "int"))
        .withColumn("price", safe_cast("price", "decimal(10,2)"))
        .withColumn("discount", safe_cast("discount", "decimal(3,2)"))
        .withColumn("profit", safe_cast("profit", "decimal(10,2)"))  # no floor -- negative profit is valid
        .withColumn(
            "quantity_valid",
            F.col("quantity").isNotNull() & (F.col("quantity") > 0),
        )
        .withColumn(
            "quantity",
            F.when(F.col("quantity_valid"), F.col("quantity")).otherwise(F.lit(None)),
        )
        .withColumn("price_valid", F.col("price").isNotNull() & (F.col("price") > 0))
        .withColumn("profit_valid", F.col("profit").isNotNull())  # profit can be negative, just not null
        .withColumn(
            "discount_valid",
            F.col("discount").isNotNull() & (F.col("discount") >= 0) & (F.col("discount") <= 1),
        )
        .withColumn(
            "ship_date_valid",
            F.col("ship_date").isNotNull() & (F.col("ship_date") >= F.col("order_date")),
        )
    )

    customers_ref = clean_customers_df.select("customer_id").withColumn("customer_exists", F.lit(True))
    products_ref = clean_products_df.select("product_id").withColumn("product_exists", F.lit(True))

    enriched = (
        cleaned
        .join(customers_ref, "customer_id", "left")
        .join(products_ref, "product_id", "left")
        .withColumn("customer_exists", F.coalesce(F.col("customer_exists"), F.lit(False)))
        .withColumn("product_exists", F.coalesce(F.col("product_exists"), F.lit(False)))
        .withColumn(
            "is_valid_order",
            F.col("customer_exists")
            & F.col("product_exists")
            & F.col("quantity_valid")
            & F.col("price_valid")
            & F.col("profit_valid")
            & F.col("discount_valid")
            & F.col("order_date").isNotNull()
            & F.col("ship_date_valid"),
        )
    )

    return enriched.select(
        "row_id", "order_id", "customer_id", "product_id",
        "order_date", "ship_date", "ship_mode",
        "quantity", "price", "discount", "profit",
        "quantity_valid", "price_valid", "discount_valid", "profit_valid", "ship_date_valid",
        "customer_exists", "product_exists", "is_valid_order",
    )

def enrich_orders(clean_orders_df: DataFrame, clean_customers_df: DataFrame,
                   clean_products_df: DataFrame) -> DataFrame:
    """Join validated orders with customer/product dimensions to add
    customer_name, country, product_category, product_sub_category.
 
    Filters to is_valid_order = true only: invalid orders (bad FK, bad
    numeric range, bad date logic) are excluded from any business-facing
    enrichment or downstream aggregation -- they remain visible in
    silver_orders itself (unfiltered) for DQ investigation.
    """
    valid_orders = clean_orders_df.filter(F.col("is_valid_order") == True)  # noqa: E712
 
    customers = clean_customers_df.select("customer_id", "customer_name", "country")
    products = clean_products_df.select("product_id", "category", "sub_category")
 
    return (
        valid_orders
        .join(customers, "customer_id", "left")
        .join(products, "product_id", "left")
        .select(
            "order_id",
            "order_date",
            F.year("order_date").alias("order_year"),
            "customer_id",
            "customer_name",
            "country",
            "product_id",
            F.col("category").alias("product_category"),
            F.col("sub_category").alias("product_sub_category"),
            "quantity",
            "price",
            "discount",
            F.round(F.col("profit"), 2).alias("profit"),
        )
    )