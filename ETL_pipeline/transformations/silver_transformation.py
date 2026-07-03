from pyspark import pipelines as dp
from silver_logic import clean_customers, clean_products, clean_orders,enrich_orders

@dp.table(
    name="silver_customer",
    comment="Cleaned, conformed customer dimension -- one row per customer_id.",
    table_properties={"quality": "silver", "delta.columnMapping.mode": "name"},
)

@dp.expect_or_drop("valid_customer_id", "customer_id IS NOT NULL")
def silver_customers():
    return clean_customers(dp.read("bronze_customer"))

@dp.table(
    name="silver_product",
    comment="Deduplicated, cleaned product dimension.",
    table_properties={"quality": "silver", "delta.columnMapping.mode": "name"},
)

@dp.expect_or_drop("valid_product_id", "product_id IS NOT NULL")
def silver_products():
    return clean_products(dp.read("bronze_product"))

@dp.table(
    name="silver_order",
    comment=(
        "Cleaned order fact -- typed (INT/DECIMAL per spec), dates parsed, "
        "deduplicated. Foreign-key existence, numeric ranges, and "
        "ship_date >= order_date are all validated and exposed as "
        "queryable boolean columns (is_valid_order and friends) rather "
        "than silently dropped -- see silver_logic.clean_orders."
    ),
    table_properties={"quality": "silver", "delta.columnMapping.mode": "name"},
)
@dp.expect_or_drop("valid_order_id", "order_id IS NOT NULL")
@dp.expect("valid_order_flag", "is_valid_order = true")
def silver_orders():
    return clean_orders(
        dp.read("bronze_order"),
        dp.read("silver_customer"),
        dp.read("silver_product"),
    )

@dp.table(
    name="silver_enriched_orders",
    comment=(
        "Order-line grain, enriched with customer_name/country and "
        "product_category/product_sub_category. profit rounded to 2dp. "
        "Filters to is_valid_order = true -- invalid rows stay visible "
        "in silver_orders for DQ investigation but don't flow into "
        "business-facing enrichment. Still order-line grain (not "
        "aggregated), which is why this is silver, not gold."
    ),
    table_properties={"quality": "silver", "delta.columnMapping.mode": "name"},
)
def silver_enriched_orders():
    # Batch reads here: enrich_orders' join needs a current, complete view
    # of all three inputs to correctly filter is_valid_order = true and
    return enrich_orders(
        dp.read("silver_order"),
        dp.read("silver_customer"),
        dp.read("silver_product"),
    )