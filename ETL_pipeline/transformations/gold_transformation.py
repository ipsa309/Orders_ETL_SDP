from pyspark import pipelines as dp
from gold_logic import aggregate_profit


@dp.table(
    name="gold_profit_agg",
    comment=(
        "Business-level aggregate: profit by year, product_category, "
        "product_sub_category, and customer. One row per grouping "
        "combination -- consumption-ready for BI without further joins "
    ),
    table_properties={"quality": "gold", "delta.columnMapping.mode": "name"},
)
def gold_profit_agg():
    return aggregate_profit(dp.read("silver_enriched_orders"))