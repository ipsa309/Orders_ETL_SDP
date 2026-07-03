from pyspark.sql import DataFrame, functions as F


def aggregate_profit(enriched_orders: DataFrame) -> DataFrame:
    """Aggregate profit by year, product_category, product_sub_category,
    and customer -- the lowest-grain cube .
    """
    return (
        enriched_orders
        .groupBy(
            "order_year", "product_category", "product_sub_category",
            "customer_id", "customer_name",
        )
        .agg(F.round(F.sum("profit"), 2).alias("total_profit"))
    )