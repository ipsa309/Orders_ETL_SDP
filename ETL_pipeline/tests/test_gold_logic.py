import sys
import pytest
from pyspark.sql import functions as F
from pathlib import Path

# Add the transformations directory to sys.path so we can import go_ldlogic
sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "transformations"))

from gold_logic import aggregate_profit

ENRICHED_ORDER_COLS = [
    "order_id", "order_date", "order_year", "customer_id", "customer_name",
    "country", "product_id", "product_category", "product_sub_category",
    "quantity", "price", "discount", "profit",
]


def _enriched_row(order_id="O1", order_year=2016, customer_id="C1", customer_name="Alice",
                   country="USA", product_id="P1", product_category="Furniture",
                   product_sub_category="Chairs", profit=100.00):
    from datetime import date
    return (order_id, date(order_year, 1, 1), order_year, customer_id, customer_name,
            country, product_id, product_category, product_sub_category,
            7, 573.17, 0.3, profit)


class TestAggregateProfit:
    def test_sums_profit_within_one_group(self, spark):
        df = spark.createDataFrame(
            [_enriched_row(order_id="O1", profit=100.00), _enriched_row(order_id="O2", profit=50.00)],
            ENRICHED_ORDER_COLS,
        )
        result = aggregate_profit(df).collect()
        assert len(result) == 1  # both rows share all grouping columns -- one group
        assert float(result[0]["total_profit"]) == 150.00

    def test_separates_groups_by_year(self, spark):
        df = spark.createDataFrame(
            [_enriched_row(order_year=2016, profit=100.00), _enriched_row(order_year=2017, profit=50.00)],
            ENRICHED_ORDER_COLS,
        )
        result = aggregate_profit(df).collect()
        assert len(result) == 2
        totals_by_year = {r["order_year"]: float(r["total_profit"]) for r in result}
        assert totals_by_year == {2016: 100.00, 2017: 50.00}

    def test_separates_groups_by_product_category(self, spark):
        df = spark.createDataFrame(
            [
                _enriched_row(product_category="Furniture", profit=100.00),
                _enriched_row(product_category="Technology", profit=50.00),
            ],
            ENRICHED_ORDER_COLS,
        )
        result = aggregate_profit(df).collect()
        assert len(result) == 2

    def test_separates_groups_by_product_sub_category(self, spark):
        df = spark.createDataFrame(
            [
                _enriched_row(product_category="Furniture", product_sub_category="Chairs", profit=100.00),
                _enriched_row(product_category="Furniture", product_sub_category="Tables", profit=50.00),
            ],
            ENRICHED_ORDER_COLS,
        )
        result = aggregate_profit(df).collect()
        assert len(result) == 2  # same category, different sub_category -- must stay separate

    def test_separates_groups_by_customer(self, spark):
        df = spark.createDataFrame(
            [
                _enriched_row(customer_id="C1", customer_name="Alice", profit=100.00),
                _enriched_row(customer_id="C2", customer_name="Bob", profit=50.00),
            ],
            ENRICHED_ORDER_COLS,
        )
        result = aggregate_profit(df).collect()
        assert len(result) == 2

    def test_output_grain_is_one_row_per_group_not_per_order(self, spark):
        # Documents the gold distinction from silver_enriched_orders:
        # 3 input order rows, all sharing the same grouping columns,
        df = spark.createDataFrame(
            [_enriched_row(order_id="O1"), _enriched_row(order_id="O2"), _enriched_row(order_id="O3")],
            ENRICHED_ORDER_COLS,
        )
        result = aggregate_profit(df).collect()
        assert len(result) == 1


    def test_negative_profit_reduces_total_correctly(self, spark):
        # A loss-making order line should pull the aggregate down, not
        # be excluded or treated specially -- profit can legitimately
        # be negative (established back in silver_logic.clean_orders).
        df = spark.createDataFrame(
            [_enriched_row(profit=100.00), _enriched_row(profit=-30.00)],
            ENRICHED_ORDER_COLS,
        )
        result = aggregate_profit(df).collect()[0]
        assert float(result["total_profit"]) == 70.00