from pyspark.sql import functions as F

from notebooks.2_silver_transformation.py import (
    clean_orders,
    clean_customers,
    clean_products,
    enrich_sales,
    aggregate_profit
)


def test_profit_aggregation(
    orders_df,
    customers_df,
    products_df
):

    orders = clean_orders(orders_df)

    customers = clean_customers(customers_df)

    products = clean_products(products_df)

    enriched = enrich_sales(
        orders,
        customers,
        products
    )

    result = aggregate_profit(enriched)

    assert result.count() == 3

    row = (
        result
        .filter(
            (F.col("year") == 2016) &
            (F.col("customer_id") == "C001")
        )
        .filter(F.col("category") == "Furniture")
        .first()
    )

    assert float(row["total_profit"]) == 63.69
    assert row["total_orders"] == 1
    assert row["total_quantity"] == 7


def test_profit_by_customer_and_year(
    orders_df,
    customers_df,
    products_df
):

    enriched = enrich_sales(
        clean_orders(orders_df),
        clean_customers(customers_df),
        clean_products(products_df)
    )

    result = (
        enriched
        .groupBy(
            "customer_id",
            "year"
        )
        .agg(
            F.round(
                F.sum("profit"),
                2
            ).alias("total_profit")
        )
    )

    row = (
        result
        .filter(
            (F.col("customer_id") == "C001") &
            (F.col("year") == 2016)
        )
        .first()
    )

    assert float(row["total_profit"]) == 83.69


def test_profit_by_year(
    orders_df
):

    enriched = clean_orders(orders_df)

    result = (
        enriched
        .withColumn(
            "year",
            F.year("order_date")
        )
        .groupBy("year")
        .agg(
            F.round(
                F.sum("profit"),
                2
            ).alias("total_profit")
        )
    )

    row = (
        result
        .filter(F.col("year") == 2016)
        .first()
    )

    assert float(row["total_profit"]) == 83.69
