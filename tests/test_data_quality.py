from pyspark.sql import functions as F

from notebooks.2_silver_transformation.py import (
    clean_orders,
    clean_customers,
    clean_products,
    enrich_sales,
    aggregate_profit,
    validate_orders
)


def test_negative_quantity_rejected(
    orders_df
):

    invalid_input = orders_df.withColumn(
        "Quantity",
        F.when(
            F.col("Row ID") == 1,
            -5
        ).otherwise(F.col("Quantity"))
    )

    cleaned = clean_orders(invalid_input)

    valid, invalid = validate_orders(cleaned)

    assert valid.count() == 2
    assert invalid.count() == 1


def test_null_order_id_rejected(
    orders_df
):

    invalid_input = orders_df.withColumn(
        "Order ID",
        F.when(
            F.col("Row ID") == 1,
            None
        ).otherwise(F.col("Order ID"))
    )

    cleaned = clean_orders(invalid_input)

    valid, invalid = validate_orders(cleaned)

    assert valid.count() == 2
    assert invalid.count() == 1


def test_duplicate_product_removal(
    products_df
):

    duplicate_df = products_df.union(
        products_df.limit(1)
    )

    result = clean_products(duplicate_df)

    assert result.count() == 2


def test_duplicate_customer_removal(
    customers_df
):

    duplicate_df = customers_df.union(
        customers_df.limit(1)
    )

    result = clean_customers(duplicate_df)

    assert result.count() == 2


def test_missing_customer_preserves_order(
    spark,
    orders_df,
    customers_df,
    products_df
):

    cleaned_orders = clean_orders(orders_df)

    cleaned_customers = clean_customers(customers_df)

    cleaned_products = clean_products(products_df)

    missing_customer_orders = (
        cleaned_orders
        .withColumn(
            "customer_id",
            F.lit("UNKNOWN")
        )
    )

    result = (
        missing_customer_orders
        .join(
            cleaned_customers,
            "customer_id",
            "left"
        )
    )

    assert result.count() == 3

    assert (
        result.filter(
            F.col("customer_name").isNull()
        ).count()
    ) == 3


def test_negative_profit_is_valid(
    orders_df
):

    input_df = orders_df.withColumn(
        "Profit",
        F.when(
            F.col("Row ID") == 1,
            -50.25
        ).otherwise(F.col("Profit"))
    )

    cleaned = clean_orders(input_df)

    valid, invalid = validate_orders(cleaned)

    assert valid.count() == 3
    assert invalid.count() == 0
