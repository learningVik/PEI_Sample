from pyspark.sql import functions as F
from notebooks.2_silver_transformation.py import (
    clean_orders,
    clean_customers,
    clean_products,
    enrich_sales,
    aggregate_profit,
    validate_orders
)


def test_clean_products(products_df):

    result = clean_products(products_df)

    assert result.count() == 2

    row = (
        result
        .filter(F.col("product_id") == "P001")
        .first()
    )

    assert row["category"] == "Furniture"
    assert row["sub_category"] == "Chairs"
    assert float(row["product_price"]) == 81.882


def test_clean_customers(customers_df):

    result = clean_customers(customers_df)

    assert result.count() == 2

    row = (
        result
        .filter(F.col("customer_id") == "C001")
        .first()
    )

    assert row["customer_name"] == "Pierre Wener"
    assert row["email"] == "betty@gmail.com"


def test_clean_orders(orders_df):

    result = clean_orders(orders_df)

    assert result.count() == 3

    row = result.first()

    assert str(row["order_date"]) == "2016-08-21"
    assert row["customer_id"] == "C001"


def test_profit_rounding(orders_df):

    cleaned = clean_orders(orders_df)

    row = (
        cleaned
        .filter(F.col("row_id") == 3)
        .first()
    )

    assert float(row["profit"]) == 45.68


def test_validate_orders(orders_df):

    cleaned = clean_orders(orders_df)

    valid, invalid = validate_orders(cleaned)

    assert valid.count() == 3
    assert invalid.count() == 0


def test_enrich_sales(
    orders_df,
    customers_df,
    products_df
):

    orders = clean_orders(orders_df)

    customers = clean_customers(customers_df)

    products = clean_products(products_df)

    result = enrich_sales(
        orders,
        customers,
        products
    )

    row = (
        result
        .filter(F.col("order_id") == "CA-2016-122581")
        .first()
    )

    assert row["customer_name"] == "Pierre Wener"
    assert row["country"] == "United States"

    assert row["category"] == "Furniture"
    assert row["sub_category"] == "Chairs"

    assert row["year"] == 2016
    assert float(row["profit"]) == 63.69
