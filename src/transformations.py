from pyspark.sql import functions as F


def clean_products(products_df):

    return (
        products_df
        .select(
            F.trim("Product ID").alias("product_id"),
            F.trim("Category").alias("category"),
            F.trim("Sub-Category").alias("sub_category"),
            F.trim("Product Name").alias("product_name"),
            F.trim("State").alias("state"),
            F.col("Price per product")
             .cast("decimal(18,3)")
             .alias("product_price")
        )
        .filter(
            F.col("product_id").isNotNull() &
            (F.col("product_id") != "")
        )
        .dropDuplicates(["product_id"])
    )


def clean_customers(customers_df):

    return (
        customers_df
        .select(
            F.trim("Customer ID").alias("customer_id"),
            F.trim("Customer Name").alias("customer_name"),
            F.lower(F.trim("email")).alias("email"),
            F.trim("phone").alias("phone"),
            F.trim("address").alias("address"),
            F.trim("Segment").alias("segment"),
            F.trim("Country").alias("country"),
            F.trim("City").alias("city"),
            F.trim("State").alias("state"),
            F.trim("Postal Code").alias("postal_code"),
            F.trim("Region").alias("region")
        )
        .filter(
            F.col("customer_id").isNotNull() &
            (F.col("customer_id") != "")
        )
        .dropDuplicates(["customer_id"])
    )


def clean_orders(orders_df):

    return (
        orders_df
        .select(
            F.col("Row ID").alias("row_id"),
            F.trim("Order ID").alias("order_id"),

            F.to_date(
                F.col("Order Date"),
                "d/M/yyyy"
            ).alias("order_date"),

            F.to_date(
                F.col("Ship Date"),
                "d/M/yyyy"
            ).alias("ship_date"),

            F.trim("Ship Mode").alias("ship_mode"),
            F.trim("Customer ID").alias("customer_id"),
            F.trim("Product ID").alias("product_id"),
            F.col("Quantity").cast("integer").alias("quantity"),
            F.col("Price").cast("decimal(18,2)").alias("price"),
            F.col("Discount").cast("decimal(8,4)").alias("discount"),
            F.col("Profit").cast("decimal(18,2)").alias("profit")
        )
    )


def validate_orders(orders_df):

    valid_condition = (
        F.col("order_id").isNotNull() &
        (F.col("order_id") != "") &
        F.col("order_date").isNotNull() &
        F.col("customer_id").isNotNull() &
        F.col("product_id").isNotNull() &
        F.col("quantity").isNotNull() &
        (F.col("quantity") > 0) &
        F.col("price").isNotNull() &
        F.col("profit").isNotNull()
    )

    valid_orders = orders_df.filter(valid_condition)

    invalid_orders = orders_df.filter(~valid_condition)

    return valid_orders, invalid_orders


def enrich_sales(orders_df, customers_df, products_df):

    return (
        orders_df.alias("o")

        .join(
            customers_df.alias("c"),
            F.col("o.customer_id") == F.col("c.customer_id"),
            "left"
        )

        .join(
            products_df.alias("p"),
            F.col("o.product_id") == F.col("p.product_id"),
            "left"
        )

        .select(
            F.col("o.row_id"),
            F.col("o.order_id"),
            F.col("o.order_date"),
            F.year("o.order_date").alias("year"),
            F.col("o.ship_date"),
            F.col("o.ship_mode"),

            F.col("o.customer_id"),
            F.col("c.customer_name"),
            F.col("c.country"),

            F.col("o.product_id"),
            F.col("p.category"),
            F.col("p.sub_category"),
            F.col("p.product_name"),

            F.col("o.quantity"),
            F.col("o.price"),
            F.col("o.discount"),

            F.round(F.col("o.profit"), 2).alias("profit")
        )
    )


def aggregate_profit(enriched_df):

    return (
        enriched_df
        .groupBy(
            "year",
            "category",
            "sub_category",
            "customer_id",
            "customer_name"
        )
        .agg(
            F.round(
                F.sum("profit"),
                2
            ).alias("total_profit"),

            F.countDistinct(
                "order_id"
            ).alias("total_orders"),

            F.sum(
                "quantity"
            ).alias("total_quantity")
        )
    )