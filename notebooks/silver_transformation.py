# Databricks notebook source
# Imports
from pyspark.sql import functions as F
from pyspark.sql.window import Window

# COMMAND ----------

# variables/constants
DATABASE = "ecommerce"
spark.sql(f"USE {DATABASE}")

# COMMAND ----------

# Clean Products
def clean_products(products_df):
    return (
        products_df
        .select(
            F.trim(F.col("Product ID")).alias("product_id"),
            F.trim(F.col("Category")).alias("category"),
            F.trim(F.col("Sub-Category")).alias("sub_category"),
            F.trim(F.col("Product Name")).alias("product_name"),
            F.trim(F.col("State")).alias("state"),
            F.col("Price per product")
            .cast("decimal(18,3)")
            .alias("product_price")
        )
        .filter(
            F.col("product_id").isNotNull() &
            (F.col("product_id") != "")
        )
        .filter(
            F.col("product_price").isNotNull() &
            (F.col("product_price") >= 0)
        )
        .dropDuplicates(["product_id"])
    )

products_raw = spark.table("raw_products")
products_clean = clean_products(products_raw)
print("Clean product count:", products_clean.count())

# COMMAND ----------

# Clean Customers
def clean_customers(customers_df):
    return (
        customers_df
        .select(
            F.trim(F.col("Customer ID")).alias("customer_id"),
            F.trim(F.col("Customer Name")).alias("customer_name"),
            F.lower(F.trim(F.col("email"))).alias("email"),
            F.trim(F.col("phone")).alias("phone"),
            F.trim(F.col("address")).alias("address"),
            F.trim(F.col("Segment")).alias("segment"),
            F.trim(F.col("Country")).alias("country"),
            F.trim(F.col("City")).alias("city"),
            F.trim(F.col("State")).alias("state"),
            F.trim(F.col("Postal Code")).alias("postal_code"),
            F.trim(F.col("Region")).alias("region")
        )
        .filter(
            F.col("customer_id").isNotNull() &
            (F.col("customer_id") != "")
        )
        .dropDuplicates(["customer_id"])
    )

customers_raw = spark.table("raw_customers")
customers_clean = clean_customers(customers_raw)
print("Clean customer count:", customers_clean.count())

# COMMAND ----------

# Clean Orders
def clean_orders(orders_df):
    return (
        orders_df
        .select(
            F.col("Row ID").alias("row_id"),
            F.trim(F.col("Order ID")).alias("order_id"),
            F.to_date(
                F.col("Order Date"),
                "d/M/yyyy"
            ).alias("order_date"),
            F.to_date(
                F.col("Ship Date"),
                "d/M/yyyy"
            ).alias("ship_date"),
            F.trim(F.col("Ship Mode")).alias("ship_mode"),
            F.trim(F.col("Customer ID")).alias("customer_id"),
            F.trim(F.col("Product ID")).alias("product_id"),
            F.col("Quantity")
            .cast("integer")
            .alias("quantity"),
            F.col("Price")
            .cast("decimal(18,2)")
            .alias("price"),
            F.col("Discount")
            .cast("decimal(8,4)")
            .alias("discount"),
            F.col("Profit")
            .cast("decimal(18,2)")
            .alias("profit")
        )
    )

orders_raw = spark.table("raw_orders")
orders_clean = clean_orders(orders_raw)
print("Cleaned order count:", orders_clean.count())

# COMMAND ----------

# Validate orders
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
        F.col("profit").isNotNull() &
        (F.col("price") >= 0) &
        F.col("discount").isNotNull() &
        F.col("discount").between(0, 1)
    )

    valid_df = orders_df.filter(valid_condition)
    invalid_df = orders_df.filter(~valid_condition)
    return valid_df, invalid_df


valid_orders, invalid_orders = validate_orders(orders_clean)
print("Valid orders:", valid_orders.count())
print("Invalid orders:", invalid_orders.count())

# COMMAND ----------

# Save rejected records

(
    invalid_orders.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("rejected_orders")
)

# COMMAND ----------

# Remove duplicate orders deterministically
orders_deduplicated = (
    valid_orders
    .dropDuplicates(["row_id"])
)

# COMMAND ----------

# Create enriched customer-product table
customer_product_df = (
    orders_deduplicated
    .select(
        "customer_id",
        "product_id"
    )
    .dropDuplicates()
    .join(
        customers_clean,
        on="customer_id",
        how="inner"
    )
    .join(
        products_clean,
        on="product_id",
        how="inner"
    )
)

(
    customer_product_df.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("enriched_customers_products")
)

# COMMAND ----------

# Create enriched sales master table

enriched_sales_df = (
    orders_deduplicated.alias("o")
    .join(
        customers_clean.alias("c"),
        F.col("o.customer_id") == F.col("c.customer_id"),
        "left"
    )
    .join(
        products_clean.alias("p"),
        F.col("o.product_id") == F.col("p.product_id"),
        "left"
    )
    .select(
        F.col("o.row_id"),
        F.col("o.order_id"),
        F.col("o.order_date"),
        F.year(
            F.col("o.order_date")
        ).alias("year"),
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
        F.round(
            F.col("o.profit"),
            2
        ).alias("profit"),
        F.when(
            F.col("c.customer_id").isNull(),
            "MISSING_CUSTOMER"
        ).otherwise("MATCHED").alias("customer_status"),
        F.when(
            F.col("p.product_id").isNull(),
            "MISSING_PRODUCT"
        ).otherwise("MATCHED").alias("product_status")
    )
)

# COMMAND ----------

# Save enriched sales table
(
    enriched_sales_df.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .partitionBy("year")
    .saveAsTable("enriched_sales")
)

# COMMAND ----------

# Validate enriched table

display(
    spark.table("enriched_sales").limit(20)
)
print(
    "Enriched sales count:",
    spark.table("enriched_sales").count()
)
print(
    "Customer-product count:",
    spark.table("enriched_customers_products").count()
)

# COMMAND ----------

print("Silver transformation completed successfully.")
