# Databricks notebook source
# Imports
from pyspark.sql import functions as F

# COMMAND ----------

# variables/constant
DATABASE = "ecommerce"
spark.sql(f"USE {DATABASE}")

# COMMAND ----------

# Read enriched sales
enriched_sales_df = spark.table("enriched_sales")

# COMMAND ----------

# Aggregate profit
profit_aggregate_df = (
    enriched_sales_df \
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

# COMMAND ----------

# Save Gold agg table
(
    profit_aggregate_df.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(
        "profit_by_year_category_subcategory_customer"
    )
)

# COMMAND ----------

# Display final aggregate

gold_df = spark.table(
    "profit_by_year_category_subcategory_customer"
)
display(
    gold_df.orderBy(
        "year",
        "category",
        "sub_category",
        "customer_name"
    )
)

# COMMAND ----------

# Validation

print("Gold records:", gold_df.count())

print("Total profit:", enriched_sales_df.agg(
    F.round(F.sum("profit"), 2).alias("total")
).first()["total"])

# COMMAND ----------

print("Gold aggregation completed successfully.")
