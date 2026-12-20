# Databricks notebook source
# Databricks notebook source
# Import libraries

from pyspark.sql import functions as F
from pyspark.sql.types import *
import pandas as pd

# COMMAND ----------

# variables and constant
DATABASE = "ecommerce"
PRODUCT_PATH = "/Volumes/main/ecommerce/raw/products/"
CUSTOMER_PATH = "/Volumes/main/ecommerce/raw/customers/customers.xlsx"
ORDER_PATH = "/Volumes/main/ecommerce/raw/orders/"

# Create/use database
spark.sql(f"CREATE DATABASE IF NOT EXISTS {DATABASE}")
spark.sql(f"USE {DATABASE}")

# COMMAND ----------

# Read Product CSV
products_df = (
    spark.read
    .option("header", True)
    .option("inferSchema", False)
    .option("mode", "PERMISSIVE")
    .csv(PRODUCT_PATH)
)
print("Product records:", products_df.count())
display(products_df.limit(10))

# COMMAND ----------

# Read Customer Excel using pandas.
customer_pdf = pd.read_excel(
    CUSTOMER_PATH,
    dtype=str
)
customers_df = spark.createDataFrame(customer_pdf)
print("Customer records:", customers_df.count())
display(customers_df.limit(10))

# COMMAND ----------

# Read Orders from JSON file
orders_schema = StructType([
    StructField("Row ID", IntegerType(), True),
    StructField("Order ID", StringType(), True),
    StructField("Order Date", StringType(), True),
    StructField("Ship Date", StringType(), True),
    StructField("Ship Mode", StringType(), True),
    StructField("Customer ID", StringType(), True),
    StructField("Product ID", StringType(), True),
    StructField("Quantity", IntegerType(), True),
    StructField("Price", DoubleType(), True),
    StructField("Discount", DoubleType(), True),
    StructField("Profit", DoubleType(), True)
])

orders_df = (
    spark.read
    .schema(orders_schema)
    .option("multiLine", True)
    .option("mode", "PERMISSIVE")
    .json(ORDER_PATH)
)
print("Order records:", orders_df.count())
display(orders_df.limit(10))

# COMMAND ----------

# Create raw Delta tables
def save_raw_table(df, table_name):
    (
        df.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(f"{DATABASE}.{table_name}")
    )
    print(f"Created table: {table_name}")

save_raw_table(products_df, "raw_products")
save_raw_table(customers_df, "raw_customers")
save_raw_table(orders_df, "raw_orders")

# COMMAND ----------

# Validate table creation
tables = [
    "raw_products",
    "raw_customers",
    "raw_orders"
]
for table in tables:
    print(f"\nValidating {table}")
    df = spark.table(f"{DATABASE}.{table}")
    print("Count:", df.count())
    df.printSchema()

# COMMAND ----------

print("Bronze ingestions were successful.")
