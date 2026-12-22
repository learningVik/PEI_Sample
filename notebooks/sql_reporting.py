# Databricks notebook source
# constant
DATABASE = "ecommerce"
spark.sql(f"USE {DATABASE}")

# COMMAND ----------

# Profit by Year
profit_by_year = spark.sql("""
    SELECT
        year,
        ROUND(SUM(profit), 2) AS total_profit
    FROM enriched_sales
    GROUP BY year
    ORDER BY year
""")
display(profit_by_year)

# COMMAND ----------

# Profit by Year + Product Category

profit_by_year_category = spark.sql("""
    SELECT
        year,
        category,
        ROUND(SUM(profit), 2) AS total_profit
    FROM enriched_sales
    GROUP BY
        year,
        category
    ORDER BY
        year,
        category
""")

display(profit_by_year_category)

# COMMAND ----------

# Profit by Customer

profit_by_customer = spark.sql("""
    SELECT
        customer_id,
        customer_name,
        ROUND(SUM(profit), 2) AS total_profit
    FROM enriched_sales
    GROUP BY
        customer_id,
        customer_name
    ORDER BY
        total_profit DESC
""")

display(profit_by_customer)

# COMMAND ----------

# 5. Profit by Customer + Year

profit_by_customer_year = spark.sql("""
    SELECT
        customer_id,
        customer_name,
        year,
        ROUND(SUM(profit), 2) AS total_profit
    FROM enriched_sales
    GROUP BY
        customer_id,
        customer_name,
        year
    ORDER BY
        customer_name,
        year
""")

display(profit_by_customer_year)

# COMMAND ----------

print("All SQL reporting queries completed successfully.")
