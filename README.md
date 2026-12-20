# This doc contains each notebook and their functions in brief

1. notebooks/__init__.py
Initializes the notebooks directory as a Python package.
Provides package-level documentation.
Helps organize the Databricks pipeline modules.
Does not contain any business transformation logic.
Can remain empty if package initialization is not required.

2. notebooks/01_bronze_ingestion.py
Reads the three source datasets: Product CSV, Customer Excel, and Order JSON.
Defines the required Spark schemas and ingestion configurations.
Loads the source data into PySpark DataFrames.
Stores the original datasets as Delta tables in the Bronze layer.
Validates raw table creation and displays initial record counts.

3. notebooks/02_silver_transformation.py
Reads the Bronze raw tables and standardizes column names and data types.
Cleans product, customer, and order records by handling nulls, invalid values, and duplicates.
Separates valid and invalid orders and stores rejected records.
Joins customer and product information with orders to create enriched datasets.
Creates the enriched customer-product table and the enriched sales master table.

4. notebooks/03_gold_aggregation.py
Reads the enriched sales master table from the Silver layer.
Groups sales data by year, product category, subcategory, and customer.
Calculates total profit, total orders, and total quantity.
Rounds aggregated profit to two decimal places.
Stores the final business-ready aggregation as a Gold Delta table.

5. notebooks/04_sql_reporting.py
Reads the enriched sales master table using Spark SQL.
Calculates total profit grouped by year.
Calculates total profit grouped by year and product category.
Calculates total profit grouped by customer and by customer with year.
Displays the four requested business reporting outputs.

6. tests/__init__.py
Initializes the tests directory as a Python package.
Organizes all pytest test modules.
Provides package-level documentation.
Does not contain test execution logic.
Can remain empty.

7. tests/conftest.py
Defines reusable pytest fixtures for the project.
Creates a shared SparkSession for running PySpark tests.
Provides sample Product, Customer, and Order DataFrames.
Supplies consistent test data to multiple test modules.
Reduces duplicate test setup code and ensures test isolation.

8. tests/test_transformations.py
Tests product, customer, and order cleaning functions.
Validates order date conversion and profit rounding.
Verifies customer and product enrichment through joins.
Checks that invalid orders are correctly identified.
Ensures the enriched sales master table contains the expected information.

9. tests/test_aggregations.py
Tests the Gold-layer profit aggregation logic.
Validates profit calculations by year and customer.
Checks grouping by year, category, subcategory, and customer.
Verifies total order counts and quantities.
Ensures aggregation results match expected business calculations.

10. tests/test_data_quality.py
Tests handling of null and invalid order records.
Verifies duplicate customer and product removal.
Checks rejection of negative and zero quantities.
Ensures negative profit values are accepted as valid business records.
Tests handling of missing customer information without losing orders.

11. requirements.txt
Lists the Python dependencies required by the project.
Includes PySpark for distributed data processing.
Includes pytest for automated unit testing.
Includes Chispa for PySpark DataFrame comparisons.
Includes Pandas and openpyxl for Excel ingestion.