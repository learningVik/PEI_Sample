import pytest

from pyspark.sql import SparkSession
from pyspark.sql.types import *

@pytest.fixture(scope="session")
def spark():

    spark = (
        SparkSession.builder
        .master("local[*]")
        .appName("Ecommerce-Pytest")
        .getOrCreate()
    )
    yield spark
    spark.stop()


@pytest.fixture
def products_df(spark):

    data = [
        (
            "P001",
            "Furniture",
            "Chairs",
            "Leather Chair",
            "New York",
            81.882
        ),
        (
            "P002",
            "Technology",
            "Phones",
            "Mobile Phone",
            "California",
            500.00
        )
    ]

    schema = StructType([
        StructField("Product ID", StringType(), True),
        StructField("Category", StringType(), True),
        StructField("Sub-Category", StringType(), True),
        StructField("Product Name", StringType(), True),
        StructField("State", StringType(), True),
        StructField("Price per product", DoubleType(), True)
    ])

    return spark.createDataFrame(data, schema)


@pytest.fixture
def customers_df(spark):

    data = [
        (
            "C001",
            "Pierre Wener",
            "BETTY@GMAIL.COM",
            "4215800902",
            "New York",
            "Consumer",
            "United States",
            "Louisville",
            "Colorado",
            "80027",
            "West"
        ),
        (
            "C002",
            "John Smith",
            "john@gmail.com",
            "1234567890",
            "California",
            "Corporate",
            "Canada",
            "Toronto",
            "Ontario",
            "M5V",
            "East"
        )
    ]

    schema = StructType([
        StructField("Customer ID", StringType(), True),
        StructField("Customer Name", StringType(), True),
        StructField("email", StringType(), True),
        StructField("phone", StringType(), True),
        StructField("address", StringType(), True),
        StructField("Segment", StringType(), True),
        StructField("Country", StringType(), True),
        StructField("City", StringType(), True),
        StructField("State", StringType(), True),
        StructField("Postal Code", StringType(), True),
        StructField("Region", StringType(), True)
    ])

    return spark.createDataFrame(data, schema)


@pytest.fixture
def orders_df(spark):

    data = [
        (
            1,
            "CA-2016-122581",
            "21/8/2016",
            "25/8/2016",
            "Standard Class",
            "C001",
            "P001",
            7,
            573.17,
            0.3,
            63.69
        ),
        (
            2,
            "CA-2016-122582",
            "22/8/2016",
            "26/8/2016",
            "Second Class",
            "C001",
            "P002",
            2,
            100.00,
            0.1,
            20.00
        ),
        (
            3,
            "CA-2017-122583",
            "10/5/2017",
            "12/5/2017",
            "First Class",
            "C002",
            "P002",
            3,
            300.00,
            0.0,
            45.678
        )
    ]

    schema = StructType([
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

    return spark.createDataFrame(data, schema)