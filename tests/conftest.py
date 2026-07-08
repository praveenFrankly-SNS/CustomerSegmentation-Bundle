# =====================================================================
# Customer Segmentation — Tests: conftest.py
# =====================================================================
# Shared PySpark fixtures for unit and DQ tests.
# Run with: pytest tests/ -v
# =====================================================================

import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType,
    FloatType, DateType, DecimalType
)
from datetime import date


@pytest.fixture(scope="session")
def spark():
    """Creates a local SparkSession for the test session."""
    session = (
        SparkSession.builder
        .master("local[2]")
        .appName("CustomerSegmentationTests")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.default.parallelism", "2")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


@pytest.fixture
def sample_customers_df(spark):
    """Clean customer sample — all rows should pass DQ checks."""
    schema = StructType([
        StructField("customer_id",    StringType(), True),
        StructField("email",          StringType(), True),
        StructField("signup_date",    DateType(),   True),
        StructField("lifecycle_status", StringType(), True),
    ])
    data = [
        ("C001", "alice@example.com",  date(2022, 1, 15), "active"),
        ("C002", "bob@example.com",    date(2021, 6, 10), "active"),
        ("C003", "carol@example.com",  date(2023, 3, 20), "inactive"),
    ]
    return spark.createDataFrame(data, schema=schema)


@pytest.fixture
def bad_customers_df(spark):
    """Customer sample with known DQ violations."""
    schema = StructType([
        StructField("customer_id",    StringType(), True),
        StructField("email",          StringType(), True),
        StructField("signup_date",    DateType(),   True),
        StructField("lifecycle_status", StringType(), True),
    ])
    data = [
        (None,   "alice@example.com",  date(2022, 1, 15), "active"),   # null customer_id
        ("C002", "not-an-email",       date(2021, 6, 10), "active"),   # bad email
        ("C003", "carol@example.com",  date(2099, 1, 1),  "inactive"), # future signup
    ]
    return spark.createDataFrame(data, schema=schema)


@pytest.fixture
def sample_orders_df(spark):
    """Clean orders sample — all rows should pass DQ checks."""
    schema = StructType([
        StructField("order_id",      StringType(),  True),
        StructField("customer_id",   StringType(),  True),
        StructField("total_amount",  FloatType(),   True),
        StructField("order_date",    DateType(),    True),
        StructField("promotion_id",  StringType(),  True),
    ])
    data = [
        ("O001", "C001", 120.50, date(2023, 5, 10), None),
        ("O002", "C002", 89.99,  date(2023, 6, 1),  "P001"),
        ("O003", "C001", 250.00, date(2023, 7, 15), None),
    ]
    return spark.createDataFrame(data, schema=schema)


@pytest.fixture
def sample_loyalty_df(spark):
    """Clean loyalty sample."""
    schema = StructType([
        StructField("loyalty_id",     StringType(),  True),
        StructField("customer_id",    StringType(),  True),
        StructField("loyalty_tier",   StringType(),  True),
        StructField("current_points", IntegerType(), True),
    ])
    data = [
        ("L001", "C001", "gold",    1500),
        ("L002", "C002", "silver",  300),
        ("L003", "C003", "bronze",  50),
    ]
    return spark.createDataFrame(data, schema=schema)
