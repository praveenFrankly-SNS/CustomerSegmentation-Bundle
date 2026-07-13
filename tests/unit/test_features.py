import pytest
from datetime import date
from pyspark.sql.types import StructType, StructField, StringType, DateType, FloatType, IntegerType
from src.feature_engineering.rfm import calculate_rfm_metrics
from src.feature_engineering.spending import calculate_spending_metrics
from src.feature_engineering.loyalty import calculate_loyalty_metrics

def test_calculate_rfm_metrics(spark):
    schema = StructType([
        StructField("order_id", StringType(), True),
        StructField("customer_id", StringType(), True),
        StructField("total_amount", FloatType(), True),
        StructField("order_date", DateType(), True),
    ])
    data = [
        ("O1", "C01", 100.0, date(2023, 6, 1)),
        ("O2", "C01", 150.0, date(2023, 6, 5)),
        ("O3", "C02", 50.0,  date(2023, 6, 10))
    ]
    df = spark.createDataFrame(data, schema=schema)
    res = calculate_rfm_metrics(df, "2023-06-12")
    rows = res.collect()
    
    c01_row = [r for r in rows if r["customer_id"] == "C01"][0]
    assert c01_row["total_orders"] == 2
    assert c01_row["total_spend"] == 250.0
    assert c01_row["recency_days"] == 7  # 2023-06-12 minus 2023-06-05

def test_calculate_spending_metrics(spark):
    schema = StructType([
        StructField("customer_id", StringType(), True),
        StructField("total_amount", FloatType(), True),
    ])
    data = [
        ("C01", 100.0),
        ("C01", 200.0),
    ]
    df = spark.createDataFrame(data, schema=schema)
    res = calculate_spending_metrics(df)
    row = res.collect()[0]
    
    assert row["avg_order_value"] == 150.0
    assert row["max_order_amount"] == 200.0
    assert row["min_order_amount"] == 100.0

def test_calculate_loyalty_metrics(spark):
    schema = StructType([
        StructField("loyalty_id", StringType(), True),
        StructField("customer_id", StringType(), True),
        StructField("loyalty_tier", StringType(), True),
        StructField("current_points", IntegerType(), True),
        StructField("joined_at", DateType(), True),
    ])
    data = [
        ("L1", "C01", "gold", 500, date(2023, 1, 1))
    ]
    df = spark.createDataFrame(data, schema=schema)
    res = calculate_loyalty_metrics(df, "2023-06-01")
    row = res.collect()[0]
    
    assert row["loyalty_tier"] == "gold"
    assert row["loyalty_points"] == 500
    assert row["loyalty_tier_code"] == 3
    assert row["loyalty_tenure_days"] == 151  # days between 2023-01-01 and 2023-06-01
