import pytest
from pyspark.sql.types import StructType, StructField, StringType, DateType
from datetime import date
from src.transformation.customers import transform_customers

def test_transform_customers_trim_and_lowercase(spark):
    """
    Verifies that names and emails are properly trimmed and lowercased.
    """
    schema = StructType([
        StructField("customer_id", StringType(), True),
        StructField("first_name",  StringType(), True),
        StructField("last_name",   StringType(), True),
        StructField("email",       StringType(), True),
        StructField("phone_number", StringType(), True),
        StructField("signup_channel", StringType(), True),
        StructField("signup_date", DateType(), True),
        StructField("lifecycle_status", StringType(), True),
        StructField("consent_marketing", StringType(), True),
        StructField("consent_data_proc", StringType(), True),
        StructField("created_at", StringType(), True),
        StructField("updated_at", StringType(), True),
    ])
    data = [
        ("C01", "  John ", " Doe  ", " JOHN.DOE@Example.com ", " +1-123-456 ", "web", date(2022, 1, 1), None, None, None, None, None)
    ]
    df = spark.createDataFrame(data, schema=schema)
    res = transform_customers(df)
    row = res.collect()[0]
    
    assert row["first_name"] == "John"
    assert row["last_name"] == "Doe"
    assert row["email"] == "john.doe@example.com"
    assert row["phone_number"] == "+1-123-456"
    assert row["lifecycle_status"] == "active"  # Defaulted
