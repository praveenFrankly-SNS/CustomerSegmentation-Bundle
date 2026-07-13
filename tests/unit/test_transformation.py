import pytest
from pyspark.sql.types import StructType, StructField, StringType, DateType, IntegerType, BooleanType
from datetime import date
from src.transformation.customers import transform_customers

def test_transform_customers_trim_and_lowercase(spark):
    """
    Verifies that names and emails are properly trimmed and lowercased.
    """
    schema = StructType([
        StructField("customer_id", StringType(), True),
        StructField("customer_code", StringType(), True),
        StructField("first_name",  StringType(), True),
        StructField("last_name",   StringType(), True),
        StructField("gender",      StringType(), True),
        StructField("date_of_birth", DateType(), True),
        StructField("age",         IntegerType(), True),
        StructField("email",       StringType(), True),
        StructField("phone_number", StringType(), True),
        StructField("registration_date", DateType(), True),
        StructField("status",      StringType(), True),
        StructField("archetype",   StringType(), True),
        StructField("signup_channel", StringType(), True),
        StructField("consent_marketing", BooleanType(), True),
        StructField("consent_data_proc", BooleanType(), True),
        StructField("loyalty_account_id", StringType(), True),
        StructField("created_at",  StringType(), True),
        StructField("updated_at",  StringType(), True),
    ])
    data = [
        ("C01", "C_CODE", "  John ", " Doe  ", "M", date(1990, 1, 1), 33, " JOHN.DOE@Example.com ", " +1-123-456 ", date(2022, 1, 1), "active", "standard", "web", None, None, None, None, None)
    ]
    df = spark.createDataFrame(data, schema=schema)
    res = transform_customers(df)
    row = res.collect()[0]
    
    assert row["first_name"] == "John"
    assert row["last_name"] == "Doe"
    assert row["email"] == "john.doe@example.com"
    assert row["phone_number"] == "+1-123-456"
    assert row["consent_marketing"] is False  # Coalesced
    assert row["consent_data_proc"] is True   # Coalesced
