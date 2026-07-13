import pytest
from datetime import date
from pyspark.sql.types import StructType, StructField, StringType, DateType
from src.transformation.quality import run_entity_quality_checks

def test_run_entity_quality_checks_customers(spark):
    """
    Verifies that run_entity_quality_checks partitions valid/invalid rows correctly.
    """
    schema = StructType([
        StructField("customer_id", StringType(), True),
        StructField("email",       StringType(), True),
        StructField("registration_date", DateType(), True),
        StructField("lifecycle_status", StringType(), True),
    ])
    
    # Row 1: Valid
    # Row 2: Null customer_id (invalid)
    # Row 3: Future date (invalid)
    # Row 4: Duplicate customer_id (will be removed as duplicate)
    data = [
        ("C01", "alice@example.com", date(2023, 1, 1), "active"),
        (None,  "bob@example.com",   date(2023, 1, 1), "active"),
        ("C02", "charlie@example.com", date(2099, 1, 1), "active"),
        ("C01", "alice2@example.com", date(2023, 1, 1), "active")
    ]
    df = spark.createDataFrame(data, schema=schema)
    passed_df, violations, duplicate_count = run_entity_quality_checks(
        df=df,
        entity_name="customers",
        run_id="test-run",
        spark=spark
    )
    
    assert passed_df.count() == 1  # only C01 (first occurrence) passes
    assert duplicate_count == 1   # C01 has a duplicate
    
    # Violations check
    rule_names = [v["rule_name"] for v in violations]
    assert "null_keys_customer_id" in rule_names
    assert "future_registration_date" in rule_names
