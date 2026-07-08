# =====================================================================
# Customer Segmentation — DQ Tests: End-to-End Validation
# =====================================================================
# Integration-style test: runs the full DQ validation against
# a controlled sample dataset and asserts expected outcomes.
# =====================================================================

import sys
from pathlib import Path

import pytest
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, FloatType, DateType
)
from datetime import date

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from src.pipelines.silver.validation.quality_rules import run_checks
from src.pipelines.silver.validation.business_rules import (
    check_order_customer_integrity,
    check_order_items_integrity,
)


class TestEndToEndDQValidation:
    """
    End-to-end DQ test using controlled samples.
    Verifies that clean data produces zero rejections and
    bad data produces the expected number of violations.
    """

    def test_clean_data_produces_zero_rejections(self, spark, sample_customers_df, sample_orders_df, sample_loyalty_df):
        """All clean fixture data should produce zero DQ rejections."""
        _, cust_rej = run_checks(sample_customers_df, "customers",     "e2e-01", spark)
        _, ord_rej  = run_checks(sample_orders_df,    "orders",        "e2e-02", spark)
        _, loy_rej  = run_checks(sample_loyalty_df,   "loyalty_program","e2e-03", spark)
        total_rejections = cust_rej.count() + ord_rej.count() + loy_rej.count()
        assert total_rejections == 0, f"Expected 0 rejections but got {total_rejections}"

    def test_bad_data_produces_nonzero_rejections(self, spark, bad_customers_df):
        """Bad customer data should produce at least one rejection per violation type."""
        _, rejected = run_checks(bad_customers_df, "customers", "e2e-04", spark)
        assert rejected.count() >= 2  # at least email + future date violations

    def test_business_rule_orphan_orders_detected(self, spark):
        """Orders referencing non-existent customers should be flagged as violations."""
        cust_schema = StructType([
            StructField("customer_id", StringType(), True),
            StructField("email",       StringType(), True),
        ])
        order_schema = StructType([
            StructField("order_id",     StringType(), True),
            StructField("customer_id",  StringType(), True),
            StructField("total_amount", FloatType(),  True),
            StructField("order_date",   DateType(),   True),
        ])
        # C999 does not exist in customers
        customers = spark.createDataFrame([("C001", "a@b.com")], schema=cust_schema)
        orders    = spark.createDataFrame(
            [("O001", "C001", 50.0, date(2023, 1, 1)),
             ("O002", "C999", 75.0, date(2023, 2, 1))],
            schema=order_schema,
        )
        violations = check_order_customer_integrity(orders, customers, "e2e-05")
        assert len(violations) == 1
        assert violations[0]["rule_name"] == "orphan_order_customer_id"
        assert violations[0]["record_key"] == "O002"

    def test_business_rule_clean_orders_no_violations(self, spark, sample_customers_df, sample_orders_df):
        """Clean orders referencing valid customers should produce zero violations."""
        violations = check_order_customer_integrity(
            sample_orders_df, sample_customers_df, "e2e-06"
        )
        assert len(violations) == 0
