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
from src.transformation.quality import run_entity_quality_checks
from src.transformation.referential_validation import validate_foreign_key


class TestEndToEndDQValidation:
    """
    End-to-end DQ test using controlled samples.
    Verifies that clean data produces zero rejections and
    bad data produces the expected number of violations.
    """

    def test_clean_data_produces_zero_rejections(self, spark, sample_customers_df, sample_orders_df, sample_loyalty_df):
        """All clean fixture data should produce zero DQ rejections."""
        # Align column names to what quality expects
        # customers expects registration_date instead of signup_date
        clean_cust = sample_customers_df.withColumnRenamed("signup_date", "registration_date")
        clean_loy = sample_loyalty_df.withColumnRenamed("loyalty_id", "loyalty_account_id").withColumnRenamed("current_points", "loyalty_points").withColumnRenamed("joined_at", "enrollment_date")
        
        _, cust_rej, _ = run_entity_quality_checks(clean_cust, "customers", "e2e-01", spark)
        _, ord_rej, _  = run_entity_quality_checks(sample_orders_df, "orders", "e2e-02", spark)
        _, loy_rej, _  = run_entity_quality_checks(clean_loy, "loyalty_accounts", "e2e-03", spark)
        
        total_rejections = len(cust_rej) + len(ord_rej) + len(loy_rej)
        assert total_rejections == 0, f"Expected 0 rejections but got {total_rejections}"

    def test_bad_data_produces_nonzero_rejections(self, spark, bad_customers_df):
        """Bad customer data should produce at least one rejection per violation type."""
        # Align column name
        bad_cust = bad_customers_df.withColumnRenamed("signup_date", "registration_date")
        _, rejected, _ = run_entity_quality_checks(bad_cust, "customers", "e2e-04", spark)
        assert len(rejected) >= 2  # at least email + future date violations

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
        _, violations = validate_foreign_key(
            child_df=orders,
            parent_df=customers,
            join_key="customer_id",
            source_table="orders",
            parent_table_name="customers",
            run_id="e2e-05",
            record_key_col="order_id"
        )
        assert len(violations) == 1
        assert violations[0]["rule_name"] == "orphan_customer_id_in_customers"
        assert violations[0]["record_key"] == "O002"

    def test_business_rule_clean_orders_no_violations(self, spark, sample_customers_df, sample_orders_df):
        """Clean orders referencing valid customers should produce zero violations."""
        _, violations = validate_foreign_key(
            child_df=sample_orders_df,
            parent_df=sample_customers_df,
            join_key="customer_id",
            source_table="orders",
            parent_table_name="customers",
            run_id="e2e-06",
            record_key_col="order_id"
        )
        assert len(violations) == 0
