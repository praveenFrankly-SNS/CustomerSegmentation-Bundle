# =====================================================================
# Customer Segmentation — Unit Tests: Silver Quality Rules
# =====================================================================
# Tests that the DQ rules engine correctly partitions rows into
# (passed_df, rejected_df) for each entity type.
# =====================================================================

import sys
from pathlib import Path
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from src.pipelines.silver.validation.quality_rules import run_checks


class TestCustomerQualityRules:

    def test_clean_customers_all_pass(self, spark, sample_customers_df):
        """All clean customer rows should pass DQ checks."""
        passed, rejected = run_checks(sample_customers_df, "customers", "test-run-01", spark)
        assert passed.count() == 3
        assert rejected.count() == 0

    def test_null_customer_id_is_rejected(self, spark, bad_customers_df):
        """Row with null customer_id must appear in rejected_df."""
        passed, rejected = run_checks(bad_customers_df, "customers", "test-run-02", spark)
        null_rejections = rejected.filter("rule_name = 'null_customer_id'").count()
        assert null_rejections >= 1

    def test_bad_email_is_rejected(self, spark, bad_customers_df):
        """Row with invalid email format must appear in rejected_df."""
        passed, rejected = run_checks(bad_customers_df, "customers", "test-run-03", spark)
        email_rejections = rejected.filter("rule_name = 'invalid_email_format'").count()
        assert email_rejections >= 1

    def test_future_signup_date_is_rejected(self, spark, bad_customers_df):
        """Row with future signup_date must appear in rejected_df."""
        passed, rejected = run_checks(bad_customers_df, "customers", "test-run-04", spark)
        future_rejections = rejected.filter("rule_name = 'future_signup_date'").count()
        assert future_rejections >= 1

    def test_rejection_schema_fields(self, spark, bad_customers_df):
        """Rejected DataFrame must contain expected columns."""
        _, rejected = run_checks(bad_customers_df, "customers", "test-run-05", spark)
        expected_cols = {"rejection_id", "run_id", "source_table", "rule_name",
                         "violation_reason", "record_key"}
        assert expected_cols.issubset(set(rejected.columns))


class TestOrderQualityRules:

    def test_clean_orders_all_pass(self, spark, sample_orders_df):
        """All clean order rows should pass DQ checks."""
        passed, rejected = run_checks(sample_orders_df, "orders", "test-run-06", spark)
        assert passed.count() == 3
        assert rejected.count() == 0

    def test_no_rules_entity_passes_all(self, spark, sample_customers_df):
        """An entity with no defined rules should return all rows as passed."""
        passed, rejected = run_checks(sample_customers_df, "unknown_entity", "test-run-07", spark)
        assert passed.count() == sample_customers_df.count()
        assert rejected.count() == 0


class TestLoyaltyQualityRules:

    def test_clean_loyalty_all_pass(self, spark, sample_loyalty_df):
        """All clean loyalty rows should pass DQ checks."""
        passed, rejected = run_checks(sample_loyalty_df, "loyalty_program", "test-run-08", spark)
        assert passed.count() == 3
        assert rejected.count() == 0
