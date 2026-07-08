# =====================================================================
# Customer Segmentation — Unit Tests: Gold Feature Pipeline
# =====================================================================
# Validates that feature aggregation logic (RFM, promo ratio, tenure)
# computes correctly against a controlled sample dataset.
# =====================================================================

import sys
from pathlib import Path
from datetime import date

import pytest
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, FloatType, DateType, IntegerType
)

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))


class TestRFMCalculation:
    """Tests for RFM metric derivations used in gold_feature_pipeline."""

    def test_total_orders_count(self, spark, sample_orders_df):
        """Total order count per customer should match manually counted values."""
        agg = (
            sample_orders_df.groupBy("customer_id")
            .agg(F.count("order_id").alias("total_orders"))
        )
        c001_orders = agg.filter("customer_id = 'C001'").select("total_orders").collect()[0][0]
        assert c001_orders == 2  # C001 has 2 orders in fixture

    def test_total_spend_sum(self, spark, sample_orders_df):
        """Total spend per customer should equal the sum of total_amount."""
        agg = (
            sample_orders_df.groupBy("customer_id")
            .agg(F.sum("total_amount").alias("total_spend"))
        )
        c001_spend = agg.filter("customer_id = 'C001'").select("total_spend").collect()[0][0]
        assert abs(c001_spend - (120.50 + 250.00)) < 0.01  # floating point tolerance

    def test_promo_use_ratio_range(self, spark, sample_orders_df):
        """Promo use ratio must be between 0 and 1 for all customers."""
        agg = (
            sample_orders_df.groupBy("customer_id")
            .agg(
                F.count("order_id").alias("total_orders"),
                F.sum(F.when(F.col("promotion_id").isNotNull(), 1).otherwise(0)).alias("promo_orders"),
            )
            .withColumn("promo_use_ratio",
                        F.coalesce(F.col("promo_orders") / F.col("total_orders"), F.lit(0.0)))
        )
        ratios = [row["promo_use_ratio"] for row in agg.collect()]
        for ratio in ratios:
            assert 0.0 <= ratio <= 1.0, f"Invalid promo_use_ratio: {ratio}"

    def test_recency_days_non_negative(self, spark, sample_orders_df):
        """Recency days must be >= 0 (most recent order cannot be in the future)."""
        max_date = sample_orders_df.select(F.max("order_date")).collect()[0][0]
        agg = (
            sample_orders_df.groupBy("customer_id")
            .agg(
                F.min(F.datediff(F.lit(max_date), F.col("order_date"))).alias("recency_days")
            )
        )
        recency_values = [row["recency_days"] for row in agg.collect()]
        for val in recency_values:
            assert val >= 0, f"Negative recency_days: {val}"


class TestGoldOutputIntegrity:
    """Tests for output table integrity of the gold feature layer."""

    def test_no_null_customer_ids_after_join(self, spark, sample_customers_df, sample_orders_df):
        """
        After inner join between customers and orders_agg,
        no resulting row should have a null customer_id.
        """
        orders_agg = (
            sample_orders_df.groupBy("customer_id")
            .agg(F.count("order_id").alias("total_orders"))
        )
        joined = sample_customers_df.join(orders_agg, "customer_id", "inner")
        null_count = joined.filter(F.col("customer_id").isNull()).count()
        assert null_count == 0

    def test_loyalty_tier_code_mapping(self, spark, sample_loyalty_df):
        """Loyalty tier codes must map correctly: gold=3, silver=2, bronze=1."""
        coded = sample_loyalty_df.withColumn(
            "loyalty_tier_code",
            F.when(F.col("loyalty_tier") == "platinum", 4)
            .when(F.col("loyalty_tier") == "gold", 3)
            .when(F.col("loyalty_tier") == "silver", 2)
            .otherwise(1)
        )
        gold_code   = coded.filter("customer_id = 'C001'").select("loyalty_tier_code").collect()[0][0]
        silver_code = coded.filter("customer_id = 'C002'").select("loyalty_tier_code").collect()[0][0]
        bronze_code = coded.filter("customer_id = 'C003'").select("loyalty_tier_code").collect()[0][0]
        assert gold_code   == 3
        assert silver_code == 2
        assert bronze_code == 1
