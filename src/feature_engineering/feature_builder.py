import uuid
from datetime import datetime, timezone
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

FEATURE_SET_VERSION = "1.0.0"

def assemble_customer_features(
    rfm_df: DataFrame,
    spending_df: DataFrame,
    promo_df: DataFrame,
    loyalty_df: DataFrame,
    prod_df: DataFrame,
    prod_diversity_df: DataFrame,
    store_df: DataFrame,
    engagement_df: DataFrame,
    run_id: str
) -> DataFrame:
    """
    Joins all domain-specific features and returns a unified Customer Feature Store dataset.
    """
    # Start with engagement base (contains customer_id, tenure_days, location)
    assembled = (
        engagement_df
        .join(rfm_df, "customer_id", "inner")  # Active customers with orders
        .join(spending_df, "customer_id", "left")
        .join(promo_df, "customer_id", "left")
        .join(loyalty_df, "customer_id", "left")
        .join(prod_df, "customer_id", "left")
        .join(prod_diversity_df, "customer_id", "left")
        .join(store_df, "customer_id", "left")
        .select(
            F.col("customer_id"),
            F.col("tenure_days"),
            F.col("lifecycle_status"),
            # RFM Features
            F.col("total_orders"),
            F.col("total_spend"),
            F.col("recency_days"),
            # Spending Features
            F.coalesce(F.col("avg_order_value"), F.lit(0.0)).alias("avg_order_value"),
            F.coalesce(F.col("max_order_amount"), F.lit(0.0)).alias("max_order_amount"),
            F.coalesce(F.col("min_order_amount"), F.lit(0.0)).alias("min_order_amount"),
            # Promotion Features
            F.coalesce(F.col("promo_orders"), F.lit(0)).alias("promo_orders"),
            F.coalesce(F.col("promo_use_ratio"), F.lit(0.0)).alias("promo_use_ratio"),
            # Loyalty Features
            F.coalesce(F.col("loyalty_tier"), F.lit("non-member")).alias("loyalty_tier"),
            F.coalesce(F.col("loyalty_points"), F.lit(0)).alias("loyalty_points"),
            F.coalesce(F.col("loyalty_tenure_days"), F.lit(0)).alias("loyalty_tenure_days"),
            F.coalesce(F.col("loyalty_tier_code"), F.lit(0)).alias("loyalty_tier_code"),
            # Product Affinity & Diversity Features
            F.coalesce(F.col("preferred_category"), F.lit("unknown")).alias("preferred_category"),
            F.coalesce(F.col("category_diversity_count"), F.lit(0)).alias("category_diversity_count"),
            F.coalesce(F.col("sku_diversity_count"), F.lit(0)).alias("sku_diversity_count"),
            # Store Features
            F.coalesce(F.col("preferred_store_type"), F.lit("unknown")).alias("preferred_store_type"),
            # Location Features
            F.col("customer_city"),
            F.col("customer_state"),
            # Lineage
            F.lit(run_id).alias("pipeline_run_id"),
            F.lit(FEATURE_SET_VERSION).alias("feature_set_version"),
            F.current_timestamp().alias("feature_generation_time")
        )
    )
    return assembled

def validate_assembled_features(df: DataFrame):
    """
    Validates the assembled features for null keys or range anomalies.
    Raises RuntimeError if validation fails.
    """
    # Enforce customer_id is never Null
    null_count = df.filter(F.col("customer_id").isNull()).count()
    if null_count > 0:
        raise RuntimeError(
            f"Null customer_id rows detected in Gold features builder ({null_count} rows). Write aborted."
        )
        
    # Check spend/frequencies are non-negative
    negative_orders = df.filter(F.col("total_orders") < 0).count()
    negative_spend = df.filter(F.col("total_spend") < 0).count()
    
    if negative_orders > 0 or negative_spend > 0:
        raise RuntimeError(
            f"Negative values detected in total_orders or total_spend. Write aborted."
        )
