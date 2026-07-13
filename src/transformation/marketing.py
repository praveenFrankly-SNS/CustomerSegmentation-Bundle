from pyspark.sql import DataFrame
from pyspark.sql.functions import col, trim

def transform_promotions(df: DataFrame) -> DataFrame:
    """
    Standardizes promotion details.
    """
    return df.select(
        col("promotion_id"),
        col("campaign_id"),
        trim(col("promotion_name")).alias("promotion_name"),
        col("discount_type"),
        col("discount_value").cast("decimal(12,2)").alias("discount_value"),
        col("min_order_value").cast("decimal(12,2)").alias("min_order_value"),
        col("start_date"),
        col("end_date"),
        col("max_uses"),
        col("times_used"),
        col("status"),
    )

def transform_campaigns(df: DataFrame) -> DataFrame:
    """
    Standardizes campaign details.
    """
    return df.select(
        col("campaign_id"),
        trim(col("campaign_name")).alias("campaign_name"),
        col("campaign_type"),
        col("start_date"),
        col("end_date"),
        col("budget").cast("decimal(14,2)").alias("budget"),
        col("target_segment"),
        col("status"),
    )

def transform_coupon_redemptions(df: DataFrame) -> DataFrame:
    """
    Standardizes coupon redemption details.
    """
    return df.select(
        col("redemption_id"),
        col("coupon_id"),
        col("customer_id"),
        col("order_id"),
        col("redemption_date"),
        col("discount_amount").cast("decimal(12,2)").alias("discount_amount"),
    )
