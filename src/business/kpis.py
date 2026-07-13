import os
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from src.shared.logger import get_logger

logger = get_logger("business_kpis")

def calculate_and_save_segment_kpis(
    predictions_df: DataFrame,
    catalog: str,
    gold_schema: str
) -> DataFrame:
    """
    Computes business-level KPIs per customer segment and saves the results to Delta.
    The inputs are conformed segments from gold.customer_segments.
    """
    spark = predictions_df.sparkSession
    
    # 1. Calculate overall totals for percentage calculations
    totals = predictions_df.agg(
        F.count("customer_id").alias("total_customers"),
        F.sum("total_spend").alias("total_spend_all")
    ).collect()[0]
    
    total_customers = totals["total_customers"] or 1
    total_spend_all = float(totals["total_spend_all"] or 1.0)
    
    # 2. Compute mode values for categorical columns (preferred_category, preferred_store_type)
    window_spec = Window.partitionBy("cluster_id").orderBy(F.desc("count"))
    
    mode_category = (
        predictions_df
        .groupBy("cluster_id", "preferred_category")
        .count()
        .withColumn("rn", F.row_number().over(window_spec))
        .filter(F.col("rn") == 1)
        .select("cluster_id", F.col("preferred_category").alias("preferred_category"))
    )
    
    mode_store = (
        predictions_df
        .groupBy("cluster_id", "preferred_store_type")
        .count()
        .withColumn("rn", F.row_number().over(window_spec))
        .filter(F.col("rn") == 1)
        .select("cluster_id", F.col("preferred_store_type").alias("preferred_store_type"))
    )
    
    # 3. Compute per-segment numerical aggregations
    kpi_base = (
        predictions_df
        .groupBy("cluster_id", "cluster_name")
        .agg(
            F.count("customer_id").alias("customer_count"),
            F.sum("total_spend").alias("total_revenue"),
            F.avg("total_spend").alias("average_spend"),
            F.avg("avg_order_value").alias("average_order_value"),
            F.avg("total_orders").alias("average_orders"),
            F.avg("recency_days").alias("average_recency_days"),
            F.avg("loyalty_points").alias("average_loyalty_points"),
            F.avg("promo_use_ratio").alias("average_coupon_usage")
        )
    )
    
    # 4. Join numerical aggregations with mode categoricals and calculate percentages
    final_kpis = (
        kpi_base
        .join(mode_category, "cluster_id", "left")
        .join(mode_store, "cluster_id", "left")
        .withColumn("segment_percentage", F.round(F.col("customer_count") / F.lit(total_customers), 4))
        .withColumn("revenue_percentage", F.round(F.col("total_revenue") / F.lit(total_spend_all), 4))
        .withColumn("total_revenue", F.round("total_revenue", 2))
        .withColumn("average_spend", F.round("average_spend", 2))
        .withColumn("average_order_value", F.round("average_order_value", 2))
        .withColumn("average_orders", F.round("average_orders", 1))
        .withColumn("average_recency_days", F.round("average_recency_days", 1))
        .withColumn("average_loyalty_points", F.round("average_loyalty_points", 0).cast("int"))
        .withColumn("average_coupon_usage", F.round("average_coupon_usage", 4))
        .withColumn("report_date", F.current_date())
    )
    
    # 5. Data Quality Assertions
    verify_percentages(final_kpis)
    
    # 6. Save target segment_kpis table
    target_table = f"{catalog}.{gold_schema}.segment_kpis"
    logger.info(f"Saving business KPIs to Delta table: {target_table}")
    (
        final_kpis
        .write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(target_table)
    )
    
    logger.info("Successfully generated and saved Segment KPIs Table.")
    return final_kpis

def verify_percentages(kpis_df: DataFrame):
    """
    Performs data quality validation assertions on KPI percentages.
    """
    sums = kpis_df.agg(
        F.sum("segment_percentage").alias("sum_segments"),
        F.sum("revenue_percentage").alias("sum_revenue")
    ).collect()[0]
    
    sum_segments = sums["sum_segments"] or 0.0
    sum_revenue = sums["sum_revenue"] or 0.0
    
    logger.info(f"Checking KPI sums: segment_percentage_sum={sum_segments:.4f}, revenue_percentage_sum={sum_revenue:.4f}")
    if abs(sum_segments - 1.0) > 0.01:
        logger.warn(f"Data Quality Warning: segment_percentage does not sum to 100% (sums to {sum_segments*100:.2f}%)")
    if abs(sum_revenue - 1.0) > 0.01:
        logger.warn(f"Data Quality Warning: revenue_percentage does not sum to 100% (sums to {sum_revenue*100:.2f}%)")
