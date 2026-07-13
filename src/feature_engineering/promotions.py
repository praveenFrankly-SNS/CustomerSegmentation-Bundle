from pyspark.sql import DataFrame
from pyspark.sql import functions as F

def calculate_promotions_metrics(orders_df: DataFrame) -> DataFrame:
    """
    Computes ratio of orders using promotions and overall discount dependency.
    """
    promo_counts = (
        orders_df.groupBy("customer_id")
        .agg(
            F.count("order_id").alias("total_orders"),
            F.sum(F.when(F.col("coupon_id").isNotNull(), 1).otherwise(0)).alias("promo_orders")
        )
        .withColumn("promo_use_ratio",
                    F.coalesce(F.col("promo_orders") / F.col("total_orders"), F.lit(0.0)))
        .select("customer_id", "promo_orders", "promo_use_ratio")
    )
    return promo_counts
