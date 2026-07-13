from pyspark.sql import DataFrame
from pyspark.sql import functions as F

def calculate_rfm_metrics(orders_df: DataFrame, reference_date: str) -> DataFrame:
    """
    Computes Recency, Frequency, and Monetary metrics for each customer.
    """
    return (
        orders_df.groupBy("customer_id")
        .agg(
            F.count("order_id").alias("total_orders"),
            F.sum("total_amount").alias("total_spend"),
            F.min(F.datediff(F.lit(reference_date), F.col("order_date"))).alias("recency_days")
        )
    )
