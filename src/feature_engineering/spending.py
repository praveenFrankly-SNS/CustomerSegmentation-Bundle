from pyspark.sql import DataFrame
from pyspark.sql import functions as F

def calculate_spending_metrics(orders_df: DataFrame) -> DataFrame:
    """
    Computes Average Order Value, Min/Max Order Amount, and other spend metrics.
    """
    return (
        orders_df.groupBy("customer_id")
        .agg(
            F.avg("total_amount").alias("avg_order_value"),
            F.max("total_amount").alias("max_order_amount"),
            F.min("total_amount").alias("min_order_amount")
        )
    )
