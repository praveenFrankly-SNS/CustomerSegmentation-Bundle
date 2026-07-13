from pyspark.sql import DataFrame
from pyspark.sql import functions as F

def calculate_engagement_metrics(
    customers_df: DataFrame,
    addresses_df: DataFrame,
    reference_date: str
) -> DataFrame:
    """
    Standardizes tenure, geographic location, and demographic profile tags.
    """
    cust_base = (
        customers_df
        .select(
            "customer_id",
            F.datediff(F.lit(reference_date), F.col("registration_date")).alias("tenure_days"),
            F.col("status").alias("lifecycle_status")
        )
    )
    
    default_address = (
        addresses_df
        .filter(F.col("is_default") == True)  # noqa: E712
        .select(
            "customer_id",
            F.col("city").alias("customer_city"),
            F.col("state").alias("customer_state")
        )
    )
    
    return cust_base.join(default_address, "customer_id", "left")
