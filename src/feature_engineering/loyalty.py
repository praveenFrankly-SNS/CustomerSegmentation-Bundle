from pyspark.sql import DataFrame
from pyspark.sql import functions as F

def calculate_loyalty_metrics(loyalty_df: DataFrame, reference_date: str) -> DataFrame:
    """
    Standardizes loyalty status, mapping tiers and calculating membership age.
    """
    return (
        loyalty_df.select(
            "customer_id",
            F.coalesce(F.col("loyalty_tier"), F.lit("non-member")).alias("loyalty_tier"),
            F.coalesce(F.col("loyalty_points"), F.lit(0)).alias("loyalty_points"),
            F.coalesce(F.datediff(F.lit(reference_date), F.col("enrollment_date")), F.lit(0)).alias("loyalty_tenure_days"),
            F.when(F.col("loyalty_tier") == "platinum", 4)
            .when(F.col("loyalty_tier") == "gold", 3)
            .when(F.col("loyalty_tier") == "silver", 2)
            .when(F.col("loyalty_tier") == "bronze", 1)
            .otherwise(0).alias("loyalty_tier_code")
        )
    )
