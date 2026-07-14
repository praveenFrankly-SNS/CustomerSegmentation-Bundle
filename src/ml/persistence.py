import time
from datetime import datetime, timezone
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

def save_customer_segments(df: DataFrame, catalog: str, schema: str, model_version: str) -> int:
    """
    Saves the customer segments table (customer_id, cluster_id, cluster_name, characteristics) to the Gold layer.
    """
    target_table = f"{catalog}.{schema}.customer_segments"
    
    # 1. Standardize column names and add lineage fields including characteristics
    output_df = (
        df
        .select(
            F.col("customer_id"),
            F.col("prediction").alias("cluster_id"),
            F.col("cluster_name") if "cluster_name" in df.columns else F.lit("Unprofiled").alias("cluster_name"),
            F.col("characteristics") if "characteristics" in df.columns else F.lit(None).cast("string").alias("characteristics"),
            F.current_timestamp().alias("prediction_timestamp"),
            F.lit(model_version).alias("model_version"),
            F.current_timestamp().alias("created_at")
        )
    )
    
    # 2. Write to Delta
    output_df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(target_table)
    
    return output_df.count()
