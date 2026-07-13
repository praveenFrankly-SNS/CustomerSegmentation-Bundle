from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window

def calculate_store_metrics(orders_df: DataFrame, ref_stores_df: DataFrame) -> DataFrame:
    """
    Computes preferred store channel and channel usage ratio (online vs physical) for each customer.
    """
    order_stores = (
        orders_df
        .join(ref_stores_df, "store_id")
        .groupBy("customer_id", "store_type")
        .agg(F.count("order_id").alias("store_orders"))
    )
    
    # Store window to resolve preferred channel
    store_window = Window.partitionBy("customer_id").orderBy(F.col("store_orders").desc())
    
    preferred_store = (
        order_stores.withColumn("rn", F.row_number().over(store_window))
        .filter("rn = 1")
        .select("customer_id", F.col("store_type").alias("preferred_store_type"))
    )
    return preferred_store
