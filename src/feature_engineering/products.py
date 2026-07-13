from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window

def calculate_product_affinity_metrics(
    order_items_df: DataFrame,
    products_df: DataFrame,
    categories_df: DataFrame,
    orders_df: DataFrame
) -> DataFrame:
    """
    Computes the preferred product category for each customer based on total spend.
    """
    # Join items with catalog tables and orders to group by customer
    item_category = (
        order_items_df
        .join(products_df, "product_id")
        .join(categories_df, "category_id")
        .join(orders_df, "order_id")
        .groupBy("customer_id", "category_name")
        .agg(F.sum("total_price").alias("category_spend"))
    )
    
    # Use window to rank categories by spend per customer
    cat_window = Window.partitionBy("customer_id").orderBy(F.col("category_spend").desc())
    
    preferred_cat = (
        item_category.withColumn("rn", F.row_number().over(cat_window))
        .filter("rn = 1")
        .select("customer_id", F.col("category_name").alias("preferred_category"))
    )
    return preferred_cat
    
def calculate_product_diversity_metrics(
    order_items_df: DataFrame,
    products_df: DataFrame,
    orders_df: DataFrame
) -> DataFrame:
    """
    Computes total distinct categories and SKUs purchased by customer.
    """
    return (
        order_items_df
        .join(products_df, "product_id")
        .join(orders_df, "order_id")
        .groupBy("customer_id")
        .agg(
            F.countDistinct("category_id").alias("category_diversity_count"),
            F.countDistinct("product_id").alias("sku_diversity_count")
        )
    )
