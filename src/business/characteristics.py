from pyspark.sql import DataFrame
from pyspark.sql import functions as F

def generate_customer_characteristics(predictions_df: DataFrame, features_df: DataFrame) -> DataFrame:
    """
    Appends rule-based customer characteristics (comma-separated string) to the prediction DataFrame
    based on customer behavioral features. 
    Selects only model prediction outputs before joining to prevent ambiguous column reference errors.
    """
    # Project only prediction metadata columns to avoid duplicate feature columns
    prediction_keys = ["customer_id", "prediction", "cluster_id", "cluster_name"]
    proj_cols = [c for c in predictions_df.columns if c in prediction_keys]
    predictions_projected = predictions_df.select(*proj_cols)

    # Join predictions with full conformed gold features (including string categoricals)
    joined_df = predictions_projected.join(features_df, "customer_id", "inner")

    # Define rules using Spark SQL expressions to build a clean characteristics array
    characteristics_expr = """
      filter(
        array(
          case when total_spend >= 15000 then 'High Spender' else null end,
          case when total_orders >= 10 then 'Frequent Shopper' else null end,
          case when avg_order_value >= 1500 then 'High AOV' else null end,
          case when loyalty_tier in ('gold', 'platinum') then 'Loyal Customer' else null end,
          case when promo_use_ratio >= 0.4 then 'Coupon User' else null end,
          case when promo_orders >= 5 then 'Promotion Responsive' else null end,
          concat('Preferred Category: ', preferred_category),
          case when preferred_store_type = 'digital' then 'Online Shopper'
               when preferred_store_type = 'physical' then 'Store Shopper'
               else null end,
          case when tenure_days <= 120 then 'New Customer' else null end,
          case when recency_days >= 90 then 'Lapsed Customer' else null end,
          case when category_diversity_count >= 3 then 'Multi-Category Shopper' else null end
        ),
        x -> x is not null
      )
    """

    # Generate array and then join it into a single comma-separated string
    result_df = (
        joined_df
        .withColumn("char_array", F.expr(characteristics_expr))
        .withColumn("characteristics", F.array_join("char_array", ", "))
        .drop("char_array")
    )
    
    return result_df
