from pyspark.sql import DataFrame
from pyspark.sql import functions as F

def preprocess_data(df: DataFrame, features: list) -> DataFrame:
    """
    Cleans features by filling null values with 0 and capping outliers at the 99th percentile.
    """
    processed_df = df
    
    # 1. Fill missing values with 0.0 for target features
    fill_dict = {feat: 0.0 for feat in features}
    processed_df = processed_df.na.fill(fill_dict)
    
    # 2. Cap outliers at 99th percentile to improve K-Means stability
    for feat in features:
        # Get numerical types only
        dtype = dict(processed_df.dtypes)[feat]
        if dtype in ["int", "bigint", "double", "float", "decimal"]:
            # Calculate 99th percentile
            quantiles = processed_df.approxQuantile(feat, [0.99], 0.01)
            if quantiles:
                cap_value = quantiles[0]
                # Cap the feature value
                processed_df = processed_df.withColumn(
                    feat,
                    F.when(F.col(feat) > cap_value, cap_value).otherwise(F.col(feat))
                )
                
    return processed_df
