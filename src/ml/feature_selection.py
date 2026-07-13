from pyspark.sql import DataFrame

def select_features(df: DataFrame, features: list) -> DataFrame:
    """
    Selects the customer ID and configured ML features from the input DataFrame.
    """
    # Always preserve customer_id as the unique key
    target_cols = ["customer_id"] + [feat for feat in features if feat in df.columns]
    return df.select(*target_cols)
