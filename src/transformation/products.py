from pyspark.sql import DataFrame
from pyspark.sql.functions import col, trim, coalesce, lit

def transform_categories(df: DataFrame) -> DataFrame:
    """
    Standardizes category details.
    """
    return df.select(
        col("category_id"),
        col("parent_category_id"),
        trim(col("category_name")).alias("category_name"),
        col("description"),
    )

def transform_products(df: DataFrame) -> DataFrame:
    """
    Standardizes SKU metadata and price lists.
    """
    return df.select(
        col("product_id"),
        col("sku"),
        trim(col("product_name")).alias("product_name"),
        col("brand_id"),
        col("category_id"),
        col("description"),
        col("unit_price").cast("decimal(12,2)").alias("unit_price"),
        col("unit_cost").cast("decimal(12,2)").alias("unit_cost"),
        col("currency_id"),
        col("weight"),
        col("size"),
        col("color"),
        col("material"),
        col("unit_of_measure"),
        coalesce(col("status"), lit("active")).alias("status"),
        col("is_active"),
    )

def transform_stores(df: DataFrame) -> DataFrame:
    """
    Conforms store configurations.
    """
    return df.select(
        col("store_id"),
        col("store_code"),
        trim(col("store_name")).alias("store_name"),
        col("store_type"),
        col("address"),
        col("city"),
        col("state"),
        trim(col("country")).alias("country"),
        col("postal_code"),
        col("latitude"),
        col("longitude"),
        col("opening_date"),
        coalesce(col("status"), lit("active")).alias("status"),
    )

def transform_brands(df: DataFrame) -> DataFrame:
    """
    Standardizes brand details.
    """
    return df.select(
        col("brand_id"),
        trim(col("brand_name")).alias("brand_name"),
        col("manufacturer"),
        col("country_of_origin"),
    )
