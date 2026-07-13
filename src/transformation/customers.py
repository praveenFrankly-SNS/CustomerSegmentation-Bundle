from pyspark.sql import DataFrame
from pyspark.sql.functions import col, trim, lower, coalesce, lit, when

def transform_customers(df: DataFrame) -> DataFrame:
    """
    Cleans and standardizes raw customer demographic details.
    """
    return df.select(
        col("customer_id"),
        col("customer_code"),
        trim(col("first_name")).alias("first_name"),
        trim(col("last_name")).alias("last_name"),
        col("gender"),
        col("date_of_birth"),
        col("age"),
        lower(trim(col("email"))).alias("email"),
        trim(col("phone_number")).alias("phone_number"),
        col("registration_date"),
        col("status"),
        col("archetype"),
        col("signup_channel"),
        coalesce(col("consent_marketing"), lit(False)).alias("consent_marketing"),
        coalesce(col("consent_data_proc"), lit(True)).alias("consent_data_proc"),
        col("loyalty_account_id"),
        col("created_at"),
        col("updated_at"),
    )

def transform_loyalty(df: DataFrame) -> DataFrame:
    """
    Standardizes loyalty points and defaults tier.
    """
    return df.select(
        col("loyalty_account_id"),
        col("customer_id"),
        col("loyalty_number"),
        coalesce(col("loyalty_tier"), lit("bronze")).alias("loyalty_tier"),
        when(col("loyalty_points") < 0, 0).otherwise(
            coalesce(col("loyalty_points"), lit(0))
        ).alias("loyalty_points"),
        col("lifetime_points_earned"),
        col("enrollment_date"),
        col("last_activity_date"),
        col("status"),
    )

def transform_addresses(df: DataFrame) -> DataFrame:
    """
    Trims geographic fields and defaults is_default flag.
    """
    return df.select(
        col("address_id"),
        col("customer_id"),
        col("address_type"),
        trim(col("address_line1")).alias("address_line1"),
        trim(col("address_line2")).alias("address_line2"),
        trim(col("city")).alias("city"),
        trim(col("state")).alias("state"),
        trim(col("country")).alias("country"),
        trim(col("postal_code")).alias("postal_code"),
        col("latitude"),
        col("longitude"),
        coalesce(col("is_default"), lit(False)).alias("is_default"),
        col("created_at"),
    )

def transform_preferences(df: DataFrame) -> DataFrame:
    """
    Standardizes customer preferences details.
    """
    return df.select(
        col("preference_id"),
        col("customer_id"),
        col("preferred_channel"),
        col("preferred_category_id"),
        col("preferred_brand_id"),
        col("communication_opt_in"),
        col("created_at"),
    )
