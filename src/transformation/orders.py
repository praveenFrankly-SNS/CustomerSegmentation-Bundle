from pyspark.sql import DataFrame
from pyspark.sql.functions import col, trim

def transform_orders(df: DataFrame) -> DataFrame:
    """
    Standardizes order attributes and amounts.
    """
    return df.select(
        col("order_id"),
        col("customer_id"),
        col("store_id"),
        col("order_date"),
        col("order_status"),
        col("subtotal").cast("decimal(12,2)").alias("subtotal"),
        col("discount_amount").cast("decimal(12,2)").alias("discount_amount"),
        col("tax_amount").cast("decimal(12,2)").alias("tax_amount"),
        col("shipping_amount").cast("decimal(12,2)").alias("shipping_amount"),
        col("total_amount").cast("decimal(12,2)").alias("total_amount"),
        col("currency_id"),
        col("payment_status"),
        col("sales_channel"),
        col("coupon_id"),
        col("shipping_method"),
        col("delivery_status"),
        col("estimated_delivery"),
        col("actual_delivery"),
    )

def transform_order_items(df: DataFrame) -> DataFrame:
    """
    Casts metrics and aligns item details.
    """
    return df.select(
        col("order_item_id"),
        col("order_id"),
        col("product_id"),
        col("quantity"),
        col("unit_price").cast("decimal(12,2)").alias("unit_price"),
        col("discount_amount").cast("decimal(12,2)").alias("discount_amount"),
        col("total_price").cast("decimal(12,2)").alias("total_price"),
    )

def transform_payments(df: DataFrame) -> DataFrame:
    """
    Standardizes payment records.
    """
    return df.select(
        col("payment_id"),
        col("order_id"),
        col("payment_method_id"),
        col("payment_date"),
        col("payment_amount").cast("decimal(12,2)").alias("payment_amount"),
        col("payment_status"),
        col("transaction_reference"),
    )

def transform_payment_methods(df: DataFrame) -> DataFrame:
    """
    Standardizes payment methods lookup.
    """
    return df.select(
        col("payment_method_id"),
        trim(col("payment_method_name")).alias("payment_method_name"),
    )
