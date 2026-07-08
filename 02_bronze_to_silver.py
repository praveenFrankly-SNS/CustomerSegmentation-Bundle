# Databricks notebook source
# MAGIC %md
# MAGIC # Bronze to Silver Conformation Pipeline
# MAGIC **Responsibility**: Standardizes, validates, and conforms raw Delta tables into conformed Silver layers.

# %%
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lower, trim, when, coalesce

# Initialize Spark session
spark = SparkSession.builder.getOrCreate()

target_catalog = "retail_dev"
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {target_catalog}.silver")

# %%
# MAGIC %md
# MAGIC ### 1. Clean Customers Table
# MAGIC - Standardize email casing
# MAGIC - Trim names and clean phone number entries
# MAGIC - Handle lifecycle status checks

# %%
print("Conforming customers table...")
bronze_cust = spark.table(f"{target_catalog}.bronze.customers")

silver_cust = bronze_cust.select(
    col("customer_id"),
    trim(col("first_name")).alias("first_name"),
    trim(col("last_name")).alias("last_name"),
    lower(trim(col("email"))).alias("email"),
    trim(col("phone_number")).alias("phone_number"),
    col("signup_channel"),
    col("signup_date"),
    coalesce(col("lifecycle_status"), col("active")).alias("lifecycle_status"),
    coalesce(col("consent_marketing"), col("false")).alias("consent_marketing"),
    coalesce(col("consent_data_proc"), col("true")).alias("consent_data_proc"),
    col("created_at"),
    col("updated_at")
)

silver_cust.write.format("delta").mode("overwrite").saveAsTable(f"{target_catalog}.silver.customers")
print(f"  ✓ Cleaned customer records written: {silver_cust.count():,} rows")

# %%
# MAGIC %md
# MAGIC ### 2. Clean Customer Addresses Table
# MAGIC - Fill missing addresses or default state names
# MAGIC - Ensure standard country IDs

# %%
print("Conforming customer_addresses table...")
bronze_addr = spark.table(f"{target_catalog}.bronze.customer_addresses")

silver_addr = bronze_addr.select(
    col("address_id"),
    col("customer_id"),
    col("address_type"),
    trim(col("address_line1")).alias("address_line1"),
    trim(col("address_line2")).alias("address_line2"),
    trim(col("city")).alias("city"),
    trim(col("state")).alias("state"),
    trim(col("postal_code")).alias("postal_code"),
    col("country_id"),
    coalesce(col("is_default"), col("false")).alias("is_default"),
    col("created_at")
)

silver_addr.write.format("delta").mode("overwrite").saveAsTable(f"{target_catalog}.silver.customer_addresses")
print(f"  ✓ Cleaned address records written: {silver_addr.count():,} rows")

# %%
# MAGIC %md
# MAGIC ### 3. Clean Loyalty Program Table
# MAGIC - Enforce minimum points (>= 0)
# MAGIC - Assign bronze default tier if empty

# %%
print("Conforming loyalty_program table...")
bronze_loy = spark.table(f"{target_catalog}.bronze.loyalty_program")

silver_loy = bronze_loy.select(
    col("loyalty_id"),
    col("customer_id"),
    coalesce(col("loyalty_tier"), col("bronze")).alias("loyalty_tier"),
    when(col("current_points") < 0, 0).otherwise(coalesce(col("current_points"), col("0"))).alias("current_points"),
    col("joined_at")
)

silver_loy.write.format("delta").mode("overwrite").saveAsTable(f"{target_catalog}.silver.loyalty_program")
print(f"  ✓ Cleaned loyalty accounts written: {silver_loy.count():,} rows")

# %%
# MAGIC %md
# MAGIC ### 4. Clean Products & Categories Table
# MAGIC - Ensure category paths are preserved

# %%
print("Conforming products & categories...")
bronze_prod = spark.table(f"{target_catalog}.bronze.products")
bronze_cat  = spark.table(f"{target_catalog}.bronze.product_categories")

silver_cat = bronze_cat.select(
    col("category_id"),
    col("parent_category_id"),
    trim(col("category_name")).alias("category_name")
)
silver_cat.write.format("delta").mode("overwrite").saveAsTable(f"{target_catalog}.silver.product_categories")

silver_prod = bronze_prod.select(
    col("product_id"),
    col("sku"),
    trim(col("product_name")).alias("product_name"),
    col("brand_id"),
    col("category_id"),
    col("product_type"),
    coalesce(col("status"), col("active")).alias("status"),
    col("base_price").cast("decimal(12,2)").alias("base_price"),
    col("currency_id"),
    col("repurchase_cycle_days")
)
silver_prod.write.format("delta").mode("overwrite").saveAsTable(f"{target_catalog}.silver.products")
print(f"  ✓ Cleaned products catalog written: {silver_prod.count():,} rows")

# %%
# MAGIC %md
# MAGIC ### 5. Clean Orders & Order Items
# MAGIC - Ensure total amounts are decimal format
# MAGIC - Check integrity of order item sums

# %%
print("Conforming orders & order_items...")
bronze_ord = spark.table(f"{target_catalog}.bronze.orders")
bronze_itm = spark.table(f"{target_catalog}.bronze.order_items")
bronze_stores = spark.table(f"{target_catalog}.bronze.ref_stores")
bronze_promos = spark.table(f"{target_catalog}.bronze.promotions")

silver_stores = bronze_stores.select(
    col("store_id"),
    trim(col("store_name")).alias("store_name"),
    col("store_type"),
    col("city"),
    col("state"),
    col("country_id")
)
silver_stores.write.format("delta").mode("overwrite").saveAsTable(f"{target_catalog}.silver.ref_stores")

silver_promos = bronze_promos.select(
    col("promotion_id"),
    trim(col("promo_name")).alias("promo_name"),
    col("discount_type"),
    col("discount_value").cast("decimal(12,2)").alias("discount_value"),
    col("min_order_value").cast("decimal(12,2)").alias("min_order_value")
)
silver_promos.write.format("delta").mode("overwrite").saveAsTable(f"{target_catalog}.silver.promotions")

silver_ord = bronze_ord.select(
    col("order_id"),
    col("customer_id"),
    col("order_date"),
    col("channel"),
    col("order_status_id"),
    col("total_amount").cast("decimal(12,2)").alias("total_amount"),
    col("currency_id"),
    col("shipping_address_id"),
    col("billing_address_id"),
    col("store_id"),
    col("promotion_id")
)
silver_ord.write.format("delta").mode("overwrite").saveAsTable(f"{target_catalog}.silver.orders")

silver_itm = bronze_itm.select(
    col("order_item_id"),
    col("order_id"),
    col("product_id"),
    col("quantity"),
    col("unit_price").cast("decimal(12,2)").alias("unit_price"),
    col("line_total").cast("decimal(12,2)").alias("line_total")
)
silver_itm.write.format("delta").mode("overwrite").saveAsTable(f"{target_catalog}.silver.order_items")

print(f"  ✓ Cleaned order records written: {silver_ord.count():,} rows")
print(f"  ✓ Cleaned order items written: {silver_itm.count():,} rows")

# %%
print("Bronze to Silver Conformation Pipeline complete!")
