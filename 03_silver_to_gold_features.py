# Databricks notebook source
# MAGIC %md
# MAGIC # Customer Feature Engineering (Gold Layer)
# MAGIC **Responsibility**: Aggregates Silver tables into a conformed, reusable Customer Feature View.
# MAGIC This feature view provides input for Customer Segmentation and can be reused by future accelerators (Churn, CLV, Recommendation).

# %%
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lit, count, sum, avg, min, max, datediff, when, coalesce
from pyspark.sql.window import Window
from pyspark.sql.functions import row_number

# Initialize Spark session
spark = SparkSession.builder.getOrCreate()

target_catalog = "retail_dev"
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {target_catalog}.gold")

# %%
# MAGIC %md
# MAGIC ### 1. Fetch Key Timestamps
# MAGIC We find the maximum order date globally to calculate dynamic Recency and Tenure metrics relative to the dataset's "present moment".

# %%
max_order_date = spark.table(f"{target_catalog}.silver.orders").select(max("order_date")).collect()[0][0]
print(f"Max order date in database: {max_order_date}")

# %%
# MAGIC %md
# MAGIC ### 2. Aggregate Transactional Metrics (RFM)
# MAGIC - Recency: Days since last purchase
# MAGIC - Frequency: Count of distinct order IDs
# MAGIC - Monetary Value: Total net spend & Average Order Value (AOV)
# MAGIC - Promotional Usage: Promotion utilization ratios

# %%
orders_agg = spark.table(f"{target_catalog}.silver.orders") \
    .groupBy("customer_id") \
    .agg(
        count("order_id").alias("total_orders"),
        sum("total_amount").alias("total_spend"),
        avg("total_amount").alias("avg_order_value"),
        min(datediff(lit(max_order_date), col("order_date"))).alias("recency_days"),
        sum(when(col("promotion_id").isNotNull(), 1).otherwise(0)).alias("promo_orders")
    ) \
    .withColumn("promo_use_ratio", coalesce(col("promo_orders") / col("total_orders"), lit(0.0)))

# %%
# MAGIC %md
# MAGIC ### 3. Extract Preferred Store Channel
# MAGIC Identifies the channel type (e.g., physical vs digital) where the customer places the majority of their orders.

# %%
order_stores = spark.table(f"{target_catalog}.silver.orders") \
    .join(spark.table(f"{target_catalog}.silver.ref_stores"), "store_id") \
    .groupBy("customer_id", "store_type") \
    .agg(count("order_id").alias("store_orders"))

store_window = Window.partitionBy("customer_id").orderBy(col("store_orders").desc())

preferred_store = order_stores.withColumn("rn", row_number().over(store_window)) \
    .filter("rn = 1") \
    .select("customer_id", col("store_type").alias("preferred_store_type"))

# %%
# MAGIC %md
# MAGIC ### 4. Extract Preferred Product Category
# MAGIC Identifies the subcategory or category where the customer aggregates the highest monetary spend.

# %%
item_category = spark.table(f"{target_catalog}.silver.order_items") \
    .join(spark.table(f"{target_catalog}.silver.products"), "product_id") \
    .join(spark.table(f"{target_catalog}.silver.product_categories"), "category_id") \
    .join(spark.table(f"{target_catalog}.silver.orders"), "order_id") \
    .groupBy("customer_id", "category_name") \
    .agg(sum("line_total").alias("category_spend"))

cat_window = Window.partitionBy("customer_id").orderBy(col("category_spend").desc())

preferred_cat = item_category.withColumn("rn", row_number().over(cat_window)) \
    .filter("rn = 1") \
    .select("customer_id", col("category_name").alias("preferred_category"))

# %%
# MAGIC %md
# MAGIC ### 5. Extract Customer Profile, Address, & Loyalty Tiers
# MAGIC - Calculate customer tenure (days since signup)
# MAGIC - Map loyalty metrics and encode tier levels (bronze=1, silver=2, gold=3, platinum=4)
# MAGIC - Fetch geographical details from default addresses

# %%
cust_base = spark.table(f"{target_catalog}.silver.customers") \
    .select(
        "customer_id",
        col("signup_date"),
        datediff(lit(max_order_date), col("signup_date")).alias("tenure_days"),
        col("lifecycle_status")
    )

loyalty_info = spark.table(f"{target_catalog}.silver.loyalty_program") \
    .select(
        "customer_id",
        col("loyalty_tier"),
        col("current_points").alias("loyalty_points"),
        datediff(lit(max_order_date), col("joined_at")).alias("loyalty_tenure_days"),
        when(col("loyalty_tier") == "platinum", 4)
        .when(col("loyalty_tier") == "gold", 3)
        .when(col("loyalty_tier") == "silver", 2)
        .otherwise(1).alias("loyalty_tier_code")
    )

default_address = spark.table(f"{target_catalog}.silver.customer_addresses") \
    .filter(col("is_default") == True) \
    .select("customer_id", "city", "state")

# %%
# MAGIC %md
# MAGIC ### 6. Assemble Gold Customer Feature View
# MAGIC Combining all fields together into a reusable profile feature matrix.

# %%
gold_features = cust_base \
    .join(orders_agg, "customer_id", "inner") \
    .join(preferred_store, "customer_id", "left") \
    .join(preferred_cat, "customer_id", "left") \
    .join(loyalty_info, "customer_id", "left") \
    .join(default_address, "customer_id", "left") \
    .select(
        col("customer_id"),
        col("tenure_days"),
        col("lifecycle_status"),
        col("total_orders"),
        col("total_spend"),
        col("avg_order_value"),
        col("recency_days"),
        col("promo_orders"),
        col("promo_use_ratio"),
        coalesce(col("preferred_store_type"), lit("unknown")).alias("preferred_store_type"),
        coalesce(col("preferred_category"), lit("unknown")).alias("preferred_category"),
        coalesce(col("loyalty_tier"), lit("non-member")).alias("loyalty_tier"),
        coalesce(col("loyalty_points"), lit(0)).alias("loyalty_points"),
        coalesce(col("loyalty_tenure_days"), lit(0)).alias("loyalty_tenure_days"),
        coalesce(col("loyalty_tier_code"), lit(0)).alias("loyalty_tier_code"),
        col("city").alias("customer_city"),
        col("state").alias("customer_state")
    )

# Write to UC Gold catalog table
gold_features.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable(f"{target_catalog}.gold.customer_features")

print(f"Customer Feature View complete: {gold_features.count():,} records populated.")
# %%
