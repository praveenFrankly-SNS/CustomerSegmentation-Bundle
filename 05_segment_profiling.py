# Databricks notebook source
# MAGIC %md
# MAGIC # Customer Segment Profiling & Centroids
# MAGIC **Responsibility**: Calculates aggregate metrics per cluster to define customer segment behaviors and registers conformed SQL views.

# %%
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, avg, round, mode

# Initialize Spark session
spark = SparkSession.builder.getOrCreate()

target_catalog = "retail_dev"

# %%
# MAGIC %md
# MAGIC ### 1. Load Segments and Features
# MAGIC Join segment assignments with their underlying behavioral feature values.

# %%
features = spark.table(f"{target_catalog}.gold.customer_features")
segments = spark.table(f"{target_catalog}.gold.customer_segments")

# Join on customer_id
customer_profiles = features.join(segments, "customer_id", "inner")

# Write full profile details as a view
customer_profiles.createOrReplaceTempView("v_customer_behavior_segments")
spark.sql(f"""
CREATE OR REPLACE VIEW {target_catalog}.gold.v_customer_behavior_segments AS 
SELECT f.*, s.segment_id, s.segment_label
FROM {target_catalog}.gold.customer_features f
INNER JOIN {target_catalog}.gold.customer_segments s ON f.customer_id = s.customer_id
""")

# %%
# MAGIC %md
# MAGIC ### 2. Calculate Segment Centroids (Profiles)
# MAGIC Aggregating metrics across clusters to define characteristic profiles (e.g. VIP, occasional shoppers, etc.).

# %%
# Calculate overall metrics
centroids = customer_profiles.groupBy("segment_id", "segment_label") \
    .agg(
        count("customer_id").alias("customer_count"),
        round(avg("total_spend"), 2).alias("avg_total_spend"),
        round(avg("total_orders"), 2).alias("avg_total_orders"),
        round(avg("avg_order_value"), 2).alias("avg_order_value"),
        round(avg("recency_days"), 1).alias("avg_recency_days"),
        round(avg("promo_use_ratio") * 100, 1).alias("promo_usage_pct"),
        round(avg("loyalty_points"), 0).cast("int").alias("avg_loyalty_points"),
        round(avg("tenure_days"), 0).cast("int").alias("avg_customer_tenure_days")
    ) \
    .orderBy("segment_id")

# Save centroids summary table
centroids.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable(f"{target_catalog}.gold.segment_centroids")

print("Segment Centroids calculated and saved to gold.segment_centroids:")
centroids.show()

# %%
# MAGIC %md
# MAGIC ### 3. Extract Dominant Preferences per Segment
# MAGIC Finding the preferred category and store type that characterizes each cluster.

# %%
# SQL query to extract mode categories and store types per segment
pref_df = spark.sql(f"""
WITH cat_counts AS (
  SELECT segment_id, preferred_category, COUNT(customer_id) AS cnt,
         ROW_NUMBER() OVER (PARTITION BY segment_id ORDER BY COUNT(customer_id) DESC) as rn
  FROM v_customer_behavior_segments
  GROUP BY segment_id, preferred_category
),
store_counts AS (
  SELECT segment_id, preferred_store_type, COUNT(customer_id) AS cnt,
         ROW_NUMBER() OVER (PARTITION BY segment_id ORDER BY COUNT(customer_id) DESC) as rn
  FROM v_customer_behavior_segments
  GROUP BY segment_id, preferred_store_type
)
SELECT 
  c.segment_id,
  c.preferred_category AS dominant_category,
  s.preferred_store_type AS dominant_store_type
FROM cat_counts c
JOIN store_counts s ON c.segment_id = s.segment_id
WHERE c.rn = 1 AND s.rn = 1
ORDER BY c.segment_id
""")

pref_df.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable(f"{target_catalog}.gold.segment_preferences")

print("Dominant preferences per segment extracted and saved to gold.segment_preferences:")
pref_df.show()

# %%
# MAGIC %md
# MAGIC ### 4. Register Unified Segment Profile View
# MAGIC Combines numerical centroids and categorical preferences into a single clean SQL View for dashboards.

# %%
spark.sql(f"""
CREATE OR REPLACE VIEW {target_catalog}.gold.v_segment_insights AS
SELECT 
    c.segment_id,
    c.segment_label,
    c.customer_count,
    c.avg_total_spend,
    c.avg_total_orders,
    c.avg_order_value,
    c.avg_recency_days,
    c.promo_usage_pct,
    c.avg_loyalty_points,
    c.avg_customer_tenure_days,
    p.dominant_category,
    p.dominant_store_type
FROM {target_catalog}.gold.segment_centroids c
JOIN {target_catalog}.gold.segment_preferences p ON c.segment_id = p.segment_id
ORDER BY c.segment_id
""")

print(f"Unified SQL View registered successfully: {target_catalog}.gold.v_segment_insights")
# %%
