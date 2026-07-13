from typing import Tuple, Dict
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

def profile_segments(predictions_df: DataFrame, features_df: DataFrame, catalog: str, gold_schema: str) -> Tuple[DataFrame, dict]:
    """
    Profiles clusters to calculate segment statistics, dynamically assigns segment names,
    and writes metrics and statistics to the Gold catalog tables.
    """
    spark = predictions_df.sparkSession
    
    # 1. Join predictions (customer_id, prediction) with all original Gold features
    # This ensures we have spend, recency, etc. even if they were excluded from ML features.
    full_profiles = (
        predictions_df
        .select("customer_id", F.col("prediction").alias("cluster_id"))
        .join(features_df, "customer_id", "inner")
    )
    
    # 2. Compute centroids/means per cluster ID
    centroids_df = (
        full_profiles
        .groupBy("cluster_id")
        .agg(
            F.count("customer_id").alias("customer_count"),
            F.avg("total_spend").alias("avg_spend"),
            F.avg("total_orders").alias("avg_frequency"),
            F.avg("recency_days").alias("avg_recency"),
            F.avg("loyalty_points").alias("avg_loyalty_points"),
            F.avg("tenure_days").alias("avg_tenure")
        )
    )
    
    centroids_list = [row.asDict() for row in centroids_df.collect()]
    
    # 3. Dynamic heuristic labeling based on computed centroids
    # Sort by spend descending
    centroids_sorted_by_spend = sorted(centroids_list, key=lambda x: x["avg_spend"], reverse=True)
    
    labels = {}
    assigned_clusters = set()
    
    # Assign VIP / High Value (highest spend)
    if centroids_sorted_by_spend:
        vip_cluster = centroids_sorted_by_spend[0]["cluster_id"]
        labels[vip_cluster] = "VIP / High Value"
        assigned_clusters.add(vip_cluster)
        
    # Assign Loyal Regulars (second highest spend)
    if len(centroids_sorted_by_spend) > 1:
        loyal_cluster = centroids_sorted_by_spend[1]["cluster_id"]
        labels[loyal_cluster] = "Loyal Regulars"
        assigned_clusters.add(loyal_cluster)
        
    # Find remaining clusters
    remaining = [c for c in centroids_list if c["cluster_id"] not in assigned_clusters]
    
    if remaining:
        # Sort remaining by recency descending (highest recency = lapsing/at risk)
        remaining_sorted_by_recency = sorted(remaining, key=lambda x: x["avg_recency"], reverse=True)
        at_risk_cluster = remaining_sorted_by_recency[0]["cluster_id"]
        labels[at_risk_cluster] = "At-Risk / Lapsing"
        assigned_clusters.add(at_risk_cluster)
        
        # Sort remaining by tenure ascending (lowest tenure = new customers)
        remaining_filtered = [c for c in remaining if c["cluster_id"] not in assigned_clusters]
        if remaining_filtered:
            remaining_sorted_by_tenure = sorted(remaining_filtered, key=lambda x: x["avg_tenure"])
            new_cluster = remaining_sorted_by_tenure[0]["cluster_id"]
            labels[new_cluster] = "New Customers"
            assigned_clusters.add(new_cluster)
            
            # Remaining are Occasional Shoppers / Price Sensitive
            remaining_filtered = [c for c in remaining_filtered if c["cluster_id"] not in assigned_clusters]
            for c in remaining_filtered:
                if float(c["avg_spend"] or 0) < float(centroids_sorted_by_spend[-1]["avg_spend"] or 0) * 1.5:
                    labels[c["cluster_id"]] = "Price Sensitive"
                else:
                    labels[c["cluster_id"]] = "Occasional Shoppers"
                    
    # Ensure all clusters have a fallback label if not matched
    for c in centroids_list:
        cid = c["cluster_id"]
        if cid not in labels:
            labels[cid] = f"Segment {cid}"
            
    # 4. Map dynamic labels back into Spark DataFrame
    mapping_expr = F.create_map([F.lit(x) for x in sum(labels.items(), ())])
    
    final_predictions = (
        predictions_df
        .withColumn("cluster_name", mapping_expr[F.col("prediction")])
    )
    
    # 5. Save aggregate segment statistics to Delta
    stats_df = (
        centroids_df
        .withColumn("cluster_name", mapping_expr[F.col("cluster_id")])
        .select(
            "cluster_id",
            "cluster_name",
            "customer_count",
            F.round("avg_spend", 2).alias("avg_spend"),
            F.round("avg_frequency", 2).alias("avg_frequency"),
            F.round("avg_recency", 1).alias("avg_recency"),
            F.round("avg_loyalty_points", 0).cast("int").alias("avg_loyalty_points")
        )
    )
    stats_df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(
        f"{catalog}.{gold_schema}.segment_statistics"
    )
    
    # 6. Save cluster centroids (unpivoted feature values) to Delta
    # Calculate averages for all numeric features
    numeric_cols = [c for c, t in features_df.dtypes if t in ["int", "double", "float", "bigint", "decimal"] and c != "customer_id"]
    
    mean_exprs = [F.avg(col_name).alias(col_name) for col_name in numeric_cols]
    feature_means_df = (
        full_profiles
        .groupBy("cluster_id")
        .agg(*mean_exprs)
    )
    
    # Melt/Unpivot features
    # Construct stack expression: "stack(N, 'feat1', feat1, 'feat2', feat2, ...)"
    stack_parts = []
    for col_name in numeric_cols:
        stack_parts.append(f"'{col_name}', `{col_name}`")
    stack_expr = f"stack({len(numeric_cols)}, {', '.join(stack_parts)}) as (feature_name, feature_value)"
    
    centroids_unpivoted = (
        feature_means_df
        .select("cluster_id", F.expr(stack_expr))
        .withColumn("feature_value", F.round("feature_value", 4))
    )
    centroids_unpivoted.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(
        f"{catalog}.{gold_schema}.cluster_centroids"
    )
    
    return final_predictions, labels
