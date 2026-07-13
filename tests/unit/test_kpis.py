import pytest
from unittest.mock import MagicMock, patch
from pyspark.sql import SparkSession
from src.business.kpis import calculate_and_save_segment_kpis

def test_calculate_and_save_segment_kpis(spark):
    # 1. Create mock data
    schema = [
        "customer_id", "cluster_id", "cluster_name", "total_spend", "avg_order_value",
        "total_orders", "recency_days", "loyalty_points", "promo_use_ratio",
        "preferred_category", "preferred_store_type"
    ]
    data = [
        (1, 0, "VIP", 1000.0, 100.0, 10, 5, 200, 0.2, "Electronics", "Online"),
        (2, 0, "VIP", 2000.0, 200.0, 10, 2, 400, 0.1, "Electronics", "Online"),
        (3, 1, "Price Sensitive", 100.0, 50.0, 2, 30, 20, 0.8, "Apparel", "Store"),
        (4, 1, "Price Sensitive", 200.0, 50.0, 4, 25, 30, 0.9, "Apparel", "Store"),
    ]
    predictions_df = spark.createDataFrame(data, schema)
    
    # Mock writing to delta table
    with patch.object(predictions_df.write, "saveAsTable") as mock_save:
        kpi_df = calculate_and_save_segment_kpis(
            predictions_df=predictions_df,
            catalog="test_catalog",
            gold_schema="test_gold"
        )
        
        # Verify schema columns
        columns = kpi_df.columns
        assert "cluster_id" in columns
        assert "cluster_name" in columns
        assert "customer_count" in columns
        assert "segment_percentage" in columns
        assert "total_revenue" in columns
        assert "revenue_percentage" in columns
        assert "preferred_category" in columns
        assert "preferred_store_type" in columns
        assert "report_date" in columns
        
        # Collect rows
        rows = kpi_df.collect()
        assert len(rows) == 2
        
        # Segment 0 details (VIP)
        vip_row = [r for r in rows if r["cluster_id"] == 0][0]
        assert vip_row["customer_count"] == 2
        assert vip_row["segment_percentage"] == 0.5
        assert vip_row["total_revenue"] == 3000.0
        # Total spend is 3300.0. Revenue pct = 3000 / 3300 = 0.909090... -> rounded to 4 decimals = 0.9091
        assert vip_row["revenue_percentage"] == 0.9091
        assert vip_row["preferred_category"] == "Electronics"
        assert vip_row["preferred_store_type"] == "Online"
        
        # Segment 1 details (Price Sensitive)
        ps_row = [r for r in rows if r["cluster_id"] == 1][0]
        assert ps_row["customer_count"] == 2
        assert ps_row["segment_percentage"] == 0.5
        assert ps_row["total_revenue"] == 3000.0 or ps_row["total_revenue"] == 300.0  # Total spend is 300.0
        assert ps_row["total_revenue"] == 300.0
        assert ps_row["revenue_percentage"] == 0.0909
        assert ps_row["preferred_category"] == "Apparel"
        assert ps_row["preferred_store_type"] == "Store"
