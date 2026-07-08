-- =====================================================================
-- Customer Segmentation — Declarative Segment Insights View
-- =====================================================================
-- Unified view combining centroid metrics and categorical preferences
-- for direct consumption by BI tools and dashboards.
--
-- Usage: Replace ${catalog} with your target catalog name.
-- =====================================================================

CREATE OR REPLACE VIEW ${catalog}.gold.v_segment_insights AS
SELECT
    c.segment_id,
    c.segment_label,
    c.customer_count,

    -- Monetary metrics
    c.avg_total_spend,
    c.avg_order_value,

    -- Frequency metrics
    c.avg_total_orders,

    -- Recency metrics
    c.avg_recency_days,

    -- Engagement metrics
    c.promo_usage_pct,
    c.avg_loyalty_points,

    -- Tenure
    c.avg_customer_tenure_days,

    -- Behavioral preferences
    p.dominant_category,
    p.dominant_store_type,

    -- Lineage
    c.inference_run_id,
    c.inference_time

FROM ${catalog}.gold.segment_centroids   c
JOIN ${catalog}.gold.segment_preferences p
  ON c.segment_id = p.segment_id
ORDER BY c.segment_id;
