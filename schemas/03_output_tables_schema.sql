-- =====================================================================
-- CUSTOMER SEGMENTATION BUNDLE
-- OUTPUT TABLES SCHEMA (GOLD LAYER - UI DISPLAY)
-- =====================================================================
-- Description: Schema definitions for Gold layer segmentation outputs
--              and analytical views consumed by dashboards and UI.
-- =====================================================================

USE CATALOG cs_dev;
USE SCHEMA gold;

-- =====================================================================
-- ML SEGMENTATION OUTPUT TABLES
-- =====================================================================

-- Customer segments - ML cluster assignments
CREATE TABLE IF NOT EXISTS customer_segments (
    customer_id             STRING        COMMENT 'Unique customer identifier',
    segment_id              INT           COMMENT 'Assigned segment/cluster ID (0-6)',
    segment_label           STRING        COMMENT 'Human-readable segment name',
    cluster_distance        DECIMAL(10,4) COMMENT 'Distance from customer to cluster centroid',
    confidence_score        DECIMAL(5,4)  COMMENT 'Segment assignment confidence (0-1)',
    assignment_date         DATE          COMMENT 'Date of segment assignment',
    model_version           STRING        COMMENT 'ML model version used',
    -- Key segment characteristics
    segment_size            INT           COMMENT 'Total customers in this segment',
    segment_avg_ltv         DECIMAL(10,2) COMMENT 'Average customer value in segment',
    segment_churn_risk      STRING        COMMENT 'Segment churn risk level (Low, Medium, High)',
    -- Metadata
    created_at              TIMESTAMP     COMMENT 'Record creation timestamp',
    pipeline_run_id         STRING        COMMENT 'Pipeline run identifier',
    PRIMARY KEY (customer_id, assignment_date)
) COMMENT 'Customer segment assignments from K-Means clustering with metadata';

-- Segment centroids - cluster center points
CREATE TABLE IF NOT EXISTS segment_centroids (
    segment_id              INT           COMMENT 'Segment/cluster ID',
    segment_label           STRING        COMMENT 'Human-readable segment name',
    -- RFM Centroids
    avg_recency_days        DECIMAL(10,2) COMMENT 'Average recency in days',
    avg_frequency           DECIMAL(10,2) COMMENT 'Average order frequency',
    avg_monetary            DECIMAL(10,2) COMMENT 'Average monetary value',
    -- Spending Centroids
    avg_total_orders        DECIMAL(10,2) COMMENT 'Average total orders',
    avg_total_spend         DECIMAL(10,2) COMMENT 'Average total spend',
    avg_order_value         DECIMAL(10,2) COMMENT 'Average order value',
    -- Loyalty Centroids
    avg_loyalty_points      DECIMAL(10,2) COMMENT 'Average loyalty points',
    avg_loyalty_tier_code   DECIMAL(5,2)  COMMENT 'Average loyalty tier code',
    -- Promotion Centroids
    avg_promo_use_ratio     DECIMAL(5,4)  COMMENT 'Average promo usage ratio',
    -- Engagement Centroids
    avg_tenure_days         DECIMAL(10,2) COMMENT 'Average customer tenure',
    -- Segment Metrics
    customer_count          INT           COMMENT 'Number of customers in segment',
    total_segment_value     DECIMAL(12,2) COMMENT 'Total value of segment',
    -- Metadata
    model_version           STRING        COMMENT 'ML model version',
    created_at              TIMESTAMP     COMMENT 'Record creation timestamp',
    pipeline_run_id         STRING        COMMENT 'Pipeline run identifier',
    PRIMARY KEY (segment_id)
) COMMENT 'Cluster centroid profiles showing average characteristics per segment';

-- Segment preferences - dominant behaviors per segment
CREATE TABLE IF NOT EXISTS segment_preferences (
    segment_id              INT           COMMENT 'Segment/cluster ID',
    segment_label           STRING        COMMENT 'Human-readable segment name',
    -- Product Preferences
    top_category            STRING        COMMENT 'Most popular product category in segment',
    top_category_pct        DECIMAL(5,2)  COMMENT 'Percentage of segment purchasing top category',
    top_brand               STRING        COMMENT 'Most popular brand in segment',
    top_brand_pct           DECIMAL(5,2)  COMMENT 'Percentage of segment purchasing top brand',
    avg_unique_products     DECIMAL(10,2) COMMENT 'Average unique products per customer',
    avg_category_diversity  DECIMAL(5,4)  COMMENT 'Average category diversity score',
    -- Channel Preferences
    preferred_store_type    STRING        COMMENT 'Most common store type (Physical, Online, Outlet)',
    store_type_pct          DECIMAL(5,2)  COMMENT 'Percentage using preferred store type',
    avg_online_ratio        DECIMAL(5,4)  COMMENT 'Average online order ratio',
    -- Promotion Behavior
    avg_promo_orders        DECIMAL(10,2) COMMENT 'Average promo orders per customer',
    price_sensitive_pct     DECIMAL(5,2)  COMMENT 'Percentage considered price sensitive',
    -- Communication Preferences
    marketing_opt_in_pct    DECIMAL(5,2)  COMMENT 'Percentage opted into marketing',
    preferred_channel       STRING        COMMENT 'Most common communication channel',
    -- Metadata
    customer_count          INT           COMMENT 'Number of customers in segment',
    created_at              TIMESTAMP     COMMENT 'Record creation timestamp',
    pipeline_run_id         STRING        COMMENT 'Pipeline run identifier',
    PRIMARY KEY (segment_id)
) COMMENT 'Segment-level behavioral preferences and dominant characteristics';

-- =====================================================================
-- DASHBOARD ANALYTICAL VIEWS
-- =====================================================================

-- Segment insights view - Unified BI-ready view
CREATE OR REPLACE VIEW v_segment_insights AS
SELECT 
    -- Customer Information
    seg.customer_id,
    seg.segment_id,
    seg.segment_label,
    seg.cluster_distance,
    seg.confidence_score,
    seg.assignment_date,
    seg.segment_size,
    seg.segment_avg_ltv,
    seg.segment_churn_risk,
    -- Customer Features (from customer_features)
    feat.recency_days,
    feat.frequency_orders AS total_orders,
    feat.monetary_value AS total_spend,
    feat.avg_order_value,
    feat.rfm_score,
    feat.loyalty_tier,
    feat.loyalty_points,
    feat.tenure_days,
    feat.promo_use_ratio,
    feat.unique_categories,
    feat.unique_brands,
    feat.top_category,
    feat.top_brand,
    feat.preferred_store_type,
    feat.online_order_ratio,
    feat.marketing_opt_in,
    -- Segment Centroids (for comparison)
    cent.avg_recency_days AS segment_avg_recency,
    cent.avg_frequency AS segment_avg_frequency,
    cent.avg_monetary AS segment_avg_monetary,
    cent.avg_total_spend AS segment_avg_spend,
    cent.customer_count AS segment_total_customers,
    -- Segment Preferences
    pref.top_category AS segment_top_category,
    pref.top_brand AS segment_top_brand,
    pref.preferred_store_type AS segment_preferred_store,
    pref.avg_online_ratio AS segment_avg_online_ratio,
    pref.price_sensitive_pct AS segment_price_sensitive_pct
FROM customer_segments seg
LEFT JOIN customer_features feat ON seg.customer_id = feat.customer_id
LEFT JOIN segment_centroids cent ON seg.segment_id = cent.segment_id
LEFT JOIN segment_preferences pref ON seg.segment_id = pref.segment_id
WHERE seg.assignment_date = (SELECT MAX(assignment_date) FROM customer_segments)
COMMENT 'Unified customer segmentation view combining customer features, segment assignments, and segment profiles for BI dashboards';

-- Segment summary view - Aggregate segment metrics
CREATE OR REPLACE VIEW v_segment_summary AS
SELECT 
    seg.segment_id,
    seg.segment_label,
    COUNT(DISTINCT seg.customer_id) AS customer_count,
    ROUND(AVG(feat.total_spend), 2) AS avg_customer_value,
    ROUND(SUM(feat.total_spend), 2) AS total_segment_value,
    ROUND(AVG(feat.recency_days), 1) AS avg_recency_days,
    ROUND(AVG(feat.total_orders), 1) AS avg_total_orders,
    ROUND(AVG(feat.avg_order_value), 2) AS avg_order_value,
    ROUND(AVG(feat.tenure_days), 0) AS avg_tenure_days,
    ROUND(AVG(feat.promo_use_ratio), 3) AS avg_promo_usage,
    ROUND(100.0 * SUM(CASE WHEN feat.marketing_opt_in THEN 1 ELSE 0 END) / COUNT(*), 1) AS marketing_opt_in_pct,
    pref.top_category AS segment_top_category,
    pref.top_brand AS segment_top_brand,
    pref.preferred_store_type AS segment_preferred_channel,
    seg.segment_churn_risk,
    MAX(seg.assignment_date) AS latest_assignment_date
FROM customer_segments seg
INNER JOIN customer_features feat ON seg.customer_id = feat.customer_id
LEFT JOIN segment_preferences pref ON seg.segment_id = pref.segment_id
WHERE seg.assignment_date = (SELECT MAX(assignment_date) FROM customer_segments)
GROUP BY 
    seg.segment_id, 
    seg.segment_label, 
    seg.segment_churn_risk,
    pref.top_category,
    pref.top_brand,
    pref.preferred_store_type
ORDER BY customer_count DESC
COMMENT 'Segment-level summary metrics for executive dashboards';

-- Customer detail view - Individual customer 360 with segment context
CREATE OR REPLACE VIEW v_customer_detail AS
SELECT 
    -- Customer Identity
    c.customer_id,
    c.first_name,
    c.last_name,
    c.email,
    c.phone,
    c.signup_date,
    c.customer_status,
    -- Segment Assignment
    seg.segment_id,
    seg.segment_label,
    seg.confidence_score,
    seg.cluster_distance,
    -- Customer Behavior
    feat.recency_days,
    feat.total_orders,
    feat.total_spend,
    feat.avg_order_value,
    feat.rfm_score,
    feat.tenure_days,
    feat.avg_days_between_orders,
    -- Loyalty
    feat.loyalty_tier,
    feat.loyalty_points,
    feat.loyalty_member_days,
    -- Product Preferences
    feat.unique_products,
    feat.unique_categories,
    feat.unique_brands,
    feat.top_category,
    feat.top_brand,
    -- Channel Preferences
    feat.preferred_store_type,
    feat.online_order_ratio,
    feat.unique_stores,
    -- Promotion Behavior
    feat.promo_use_ratio,
    feat.total_promo_discount,
    -- Engagement
    feat.marketing_opt_in,
    -- Comparison to Segment
    CASE 
        WHEN feat.total_spend > cent.avg_monetary THEN 'Above Average'
        WHEN feat.total_spend < cent.avg_monetary THEN 'Below Average'
        ELSE 'Average'
    END AS spending_vs_segment,
    CASE 
        WHEN feat.recency_days < cent.avg_recency_days THEN 'More Recent'
        WHEN feat.recency_days > cent.avg_recency_days THEN 'Less Recent'
        ELSE 'Average'
    END AS recency_vs_segment
FROM silver.customers c
INNER JOIN customer_segments seg ON c.customer_id = seg.customer_id
INNER JOIN customer_features feat ON c.customer_id = feat.customer_id
LEFT JOIN segment_centroids cent ON seg.segment_id = cent.segment_id
WHERE seg.assignment_date = (SELECT MAX(assignment_date) FROM customer_segments)
COMMENT 'Individual customer 360-degree view with segmentation context for CRM and customer detail pages';

-- Segment migration view - Track segment changes over time
CREATE OR REPLACE VIEW v_segment_migration AS
WITH ranked_segments AS (
    SELECT 
        customer_id,
        segment_id,
        segment_label,
        assignment_date,
        ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY assignment_date DESC) AS rn
    FROM customer_segments
),
current_seg AS (
    SELECT customer_id, segment_id AS current_segment, segment_label AS current_label
    FROM ranked_segments WHERE rn = 1
),
previous_seg AS (
    SELECT customer_id, segment_id AS previous_segment, segment_label AS previous_label
    FROM ranked_segments WHERE rn = 2
)
SELECT 
    curr.customer_id,
    prev.previous_segment,
    prev.previous_label,
    curr.current_segment,
    curr.current_label,
    CASE 
        WHEN prev.previous_segment IS NULL THEN 'New'
        WHEN prev.previous_segment = curr.current_segment THEN 'Stable'
        ELSE 'Changed'
    END AS migration_status,
    feat.total_orders,
    feat.total_spend,
    feat.recency_days
FROM current_seg curr
LEFT JOIN previous_seg prev ON curr.customer_id = prev.customer_id
LEFT JOIN customer_features feat ON curr.customer_id = feat.customer_id
COMMENT 'Customer segment migration tracking showing segment changes over time';

-- =====================================================================
-- OPERATIONAL TABLES
-- =====================================================================
USE SCHEMA operations;

-- Pipeline execution log
CREATE TABLE IF NOT EXISTS pipeline_execution_log (
    log_id                  STRING        COMMENT 'Unique log entry identifier',
    run_id                  STRING        COMMENT 'Pipeline run identifier',
    run_date                DATE          COMMENT 'Pipeline run date',
    task_name               STRING        COMMENT 'Task/job name',
    table_name              STRING        COMMENT 'Target table name',
    status                  STRING        COMMENT 'Execution status (SUCCESS, WARN, FAILED)',
    rows_processed          LONG          COMMENT 'Number of rows processed',
    duration_seconds        DOUBLE        COMMENT 'Execution duration in seconds',
    message                 STRING        COMMENT 'Status message or error details',
    created_at              TIMESTAMP     COMMENT 'Log entry creation timestamp',
    PRIMARY KEY (log_id)
) COMMENT 'Pipeline execution audit log';

-- Rejected records quarantine
CREATE TABLE IF NOT EXISTS rejected_records (
    rejection_id            STRING        COMMENT 'Unique rejection identifier',
    run_id                  STRING        COMMENT 'Pipeline run identifier',
    run_date                DATE          COMMENT 'Pipeline run date',
    source_table            STRING        COMMENT 'Source table name',
    rule_name               STRING        COMMENT 'Data quality rule name',
    violation_reason        STRING        COMMENT 'Reason for rejection',
    record_key              STRING        COMMENT 'Record primary key value',
    created_at              TIMESTAMP     COMMENT 'Rejection timestamp',
    PRIMARY KEY (rejection_id)
) COMMENT 'Quarantine table for records failing data quality checks';

-- Data quality report
CREATE TABLE IF NOT EXISTS data_quality_report (
    report_id               STRING        COMMENT 'Unique report identifier',
    run_id                  STRING        COMMENT 'Pipeline run identifier',
    run_date                DATE          COMMENT 'Pipeline run date',
    table_name              STRING        COMMENT 'Table name',
    stage                   STRING        COMMENT 'Processing stage (silver, gold)',
    execution_time          TIMESTAMP     COMMENT 'Execution timestamp',
    status                  STRING        COMMENT 'DQ status (SUCCESS, WARN, FAILED)',
    records_read            LONG          COMMENT 'Records read',
    records_written         LONG          COMMENT 'Records written',
    duplicates              LONG          COMMENT 'Duplicate records found',
    invalid_records         LONG          COMMENT 'Invalid records found',
    quality_score           DOUBLE        COMMENT 'Overall quality score (0-100)',
    error_message           STRING        COMMENT 'Error details if failed',
    created_at              TIMESTAMP     COMMENT 'Report creation timestamp',
    PRIMARY KEY (report_id)
) COMMENT 'Data quality execution report';

-- Feature metrics tracking
CREATE TABLE IF NOT EXISTS feature_metrics (
    metric_id               STRING        COMMENT 'Unique metric identifier',
    run_id                  STRING        COMMENT 'Pipeline run identifier',
    run_date                DATE          COMMENT 'Pipeline run date',
    feature_table           STRING        COMMENT 'Feature table name',
    customer_count          LONG          COMMENT 'Number of customers processed',
    feature_count           INT           COMMENT 'Number of features generated',
    null_rate               DOUBLE        COMMENT 'Overall null rate across features',
    duration_seconds        DOUBLE        COMMENT 'Processing duration',
    status                  STRING        COMMENT 'Status (SUCCESS, FAILED)',
    created_at              TIMESTAMP     COMMENT 'Metric creation timestamp',
    PRIMARY KEY (metric_id)
) COMMENT 'Feature engineering metrics tracking';

-- Feature drift log
CREATE TABLE IF NOT EXISTS feature_drift_log (
    drift_id                STRING        COMMENT 'Unique drift entry identifier',
    run_id                  STRING        COMMENT 'Pipeline run identifier',
    run_date                DATE          COMMENT 'Pipeline run date',
    feature_name            STRING        COMMENT 'Feature name',
    baseline_mean           DOUBLE        COMMENT 'Baseline mean value',
    current_mean            DOUBLE        COMMENT 'Current mean value',
    mean_drift_pct          DOUBLE        COMMENT 'Percentage change in mean',
    drift_detected          BOOLEAN       COMMENT 'Whether drift exceeds threshold',
    threshold               DOUBLE        COMMENT 'Drift detection threshold',
    created_at              TIMESTAMP     COMMENT 'Drift log timestamp',
    PRIMARY KEY (drift_id)
) COMMENT 'Feature drift detection log for model monitoring';

-- Model performance metrics
CREATE TABLE IF NOT EXISTS model_metrics (
    metric_id               STRING        COMMENT 'Unique metric identifier',
    run_id                  STRING        COMMENT 'Training run identifier',
    model_name              STRING        COMMENT 'Model name',
    model_version           STRING        COMMENT 'Model version',
    metric_name             STRING        COMMENT 'Metric name (silhouette_score, davies_bouldin, etc.)',
    metric_value            DOUBLE        COMMENT 'Metric value',
    k_clusters              INT           COMMENT 'Number of clusters',
    created_at              TIMESTAMP     COMMENT 'Metric creation timestamp',
    PRIMARY KEY (metric_id)
) COMMENT 'ML model performance metrics';

-- Daily monitoring summary
CREATE TABLE IF NOT EXISTS daily_monitoring_summary (
    summary_id              STRING        COMMENT 'Unique summary identifier',
    run_date                DATE          COMMENT 'Summary date',
    pipelines_run           INT           COMMENT 'Number of pipelines executed',
    pipelines_success       INT           COMMENT 'Number of successful pipelines',
    pipelines_failed        INT           COMMENT 'Number of failed pipelines',
    avg_quality_score       DOUBLE        COMMENT 'Average data quality score',
    total_customers         LONG          COMMENT 'Total customers processed',
    total_segments          INT           COMMENT 'Number of segments',
    model_version           STRING        COMMENT 'Active model version',
    created_at              TIMESTAMP     COMMENT 'Summary creation timestamp',
    PRIMARY KEY (summary_id)
) COMMENT 'Daily operational monitoring summary';

-- =====================================================================
-- END OF OUTPUT TABLES SCHEMA
-- =====================================================================
