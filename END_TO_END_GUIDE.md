# Customer Segmentation Solution Accelerator
## Complete End-to-End Implementation Guide

---

## Table of Contents

1. [Overview](#overview)
2. [Architecture](#architecture)
3. [Data Pipeline Flow](#data-pipeline-flow)
4. [Setup & Installation](#setup--installation)
5. [Data Schemas](#data-schemas)
6. [Pipeline Execution](#pipeline-execution)
7. [Machine Learning Models](#machine-learning-models)
8. [Dashboard & Visualization](#dashboard--visualization)
9. [Monitoring & Operations](#monitoring--operations)
10. [Troubleshooting](#troubleshooting)
11. [Best Practices](#best-practices)

---

## Overview

### What is This Accelerator?

The Customer Segmentation Solution Accelerator is an end-to-end solution that helps retail businesses:

1. **Segment Customers**: Automatically group customers into 5-7 behavioral segments
2. **Understand Behavior**: Analyze RFM, loyalty, product affinity, and engagement patterns
3. **Target Marketing**: Personalize campaigns per segment for higher conversion
4. **Track Evolution**: Monitor segment migration and customer lifecycle

### Business Problems Solved

- ❌ **Generic Marketing**: One-size-fits-all campaigns with low ROI
- ❌ **Unknown Customer Value**: Can't prioritize high-value vs. low-value customers
- ❌ **Wasted Marketing Spend**: Sending same promotions to everyone
- ❌ **Poor Personalization**: No understanding of product/channel preferences
- ❌ **Reactive Retention**: Only addressing churn after customers leave

### Solution Delivered

✅ **Automated Segmentation**: 5-7 behavioral segments updated daily  
✅ **Actionable Insights**: Segment profiles with product/channel preferences  
✅ **Targeted Campaigns**: Marketing recommendations per segment  
✅ **Migration Tracking**: Monitor customers moving between segments  
✅ **Production-Ready**: Enterprise-grade, scalable architecture  

---

## Architecture

### Medallion Architecture (Bronze → Silver → Gold)

```
┌─────────────────────────────────────────────────────────────────────┐
│                      SOURCE SYSTEMS (PostgreSQL)                     │
│  Customers │ Orders │ Products │ Loyalty │ Promotions │ Stores     │
└────────────────┬────────────────────────────────────────────────────┘
                 │ JDBC Ingestion (Parallel)
                 ▼
┌─────────────────────────────────────────────────────────────────────┐
│                    BRONZE LAYER (Raw Data)                           │
│  15 tables │ Faithful replica │ No transformations                   │
│  • customers  • orders  • products  • loyalty_accounts  • stores    │
└────────────────┬────────────────────────────────────────────────────┘
                 │ Data Quality │ Validation │ Cleansing
                 ▼
┌─────────────────────────────────────────────────────────────────────┐
│                   SILVER LAYER (Cleansed Data)                       │
│  15 tables │ Quality validated │ Business rules applied              │
│  • Null checks  • Range validation  • Referential integrity         │
└────────────────┬────────────────────────────────────────────────────┘
                 │ Feature Engineering (RFM, Loyalty, Affinity)
                 ▼
┌─────────────────────────────────────────────────────────────────────┐
│                GOLD LAYER (Feature Store - 40+ features)             │
│  customer_features table with engineered features:                   │
│  • RFM metrics  • Loyalty metrics  • Product affinity               │
│  • Channel preferences  • Promotion behavior  • Engagement          │
└────────────────┬────────────────────────────────────────────────────┘
                 │ K-Means Clustering (k=3 to k=7)
                 ▼
┌─────────────────────────────────────────────────────────────────────┐
│               ML SEGMENTATION OUTPUT (Gold Tables)                   │
│  • customer_segments (assignments)                                   │
│  • segment_centroids (average characteristics)                       │
│  • segment_preferences (dominant behaviors)                          │
└────────────────┬────────────────────────────────────────────────────┘
                 │ BI Views & Dashboards
                 ▼
┌─────────────────────────────────────────────────────────────────────┐
│                    OUTPUT (Dashboards & APIs)                        │
│  • v_segment_insights  • v_customer_detail  • v_segment_migration  │
└─────────────────────────────────────────────────────────────────────┘
```

### Technology Components

| Component | Technology | Purpose |
|-----------|-----------|----------|
| **Data Platform** | Databricks | Unified analytics and ML platform |
| **Storage** | Delta Lake | ACID transactions, time travel |
| **Catalog** | Unity Catalog | Centralized governance |
| **Compute** | Apache Spark | Distributed data processing |
| **Orchestration** | Databricks Asset Bundles | Job scheduling and dependencies |
| **ML Training** | Spark MLlib + scikit-learn | K-Means clustering |
| **ML Tracking** | MLflow | Experiment tracking and model registry |
| **Dashboards** | Lakeview | Interactive visualizations |
| **Source DB** | PostgreSQL/Supabase | Operational data store |

---

## Data Pipeline Flow

### Phase 1: Platform Setup

**Objective**: Create Unity Catalog schemas and operational tables

**Script**: `notebooks/00_setup_platform.py`  
**Frequency**: One-time setup  
**Duration**: ~3-5 minutes

**Process**:
1. Create Unity Catalog (`cs_dev`)
2. Create schemas (bronze, silver, gold, operations)
3. Create operations tables:
   - `pipeline_execution_log`
   - `rejected_records`
   - `data_quality_report`
   - `feature_metrics`
   - `feature_drift_log`
   - `model_metrics`
   - `daily_monitoring_summary`

### Phase 2: Bronze Ingestion (Raw Data)

**Objective**: Ingest raw operational data from PostgreSQL

**Script**: `notebooks/01_jdbc_ingest.py`  
**Input**: 15 source tables  
**Output**: 15 Bronze tables (faithful replicas)  
**Frequency**: Daily  
**Duration**: ~8-12 minutes

**Process**:
1. Connect to PostgreSQL via JDBC
2. Extract data in parallel (4 partitions per table)
3. Write to Delta tables in Bronze schema
4. Log execution metrics

**Key Tables Ingested**:
- Customer Domain: customers, customer_addresses, loyalty_accounts, customer_preferences
- Product Domain: categories, brands, products
- Store Domain: stores
- Sales Domain: orders, order_items, payments
- Marketing Domain: campaigns, promotions, coupon_redemptions
- Reference Data: payment_methods


### Phase 3: Silver Transformation (Data Cleansing)

**Objective**: Cleanse, validate, and normalize raw data

**Script**: `notebooks/02_bronze_to_silver.py`  
**Input**: 15 Bronze tables  
**Output**: 15 Silver tables + rejected_records  
**Frequency**: Daily  
**Duration**: ~10-15 minutes

**Data Quality Checks**:
- ✅ Null checks on required fields
- ✅ Data type validation
- ✅ Range checks (e.g., dates, amounts)
- ✅ Format validation (email, phone)
- ✅ Referential integrity (orders → customers, items → products)

**Rejected Records**: Quarantined to `operations.rejected_records` for triage

### Phase 4: Gold Feature Engineering

**Objective**: Engineer 40+ ML-ready features for segmentation

**Script**: `notebooks/03_gold_features.py`  
**Input**: Silver tables  
**Output**: `gold.customer_features` (40+ features per customer)  
**Frequency**: Daily  
**Duration**: ~12-18 minutes

**Feature Categories**:
1. **RFM Features** (3): recency_days, frequency_orders, monetary_value
2. **Spending Features** (6): total_spend, avg_order_value, min/max/std order value
3. **Loyalty Features** (4): loyalty_points, tier, member_days
4. **Product Affinity** (6): unique products/categories/brands, top category/brand
5. **Product Diversity** (2): category_diversity, brand_diversity
6. **Store Features** (4): unique stores, preferred store, store type, online ratio
7. **Promotion Features** (4): promo orders, promo ratio, total/avg discounts
8. **Engagement Features** (5): tenure, days between orders, order frequency, etc.

### Phase 5: ML Training & Segmentation

**Objective**: Train K-Means model and assign segments

**Scripts**: 
- `notebooks/04_customer_segmentation.py` or `notebooks/05_ml_training.py`
- `notebooks/06_batch_inference.py`

**Input**: `gold.customer_features`  
**Output**: 
- MLflow registered model
- `gold.customer_segments`
- `gold.segment_centroids`
- `gold.segment_preferences`

**Frequency**: Monthly training, daily inference  
**Duration**: ~15-20 minutes (training), ~8-12 minutes (inference)

**Process**:
1. Load features for all customers
2. Normalize features (StandardScaler)
3. Test k=3 to k=7 clusters
4. Select optimal k based on silhouette score (>0.25)
5. Train final model
6. Register in MLflow
7. Assign segments to all customers
8. Profile each segment (centroids & preferences)

---

## Machine Learning Models

### K-Means Clustering Details

**Algorithm**: K-Means (Spark MLlib)

**Key Features** (8 used for clustering):
- tenure_days
- total_orders
- total_spend
- avg_order_value
- recency_days
- promo_use_ratio
- loyalty_points
- loyalty_tier_code

**Preprocessing**:
- StandardScaler normalization
- Handle missing values (median imputation)
- Remove outliers (>3 std dev)

**Model Selection**:
- Test k=3, 4, 5, 6, 7
- Calculate silhouette score for each k
- Select k with highest score (minimum 0.25)
- Typical optimal k: 5-6 segments

**Evaluation Metrics**:
- Silhouette Score: 0.30-0.45 (typical for behavioral segmentation)
- Davies-Bouldin Index: Lower is better
- Calinski-Harabasz Score: Higher is better

**Segment Labeling**:
Based on profiling heuristics after clustering:
- High spend + low recency = VIP / High Value
- High frequency + moderate spend = Loyal Regulars
- High promo usage + lower AOV = Price Sensitive
- High recency + declining frequency = At-Risk
- Moderate metrics = Occasional Shoppers
- New signups = New Customers
- No recent activity = Inactive

---

## Dashboard & Visualization

### Key Analytical Views

#### 1. v_segment_insights
**Purpose**: Unified customer segmentation view

**Columns**:
- Customer info + segment assignment
- Customer features (RFM, loyalty, preferences)
- Segment centroids (for comparison)
- Segment characteristics

**Use**: Primary view for BI dashboards and reports

#### 2. v_segment_summary
**Purpose**: Aggregate segment metrics

**Metrics per Segment**:
- Customer count
- Average customer value
- Total segment value
- Avg recency, frequency, monetary
- Avg tenure and promo usage
- Marketing opt-in percentage
- Top category, brand, channel

**Use**: Executive dashboards, segment comparison

#### 3. v_customer_detail
**Purpose**: Individual customer 360 view

**Contents**:
- Customer identity and profile
- Current segment assignment
- Behavioral metrics
- Comparison to segment average

**Use**: CRM systems, customer detail pages

#### 4. v_segment_migration
**Purpose**: Track segment changes

**Shows**:
- Previous segment → Current segment
- Migration status (New, Stable, Changed)
- Customer metrics

**Use**: Identify at-risk transitions, measure campaign effectiveness

---

## Setup & Installation

### Step-by-Step Setup

#### Step 1: Configure Secrets (5 minutes)

```bash
# Create secret scope
databricks secrets create-scope supabase-creds

# Add database credentials
databricks secrets put-secret supabase-creds db-host \
  --string-value "your-db-host.supabase.co"

databricks secrets put-secret supabase-creds db-port \
  --string-value "5432"

databricks secrets put-secret supabase-creds db-name \
  --string-value "postgres"

databricks secrets put-secret supabase-creds db-user \
  --string-value "your-username"

databricks secrets put-secret supabase-creds db-password \
  --string-value "your-password"
```

#### Step 2: Configure Pipeline (2 minutes)

Edit `config/pipeline.yml`:
```yaml
pipeline:
  catalog: cs_dev  # Change if needed
  secret_scope: supabase-creds
```

#### Step 3: Deploy Bundle (3 minutes)

```bash
# Validate
databricks bundle validate --target dev

# Deploy
databricks bundle deploy --target dev
```

#### Step 4: Run Setup (5 minutes)

```bash
databricks bundle run platform_setup_job --target dev
```

#### Step 5: First Full Run (30 minutes)

```bash
# Option 1: Run end-to-end
databricks bundle run e2e_orchestration_job --target dev

# Option 2: Run individual jobs
databricks bundle run ingestion_job --target dev
databricks bundle run silver_pipeline_job --target dev
databricks bundle run gold_pipeline_job --target dev
databricks bundle run ml_training_job --target dev
databricks bundle run ml_inference_job --target dev
```

---

## Monitoring & Operations

### Key Operational Tables

1. **operations.pipeline_execution_log**: Job execution history
2. **operations.rejected_records**: DQ failures
3. **operations.data_quality_report**: DQ metrics
4. **operations.feature_metrics**: Feature generation metrics
5. **operations.feature_drift_log**: Feature distribution changes
6. **operations.model_metrics**: Model performance tracking
7. **operations.daily_monitoring_summary**: Daily pipeline health

### Monitoring Queries

**Check Pipeline Status**:
```sql
SELECT run_date, task_name, status, duration_seconds
FROM cs_dev.operations.pipeline_execution_log
WHERE run_date = CURRENT_DATE()
ORDER BY created_at DESC;
```

**Check Data Quality**:
```sql
SELECT table_name, quality_score, invalid_records
FROM cs_dev.operations.data_quality_report
WHERE run_date = CURRENT_DATE()
ORDER BY quality_score ASC;
```

**Check Feature Drift**:
```sql
SELECT feature_name, mean_drift_pct, drift_detected
FROM cs_dev.operations.feature_drift_log
WHERE drift_detected = TRUE
ORDER BY ABS(mean_drift_pct) DESC;
```

---

## Troubleshooting

### Common Issues

#### Issue 1: "Secret not found"
**Solution**: Create secrets as shown in Setup Step 1

#### Issue 2: "Table not found"
**Solution**: Run `platform_setup_job` first

#### Issue 3: Low Silhouette Score (<0.25)
**Causes**:
- Insufficient data (need 1000+ customers)
- Features not normalized
- Too many/few clusters

**Solution**: Review feature engineering, adjust k range

---

## Best Practices

1. **Retraining**: Monthly or when silhouette score drops >10%
2. **Feature Drift**: Monitor weekly, retrain if drift detected
3. **Segment Stability**: Aim for <20% customer migration per month
4. **Data Quality**: Maintain >95% DQ score
5. **Campaign Testing**: A/B test segment-based campaigns

---

## Appendix

### File Reference

```
Repository Root
├── schemas/
│   ├── 01_raw_data_schema.sql (15.7 KB) - 15 Bronze tables
│   ├── 02_intermediate_tables_schema.sql (18.1 KB) - Silver + Gold features
│   └── 03_output_tables_schema.sql (19.0 KB) - Segmentation outputs
├── README.md (16.6 KB) - Quick start guide
└── END_TO_END_GUIDE.md - This file
```

### Glossary

- **RFM**: Recency, Frequency, Monetary value segmentation
- **K-Means**: Unsupervised clustering algorithm
- **Silhouette Score**: Measure of cluster quality (0-1, higher is better)
- **DAB**: Databricks Asset Bundle
- **DQ**: Data Quality
- **AOV**: Average Order Value
- **LTV**: Lifetime Value

---

**Version**: 1.0  
**Last Updated**: 2026-07-29  
**Status**: Production Ready ✅

For questions or support, contact: data-platform@company.com
