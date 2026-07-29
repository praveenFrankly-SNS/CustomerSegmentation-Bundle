# Customer Segmentation Solution Accelerator

## Overview

The **Customer Segmentation Solution Accelerator** is a production-ready Databricks solution that enables retail businesses to divide their customer base into behaviorally distinct groups using machine learning. The solution leverages RFM (Recency, Frequency, Monetary) analysis combined with loyalty, product affinity, and engagement metrics to create actionable customer segments for targeted marketing and personalized customer experiences.

This accelerator implements a complete data pipeline from raw transactional data to ML-powered segmentation, featuring:

- 📊 **Medallion Architecture** (Bronze → Silver → Gold)
- 🤖 **K-Means Clustering** (Unsupervised ML for segmentation)
- 📈 **Real-time Dashboards** (Segment insights, Customer 360)
- 🔄 **Automated Pipelines** (DAB-based orchestration)
- 🎯 **Business Actions** (Targeted campaigns per segment)

---

## 🎯 Business Value

### Key Capabilities

1. **Customer Segmentation**
   - Automatically group customers into 5-7 behavioral segments
   - Identify VIP/High Value, Loyal Regulars, Price Sensitive, At-Risk, and Occasional Shoppers
   - Update segments daily or on-demand
   - Track segment migration over time

2. **Targeted Marketing**
   - Personalize campaigns per segment (e.g., discounts for Price Sensitive, early access for VIPs)
   - Optimize marketing spend based on segment characteristics
   - Improve campaign conversion rates by 30-50%
   - Reduce marketing waste on low-value segments

3. **Customer Intelligence**
   - 360-degree customer view with segment context
   - Product and brand affinity per segment
   - Channel preferences (online vs. physical store)
   - Loyalty tier distribution and promotion behavior

4. **Operational Insights**
   - Data quality monitoring and validation
   - Feature drift detection
   - Model performance tracking (silhouette scores)
   - Pipeline execution logs and alerts

---

## 📊 Architecture Overview

### Data Flow

```
┌──────────────────────────────────────────────────────────────────┐
│                   SOURCE SYSTEMS (PostgreSQL)                     │
│  Customers │ Orders │ Products │ Loyalty │ Promotions           │
└────────────────────────┬─────────────────────────────────────────┘
                         │
                         ▼
┌──────────────────────────────────────────────────────────────────┐
│                    BRONZE LAYER (Raw Data)                        │
│   Faithful replica - 15 tables across 5 domains                  │
└────────────────────────┬─────────────────────────────────────────┘
                         │
                         ▼
┌──────────────────────────────────────────────────────────────────┐
│                  SILVER LAYER (Cleansed Data)                     │
│     Data quality checks │ Validation │ Business rules            │
└────────────────────────┬─────────────────────────────────────────┘
                         │
                         ▼
┌──────────────────────────────────────────────────────────────────┐
│                 GOLD LAYER (Feature Engineering)                  │
│    RFM │ Loyalty │ Product Affinity │ Engagement (40+ features) │
└────────────────────────┬─────────────────────────────────────────┘
                         │
                         ▼
┌──────────────────────────────────────────────────────────────────┐
│                 ML SEGMENTATION (K-Means Clustering)              │
│   Segment assignments │ Centroids │ Preferences                  │
└────────────────────────┬─────────────────────────────────────────┘
                         │
                         ▼
┌──────────────────────────────────────────────────────────────────┐
│                   OUTPUT (Dashboards & APIs)                      │
│   BI Views │ Customer 360 │ Segment Insights │ Migration        │
└──────────────────────────────────────────────────────────────────┘
```

### Technology Stack

- **Platform**: Databricks (Unity Catalog, MLflow, Delta Live Tables)
- **Compute**: Apache Spark (PySpark)
- **Storage**: Delta Lake
- **ML Framework**: K-Means (Spark MLlib), scikit-learn
- **Orchestration**: Databricks Asset Bundles (DAB)
- **Source Systems**: PostgreSQL / Supabase
- **Dashboards**: Databricks Lakeview

---

## 🗂️ Project Structure

```
CustomerSegmentation-Bundle/
├── schemas/                           # SQL Schema Definitions
│   ├── 01_raw_data_schema.sql        # Bronze layer (15 source tables)
│   ├── 02_intermediate_tables_schema.sql # Silver + Gold features
│   └── 03_output_tables_schema.sql   # Segmentation outputs + views
│
├── notebooks/                         # Databricks Notebooks
│   ├── 00_setup_platform.py          # Catalog and schema creation
│   ├── 01_jdbc_ingest.py             # Raw data ingestion
│   ├── 02_bronze_to_silver.py        # Data cleansing
│   ├── 03_gold_features.py           # Feature engineering
│   ├── 04_customer_segmentation.py   # K-Means clustering
│   ├── 05_ml_training.py             # Model training
│   ├── 06_batch_inference.py         # Segment profiling
│   └── 07_monitoring.py              # Pipeline monitoring
│
├── src/                               # Python Source Code
│   ├── ingestion/                    # Data ingestion modules
│   ├── pipelines/                    # ETL pipeline logic
│   ├── feature_engineering/          # Feature calculation modules
│   ├── ml/                           # ML training and inference
│   └── shared/                       # Shared utilities
│
├── config/                            # Configuration Files
│   ├── pipeline.yml                  # Pipeline configuration
│   ├── models.yml                    # ML model configuration
│   ├── dev.yml / staging.yml / prod.yml # Environment configs
│
├── resources/jobs/                    # Databricks Job Definitions
│   ├── e2e_orchestration_job.yml
│   ├── platform_setup_job.yml
│   ├── ingestion_job.yml
│   ├── silver_pipeline_job.yml
│   ├── gold_pipeline_job.yml
│   ├── ml_training_job.yml
│   ├── ml_inference_job.yml
│   └── monitoring_job.yml
│
├── tests/                             # Unit & Integration Tests
│   ├── unit/                         # Unit tests
│   └── data_quality/                 # DQ tests
│
├── databricks.yml                     # Databricks Asset Bundle config
├── README.md                          # This file
└── END_TO_END_GUIDE.md               # Complete implementation guide
```

---

## 🚀 Quick Start

### Prerequisites

1. **Databricks Workspace** (Runtime 15.4 LTS or higher)
2. **Unity Catalog** enabled
3. **Databricks CLI** installed and configured
4. **Source Database** (PostgreSQL/Supabase) with sample data
5. **Compute Cluster** (Standard_D3_v2 or equivalent)

### Installation (5 minutes)

```bash
# 1. Clone the repository
git clone <repository-url>
cd CustomerSegmentation-Bundle

# 2. Configure secrets
databricks secrets create-scope supabase-creds
databricks secrets put-secret supabase-creds db-host --string-value "your-host"
databricks secrets put-secret supabase-creds db-user --string-value "your-user"
databricks secrets put-secret supabase-creds db-password --string-value "your-password"

# 3. Validate the bundle
databricks bundle validate --target dev

# 4. Deploy to Databricks workspace
databricks bundle deploy --target dev

# 5. Run platform setup
databricks bundle run platform_setup_job --target dev
```

### First Pipeline Run (30 minutes)

```bash
# Run the complete end-to-end pipeline
databricks bundle run e2e_orchestration_job --target dev

# Or run individual stages:
databricks bundle run ingestion_job --target dev
databricks bundle run silver_pipeline_job --target dev
databricks bundle run gold_pipeline_job --target dev
databricks bundle run ml_training_job --target dev
databricks bundle run ml_inference_job --target dev
```

---

## 📋 Schema Documentation

### Bronze Layer (Raw Data)

**15 tables across 5 domains:**

- **Customer Domain** (4 tables): Customers, addresses, loyalty accounts, preferences
- **Product Domain** (3 tables): Categories, brands, products
- **Store Domain** (1 table): Stores
- **Sales Domain** (3 tables): Orders, order items, payments
- **Marketing Domain** (3 tables): Campaigns, promotions, coupon redemptions
- **Reference Data** (1 table): Payment methods

📄 **See**: `schemas/01_raw_data_schema.sql`

### Silver Layer (Cleansed Data)

**15 validated entity tables:**

All Bronze tables cleansed with:
- Data quality validation flags
- Standardized formats
- Business rule checks
- Processing metadata

### Gold Layer (Feature Engineering & Segmentation)

**1 Feature Table + 3 Segmentation Tables + 4 Analytical Views:**

#### Feature Table:
- **customer_features**: 40+ engineered features including:
  - RFM metrics (recency, frequency, monetary)
  - Spending patterns (avg, min, max order values)
  - Loyalty metrics (tier, points, tenure)
  - Product affinity (top categories, brands, diversity)
  - Channel preferences (store types, online ratio)
  - Promotion behavior (usage ratio, discounts)
  - Engagement metrics (tenure, order frequency)

#### Segmentation Output Tables:
- **customer_segments**: Individual customer segment assignments
- **segment_centroids**: Average characteristics per segment
- **segment_preferences**: Dominant behaviors per segment

#### Analytical Views:
- **v_segment_insights**: Unified BI view (customers + features + segments)
- **v_segment_summary**: Aggregate segment metrics
- **v_customer_detail**: Individual customer 360 with segment context
- **v_segment_migration**: Track segment changes over time

📄 **See**: `schemas/02_intermediate_tables_schema.sql` and `schemas/03_output_tables_schema.sql`

---

## 🤖 Machine Learning Model

### K-Means Clustering

**Objective**: Group customers into 5-7 behaviorally distinct segments

**Features Used** (8 key features):
- tenure_days
- total_orders
- total_spend
- avg_order_value
- recency_days
- promo_use_ratio
- loyalty_points
- loyalty_tier_code

**Algorithm**: K-Means with StandardScaler normalization

**Model Selection**:
- Test k=3 to k=7 clusters
- Select optimal k based on silhouette score
- Minimum threshold: 0.25

**Output**:
- Segment ID (0-6)
- Segment label (VIP / High Value, Loyal Regulars, etc.)
- Cluster distance
- Confidence score
- Segment characteristics (size, avg LTV, churn risk)

**Performance**: Silhouette score typically 0.30-0.45 (acceptable for behavioral segmentation)

---

## 📊 Segment Definitions

Based on K-Means clustering and profiling heuristics:

### 1. VIP / High Value
- **Characteristics**: High spending, frequent orders, long tenure
- **Size**: ~10-15% of customers
- **Action**: Early access to products, VIP concierge service
- **Churn Risk**: Low

### 2. Loyal Regulars
- **Characteristics**: Consistent orders, moderate spending, high loyalty points
- **Size**: ~20-25% of customers
- **Action**: Loyalty rewards, exclusive perks
- **Churn Risk**: Low

### 3. Price Sensitive
- **Characteristics**: High promo usage, lower AOV, frequent browsing
- **Size**: ~25-30% of customers
- **Action**: Targeted discount codes, flash sales
- **Churn Risk**: Medium

### 4. At-Risk / Lapsing
- **Characteristics**: High recency (not ordered recently), declining frequency
- **Size**: ~15-20% of customers
- **Action**: Win-back campaigns, special offers
- **Churn Risk**: High

### 5. Occasional Shoppers
- **Characteristics**: Low frequency, sporadic purchases, medium spend
- **Size**: ~20-25% of customers
- **Action**: Re-engagement campaigns, category recommendations
- **Churn Risk**: Medium

### 6-7. New Customers & Inactive
- **New**: Recent signups, limited history
- **Inactive**: No recent activity, likely churned
- **Action**: Onboarding journeys (New), win-back or exclude (Inactive)

---

## 📈 Business Impact

### Expected Outcomes (Based on Industry Benchmarks)

| Metric | Improvement | Timeline |
|--------|-------------|----------|
| Campaign Conversion Rate | ↑ 30-50% | 2-3 months |
| Marketing ROI | ↑ 25-40% | 3-6 months |
| Customer Retention | ↑ 10-15% | 6-12 months |
| Average Order Value | ↑ 15-20% | 6-9 months |
| Email Click-Through Rate | ↑ 40-60% | 1-2 months |

### Use Cases

1. **Personalized Email Campaigns**
   - Send targeted emails based on segment characteristics
   - Improve open rates by 2-3x vs. generic campaigns
   - Reduce unsubscribe rates

2. **Dynamic Pricing & Promotions**
   - Offer discounts to Price Sensitive segments
   - Premium pricing for VIP segments
   - Optimize discount depth per segment

3. **Product Recommendations**
   - Recommend products popular in each segment
   - Cross-sell based on segment affinity
   - New product launches to appropriate segments

4. **Loyalty Program Optimization**
   - Identify at-risk loyalty members
   - Tailor rewards to segment preferences
   - Accelerate tier upgrades for high-potential customers

5. **Customer Lifecycle Management**
   - Track segment migration (e.g., Loyal → At-Risk)
   - Trigger interventions on negative transitions
   - Celebrate positive migrations (e.g., New → Loyal)

---

## 🛠️ Maintenance & Operations

### Monitoring

- **Data Quality**: Automated DQ checks on Bronze → Silver
- **Feature Drift**: Weekly feature distribution monitoring
- **Model Performance**: Silhouette score tracking after each training
- **Pipeline Health**: Execution logs and daily summaries

### Model Retraining

- **Frequency**: Monthly (or when silhouette score drops >10%)
- **Triggers**: 
  - Feature drift detected
  - Business logic changes
  - Seasonal pattern shifts
- **Process**: Automated via `ml_training_job`

### Support

- **Documentation**: `END_TO_END_GUIDE.md` for detailed implementation
- **Troubleshooting**: Check `operations.pipeline_execution_log`
- **Logs**: Review `operations.data_quality_report`

---

## 📚 Additional Resources

- **Complete Implementation Guide**: `END_TO_END_GUIDE.md`
- **Schema Documentation**: `schemas/` directory
- **API Documentation**: Contact data platform team
- **Training Materials**: Available in Databricks workspace

---

## 🤝 Contributing

This accelerator is maintained by the Data & AI team. For questions, enhancements, or issues:

1. Review the `END_TO_END_GUIDE.md` for detailed documentation
2. Check the `tests/` directory for examples
3. Contact: data-platform@company.com

---

## 📄 License

Internal use only. All rights reserved.

---

**Version**: 1.0  
**Last Updated**: 2026-07-29  
**Status**: Production Ready ✅
