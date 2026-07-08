# Customer Segmentation Solution Accelerator

> **Databricks Asset Bundle (DAB)** — Production-grade, modular, config-driven Customer Segmentation pipeline following Medallion Architecture (Bronze → Silver → Gold), with full data quality validation, MLflow model tracking, operational monitoring, and PyTest testing.

---

## Business Overview

### Use Case
This accelerator enables **Promotions Management, Marketing, and CRM teams** to divide their customer base into behaviorally distinct groups using unsupervised machine learning. By computing **RFM (Recency, Frequency, Monetary)** metrics alongside loyalty status and channel preferences, the pipeline assigns every customer to a meaningful segment — such as _VIP / High Value_, _Price Sensitive_, or _At-Risk / Lapsing_ — enabling highly targeted marketing campaigns.

### Key Stakeholders
| Stakeholder | Value Delivered |
|:---|:---|
| **Marketing Managers** | Personalize email/SMS campaigns per segment (e.g., discount coupons for Price Sensitive, early access for VIPs) |
| **Product Managers** | Understand product category affinity by segment to optimize catalog layout and inventory |
| **Loyalty Program Team** | Identify at-risk customers for proactive retention interventions |
| **BI & Analytics Teams** | Query Gold SQL views (`v_segment_insights`) directly from Databricks SQL or Power BI |
| **Data Engineering** | Monitor pipeline health, feature drift, and model quality via operations tables |

---

## Repository Structure

```text
CustomerSegmentation-Bundle/
├── databricks.yml                         ← DAB root manifest (dev / staging / prod)
├── .gitignore
├── README.md
│
├── config/
│   ├── pipeline.yml                       ← Centralized pipeline configuration
│   ├── models.yml                         ← Clustering hyperparameters & segment labels
│   ├── dev.yml / staging.yml / prod.yml   ← Per-environment catalog overrides
│
├── resources/jobs/
│   ├── e2e_orchestration_job.yml          ← Full end-to-end DAG
│   ├── platform_setup_job.yml
│   ├── ingestion_job.yml
│   ├── silver_pipeline_job.yml
│   ├── gold_pipeline_job.yml
│   ├── ml_training_job.yml
│   ├── ml_inference_job.yml
│   └── monitoring_job.yml
│
├── src/
│   ├── ingestion/
│   │   ├── setup_platform.py              ← UC schema + ops table creation
│   │   └── jdbc_ingest.py                 ← Parallel JDBC Bronze ingestion
│   ├── pipelines/
│   │   ├── silver/silver_pipeline.py      ← Conformation + DQ + business rules
│   │   │   └── validation/
│   │   │       ├── quality_rules.py       ← Per-entity null/range/format checks
│   │   │       └── business_rules.py      ← Referential integrity checks
│   │   ├── gold/gold_feature_pipeline.py  ← RFM + loyalty + channel features
│   │   └── ml/
│   │       ├── ml_pipeline.py             ← K-Means training orchestrator
│   │       ├── segmentation/customer_segmentation.py  ← Importable model class
│   │       └── batch/batch_inference.py   ← Profiling + Gold SQL views
│   ├── operations/
│   │   ├── pipeline_monitor.py            ← SLA & failure auditing
│   │   ├── feature_monitor.py             ← Feature drift detection
│   │   └── model_monitor.py               ← Silhouette score regression detection
│   └── shared/
│       ├── logger/pipeline_logger.py      ← Structured JSON logger
│       └── utils/config_loader.py         ← YAML config reader + env merging
│
├── tests/
│   ├── conftest.py                        ← PySpark fixtures
│   ├── unit/
│   │   ├── test_silver_quality_rules.py
│   │   └── test_gold_feature_pipeline.py
│   └── data_quality/
│       └── test_dq_validation.py
│
└── analytics/views/
    └── v_segment_insights.sql             ← Declarative view for dashboards
```

---

## Architecture

### Current (Before) — Flat Notebooks
```
PostgreSQL → 01_jdbc_ingest.py → 02_bronze_to_silver.py
           → 03_silver_to_gold_features.py → 04_kmeans_clustering.py
           → 05_segment_profiling.py
```

### Improved (After) — Databricks Asset Bundle DAG
```
PostgreSQL DB
    │
    ▼
platform_setup → UC schemas + ops tables
    │
bronze_ingestion → Parallel JDBC → Bronze Delta (9 tables)
    │
silver_pipeline → DQ checks + business rules → Silver Delta + rejected_records
    │
gold_feature_pipeline → RFM + Loyalty + Channel → Gold customer_features
    │
ml_training → K-Means k=3..7 | Silhouette guardrail → MLflow Model Registry
    │
ml_batch_inference → Centroids + Preferences → Gold SQL Views
    │
feature_drift_monitor → Drift log + Alerts
    │
pipeline_monitoring → Daily summary + SLA audit
```

---

## Improvements Over Original Version

| Category | Before | After |
|:---|:---:|:---:|
| Bundle / CI/CD ready | ❌ | ✅ `databricks.yml` with dev/staging/prod |
| Config-driven | ❌ | ✅ `config/pipeline.yml` + env overrides |
| Secrets (secure) | ⚠️ plaintext fallback | ✅ Secrets-only, explicit error on missing |
| Data quality checks | ❌ | ✅ Per-entity null/range/format rules |
| Referential integrity | ❌ | ✅ Orders→Customers, Items→Orders checks |
| Rejected records quarantine | ❌ | ✅ `operations.rejected_records` table |
| Structured logging | ❌ | ✅ JSON-formatted `PipelineLogger` |
| Operational monitoring | ❌ | ✅ Pipeline, feature drift, model monitors |
| Retry policy | ❌ | ✅ `max_retries: 2` on all job YMLs |
| ML silhouette guardrail | ❌ | ✅ Min threshold check before registration |
| Model registry | ❌ | ✅ Unity Catalog MLflow Model Registry |
| Segment labels configurable | ❌ | ✅ `config/models.yml` label mapping |
| Lineage columns on Gold | ❌ | ✅ `pipeline_run_id`, `feature_generation_time` |
| Reusable model class | ❌ | ✅ `CustomerSegmentationModel` importable |
| Unit tests | ❌ | ✅ 12 PyTest tests across 3 modules |

---

## Setup Instructions

### Prerequisites
- Databricks CLI installed and authenticated (`databricks configure`)
- PostgreSQL JDBC driver (`postgresql-42.x.x.jar`) installed on your cluster
- Databricks secret scope configured with all DB credentials

### 1. Configure Secrets
```bash
databricks secrets create-scope retail-db-scope
databricks secrets put-secret retail-db-scope db-host     --string-value "your-db-host"
databricks secrets put-secret retail-db-scope db-port     --string-value "5432"
databricks secrets put-secret retail-db-scope db-name     --string-value "postgres"
databricks secrets put-secret retail-db-scope db-user     --string-value "your-user"
databricks secrets put-secret retail-db-scope db-password --string-value "your-password"
```

### 2. Configure Environment
Edit `config/pipeline.yml` to set `catalog` name and `secret_scope` if different from defaults. Environment-specific values go in `config/dev.yml`, `config/staging.yml`, or `config/prod.yml`.

### 3. Validate & Deploy
```bash
# Validate bundle resources
databricks bundle validate --target dev

# Deploy to dev workspace
databricks bundle deploy --target dev

# Run the full end-to-end pipeline
databricks bundle run e2e_orchestration_job --target dev
```

### 4. Run Individual Stages
```bash
databricks bundle run platform_setup_job  --target dev
databricks bundle run ingestion_job       --target dev
databricks bundle run silver_pipeline_job --target dev
databricks bundle run gold_pipeline_job   --target dev
databricks bundle run ml_training_job     --target dev
databricks bundle run ml_inference_job    --target dev
databricks bundle run monitoring_job      --target dev
```

---

## Running Tests Locally
```bash
# Install test dependencies
pip install pyspark pytest pyyaml

# Run all tests
pytest tests/ -v

# Run only unit tests
pytest tests/unit/ -v

# Run DQ integration tests
pytest tests/data_quality/ -v
```

---

## Output Tables & Views

| Asset | Description |
|:---|:---|
| `{catalog}.bronze.*` | Raw ingested tables from PostgreSQL |
| `{catalog}.silver.*` | Cleaned, DQ-validated tables |
| `{catalog}.gold.customer_features` | Versioned RFM + loyalty + channel features |
| `{catalog}.gold.customer_segments` | K-Means cluster assignments per customer |
| `{catalog}.gold.segment_centroids` | Average metrics per cluster |
| `{catalog}.gold.segment_preferences` | Dominant category + store type per cluster |
| `{catalog}.gold.v_segment_insights` | **Unified BI-ready SQL view** |
| `{catalog}.operations.pipeline_execution_log` | Per-task execution audit log |
| `{catalog}.operations.rejected_records` | DQ quarantine table |
| `{catalog}.operations.feature_metrics` | Feature build timing & counts |
| `{catalog}.operations.feature_drift_log` | Feature mean drift history |
| `{catalog}.operations.daily_monitoring_summary` | Daily pipeline health summary |

---

## Future Enhancements

- **Real-Time Streaming Segments**: Spark Structured Streaming to update segments near-real-time as purchases arrive
- **LLM Segment Narrative Generation**: Pass centroid profiles to a Foundation Model to generate natural-language descriptions
- **Auto-Retraining Trigger**: Schedule retraining automatically when feature drift exceeds threshold
- **Delta Live Tables Migration**: Move medallion writes to DLT for native data quality expectations and automatic lineage
- **CLV & Churn Integration**: Import `CustomerSegmentationModel` as a shared component in CLV and Churn accelerators
