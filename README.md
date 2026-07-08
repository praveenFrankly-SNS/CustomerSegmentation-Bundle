# Customer Segmentation Solution Accelerator

This Solution Accelerator demonstrates how to build an end-to-end Customer Segmentation pipeline on Databricks. It ingests data from a PostgreSQL operational source system, cleans and conforms it via a Medallion architecture (Bronze → Silver), compiles a reusable customer feature view (Gold), and trains an unsupervised K-Means model to cluster customers.

---

## Repository Structure

```text
Customer Segmentation/
├── README.md                  # This file (Project instructions and setup)
├── 01_jdbc_ingest.py          # Databricks Spark JDBC Ingestion script (PostgreSQL -> Bronze Delta)
├── 02_bronze_to_silver.py     # Data cleaning and schema conformity (Bronze Delta -> Silver Delta)
├── 03_silver_to_gold_features.py # Customer feature aggregation (Silver Delta -> Gold Features)
├── 04_kmeans_clustering.py    # Unsupervised K-Means clustering model training and MLflow tracking
└── 05_segment_profiling.py    # SQL View generation and centroid aggregation for segment profiling
```

---

## Notebook Execution Sequence

### 1. Ingest Raw Operational Data (`01_jdbc_ingest.py`)
- Reads the required 9 tables from PostgreSQL via JDBC:
  - `customers.customers`, `customers.customer_addresses`, `customers.loyalty_program`
  - `products.products`, `products.product_categories`
  - `orders.orders`, `orders.order_items`
  - `ref.stores`
  - `marketing.promotions`
- Writes them to raw Delta Bronze tables: `catalog.bronze.table_name`.

### 2. Clean and Conform (`02_bronze_to_silver.py`)
- Resolves duplicate records, standardizes datatypes, normalizes text (e.g. email lowercase, normalized phone strings), and enforces checks.
- Writes conformed data to Silver Delta tables: `catalog.silver.table_name`.

### 3. Aggregate Features (`03_silver_to_gold_features.py`)
- Combines transactional, demographic, and program usage metrics into a **Reusable Feature View**: `catalog.gold.customer_features`.
- Computes Recency, Frequency, Monetary (RFM) stats, promo application rates, preferred shopping channels, and loyalty tiers.

### 4. Train Clustering Model (`04_kmeans_clustering.py`)
- Normalizes customer features using Spark ML `StandardScaler`.
- Performs Silhouette Score elbow optimization to select the best cluster count ($K$).
- Fits PySpark K-Means model and writes cluster label assignments to `catalog.gold.customer_segments`.
- Tracks hyperparameters, metrics, and models in MLflow.

### 5. Profile Segments (`05_segment_profiling.py`)
- Aggregates average metrics per cluster to build profile definitions (e.g., VIP, Price Sensitive, Churn Risk).
- Creates conformed SQL views to feed downstream business intelligence and dashboards.

---

## Databricks Cluster Configuration

To run these notebooks, ensure your Databricks cluster has:
1. **JDBC Driver**: Ensure the PostgreSQL JDBC driver (`postgresql-42.x.x.jar`) is installed on the cluster libraries or standard runtime path.
2. **Secrets / Parameters**: Store your database connection details in a Databricks secret scope:
   ```bash
   databricks secrets create-scope retail-db-scope
   databricks secrets put-secret retail-db-scope db-password --string-value "your_password"
   ```
   Modify connection details in `01_jdbc_ingest.py` as appropriate.
