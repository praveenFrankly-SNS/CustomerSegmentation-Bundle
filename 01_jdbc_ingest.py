# Databricks notebook source
# MAGIC %md
# MAGIC # JDBC Ingestion Pipeline
# MAGIC **Responsibility**: Connects to the PostgreSQL source database and loads raw tables into the Bronze Delta layer.

# %%
import os
from pyspark.sql import SparkSession

# Initialize Spark session if not running inside Databricks
spark = SparkSession.builder.getOrCreate()

# %%
# MAGIC %md
# MAGIC ### Connection Parameters Configuration
# MAGIC Reading parameters with a fallback to local/Docker settings when run outside Databricks.

# %%
try:
    # Try fetching from Databricks Secrets
    db_host = dbutils.secrets.get(scope="retail-db-scope", key="db-host")
    db_port = dbutils.secrets.get(scope="retail-db-scope", key="db-port")
    db_name = dbutils.secrets.get(scope="retail-db-scope", key="db-name")
    db_user = dbutils.secrets.get(scope="retail-db-scope", key="db-user")
    db_pass = dbutils.secrets.get(scope="retail-db-scope", key="db-password")
except Exception:
    # Fallback to env vars or local defaults
    db_host = os.getenv("DB_HOST", "localhost")
    db_port = os.getenv("DB_PORT", "5432")
    db_name = os.getenv("DB_NAME", "postgres")
    db_user = os.getenv("DB_USER", "postgres")
    db_pass = os.getenv("DB_PASSWORD", "praveenfrankly")

# Target Catalog/Schema
target_catalog = "retail_dev"
target_schema = "bronze"

print(f"Connecting to database {db_name} at {db_host}:{db_port} as user {db_user}...")

# %%
# JDBC connection string
jdbc_url = f"jdbc:postgresql://{db_host}:{db_port}/{db_name}"
connection_properties = {
    "user": db_user,
    "password": db_pass,
    "driver": "org.postgresql.Driver"
}

# Create target schema if not exists
spark.sql(f"CREATE DATABASE IF NOT EXISTS {target_catalog}")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {target_catalog}.{target_schema}")

# %%
# MAGIC %md
# MAGIC ### Tables Ingestion List
# MAGIC Defining only the tables required for the Customer Segmentation V1 accelerator.

# %%
# Mapping source tables (schema.tablename) to target Delta table names
tables_to_ingest = {
    # Customers Domain
    "customers.customers": "customers",
    "customers.customer_addresses": "customer_addresses",
    "customers.loyalty_program": "loyalty_program",
    
    # Products Catalog
    "products.products": "products",
    "products.product_categories": "product_categories",
    
    # Orders & Transactions
    "orders.orders": "orders",
    "orders.order_items": "order_items",
    
    # Store Locations & Lookup
    "ref.stores": "ref_stores",
    
    # Marketing
    "marketing.promotions": "promotions"
}

# %%
# Ingest each table sequentially
for src_table, tgt_table in tables_to_ingest.items():
    print(f"Ingesting {src_table} -> {target_catalog}.{target_schema}.{tgt_table}...")
    try:
        # Read from PostgreSQL via JDBC
        df = spark.read.jdbc(url=jdbc_url, table=src_table, properties=connection_properties)
        
        # Write to Delta Bronze Table
        df.write \
          .format("delta") \
          .mode("overwrite") \
          .saveAsTable(f"{target_catalog}.{target_schema}.{tgt_table}")
          
        row_count = spark.table(f"{target_catalog}.{target_schema}.{tgt_table}").count()
        print(f"  ✓ Ingested successfully. Volume: {row_count:,} rows.")
    except Exception as e:
        print(f"  ❌ Failed to ingest table {src_table}: {e}")
        raise e

# %%
print("JDBC Ingestion Pipeline complete!")
