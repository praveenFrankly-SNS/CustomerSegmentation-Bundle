# =====================================================================
# Customer Segmentation — Ingestion: Database Helper
# =====================================================================
# Handles PostgreSQL operational database connection credentials, JDBC URLs,
# and parallel table loading with Spark partition parameters.
# =====================================================================

import os
from typing import Tuple, Dict
from pyspark.sql import SparkSession, DataFrame

def resolve_db_credentials(secret_scope: str, dbutils = None) -> Tuple[str, str, str, str, str]:
    """
    Attempts to retrieve connection credentials from Databricks Secrets,
    falling back to local environment variables and defaults for testing.
    """
    try:
        # Check if running in Databricks context with valid dbutils
        if dbutils is not None:
            db_host = dbutils.secrets.get(scope=secret_scope, key="db-host")
            db_port = dbutils.secrets.get(scope=secret_scope, key="db-port")
            db_name = dbutils.secrets.get(scope=secret_scope, key="db-name")
            db_user = dbutils.secrets.get(scope=secret_scope, key="db-user")
            db_pass = dbutils.secrets.get(scope=secret_scope, key="db-password")
            return db_host, db_port, db_name, db_user, db_pass
    except Exception as e:
        # Silent exception, fallback to local variables
        pass

    # Local fallback
    db_host = os.getenv("DB_HOST", "localhost")
    db_port = os.getenv("DB_PORT", "5432")
    db_name = os.getenv("DB_NAME", "postgres")
    db_user = os.getenv("DB_USER", "postgres")
    db_pass = os.getenv("DB_PASSWORD", "praveenfrankly")
    
    return db_host, db_port, db_name, db_user, db_pass


def read_jdbc_table(spark: SparkSession, secret_scope: str, source_table: str, 
                    num_partitions: int = 4, dbutils = None) -> DataFrame:
    """
    Reads a table from PostgreSQL operational database using parallel JDBC.
    """
    db_host, db_port, db_name, db_user, db_pass = resolve_db_credentials(secret_scope, dbutils)
    
    jdbc_url = f"jdbc:postgresql://{db_host}:{db_port}/{db_name}"
    connection_properties = {
        "user": db_user,
        "password": db_pass,
        "driver": "org.postgresql.Driver",
        "numPartitions": str(num_partitions)
    }
    
    return spark.read.jdbc(
        url=jdbc_url,
        table=source_table,
        properties=connection_properties
    )
