"""
Bronze Layer — Raw Ingestion
=============================
Reads raw source files (CSV / JSON / Parquet) and lands them into the
Bronze zone of the Azure Data Lake Gen2 lakehouse without transformation.

In production on Databricks:
    df = spark.read.format("csv").option("header", True).load(
        "abfss://raw@<storage>.dfs.core.windows.net/transactions/")
    df.write.format("delta").mode("append").save(
        "abfss://bronze@<storage>.dfs.core.windows.net/transactions/")
"""

import os
import pandas as pd
import logging
from datetime import datetime

logger = logging.getLogger(__name__)

BRONZE_DIR = os.path.join(os.path.dirname(__file__), "..", "..", "data", "bronze")


def ingest(source_path: str, dataset_name: str = "transactions") -> pd.DataFrame:
    """
    Read raw source data and land it in the Bronze zone.

    Args:
        source_path : Path to raw CSV / JSON / Parquet file.
        dataset_name: Logical name for partitioning in the Data Lake.

    Returns:
        Raw DataFrame with ingestion metadata columns appended.
    """
    logger.info(f"[Bronze] Ingesting from: {source_path}")

    ext = os.path.splitext(source_path)[1].lower()
    if ext == ".csv":
        df = pd.read_csv(source_path, low_memory=False)
    elif ext == ".json":
        df = pd.read_json(source_path)
    elif ext in (".parquet", ".pq"):
        df = pd.read_parquet(source_path)
    else:
        raise ValueError(f"Unsupported file format: {ext}")

    # Append ingestion metadata (mirrors Databricks autoloader metadata)
    df["_ingest_timestamp"] = datetime.utcnow().isoformat()
    df["_source_file"]      = os.path.basename(source_path)
    df["_layer"]            = "bronze"

    # Persist to local Bronze zone (simulates Azure Data Lake Gen2 write)
    # Production: df.write.format("delta").mode("append").save("abfss://bronze@...")
    os.makedirs(BRONZE_DIR, exist_ok=True)
    out = os.path.join(BRONZE_DIR, f"{dataset_name}.csv")
    df.to_csv(out, index=False)

    logger.info(f"[Bronze] {len(df):,} records landed → {out}")
    return df
