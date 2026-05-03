"""
Silver Layer — DQ Validation & Cleansing
=========================================
Applies the DQ Engine to Bronze records.
Passes clean records to Silver; quarantines failed records.

In production on Databricks:
    bronze_df = spark.read.format("delta").load("abfss://bronze@...")
    silver_df, quarantine_df = validate(bronze_df.toPandas())
    silver_df_spark = spark.createDataFrame(silver_df)
    silver_df_spark.write.format("delta").mode("overwrite").save("abfss://silver@...")
"""

import os
import logging
import pandas as pd
from typing import Tuple, Dict

from ..dq_checks.dq_engine import DQEngine

logger = logging.getLogger(__name__)

SILVER_DIR     = os.path.join(os.path.dirname(__file__), "..", "..", "data", "silver")
QUARANTINE_DIR = os.path.join(os.path.dirname(__file__), "..", "..", "data", "quarantine")


def validate(df: pd.DataFrame) -> Tuple[pd.DataFrame, pd.DataFrame, Dict]:
    """
    Run the DQ Engine and split records into Silver (passed) and Quarantine (failed).

    Args:
        df: Bronze layer DataFrame.

    Returns:
        Tuple of (silver_df, quarantine_df, dq_report)
    """
    engine = DQEngine()
    report = engine.run(df)

    failed_idx  = set(report["failed_rows"])
    silver_df   = df[~df.index.isin(failed_idx)].copy()
    quarantine  = df[df.index.isin(failed_idx)].copy()

    silver_df["_layer"]      = "silver"
    silver_df["_dq_score"]   = report["overall_score"]
    quarantine["_layer"]     = "quarantine"
    quarantine["_dq_score"]  = report["overall_score"]

    # Persist layers
    os.makedirs(SILVER_DIR,     exist_ok=True)
    os.makedirs(QUARANTINE_DIR, exist_ok=True)
    silver_df.to_csv(os.path.join(SILVER_DIR,     "transactions.csv"), index=False)
    quarantine.to_csv(os.path.join(QUARANTINE_DIR, "transactions.csv"), index=False)

    logger.info(f"[Silver] Passed: {len(silver_df):,} | Quarantined: {len(quarantine):,}")
    return silver_df, quarantine, report
