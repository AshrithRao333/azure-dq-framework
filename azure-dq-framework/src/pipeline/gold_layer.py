"""
Gold Layer — Aggregation & Business-Ready Data
================================================
Aggregates validated Silver records into business-ready summaries
suitable for Azure Synapse Analytics (Data Warehouse) and reporting.

In production on Databricks:
    silver_df = spark.read.format("delta").load("abfss://silver@...")
    gold_df   = silver_df.groupBy("transaction_type", "currency") \
                          .agg(count("*").alias("txn_count"),
                               sum("amount").alias("total_amount"))
    gold_df.write.format("delta").mode("overwrite") \
           .save("abfss://gold@<synapse-storage>.dfs.core.windows.net/agg_transactions/")
"""

import os
import logging
import pandas as pd

logger = logging.getLogger(__name__)
GOLD_DIR = os.path.join(os.path.dirname(__file__), "..", "..", "data", "gold")


def aggregate(silver_df: pd.DataFrame) -> dict:
    """
    Build Gold layer aggregates from Silver validated data.

    Args:
        silver_df: Clean Silver layer DataFrame.

    Returns:
        dict of named aggregated DataFrames (mirrors Synapse tables).
    """
    os.makedirs(GOLD_DIR, exist_ok=True)
    gold = {}

    # ── Aggregate 1: Transaction summary by type and currency ──
    txn_summary = (
        silver_df.groupby(["transaction_type", "currency"], dropna=False)
        .agg(
            txn_count   =("transaction_id", "count"),
            total_amount=("amount",          "sum"),
            avg_amount  =("amount",          "mean"),
        )
        .round(2)
        .reset_index()
    )
    txn_summary["_layer"] = "gold"
    gold["txn_summary"] = txn_summary
    txn_summary.to_csv(os.path.join(GOLD_DIR, "txn_summary.csv"), index=False)

    # ── Aggregate 2: Status distribution ──
    status_dist = (
        silver_df.groupby("status", dropna=False)
        .agg(count=("transaction_id", "count"))
        .assign(pct=lambda x: (x["count"] / x["count"].sum() * 100).round(2))
        .reset_index()
    )
    gold["status_distribution"] = status_dist
    status_dist.to_csv(os.path.join(GOLD_DIR, "status_distribution.csv"), index=False)

    logger.info(f"[Gold] Built {len(gold)} aggregates → {GOLD_DIR}")
    return gold
