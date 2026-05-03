"""
Uniqueness DQ Check
===================
Detects duplicate records based on key columns.
A uniqueness score of 100% means every key value appears exactly once.

Databricks / PySpark equivalent:
    df.groupBy("transaction_id").count().filter(col("count") > 1)
"""

import pandas as pd
from typing import Dict, List


def check_uniqueness(df: pd.DataFrame, key_columns: List[str]) -> Dict:
    """
    Calculate uniqueness score based on duplicate detection.

    Args:
        df: Input DataFrame.
        key_columns: List of column(s) that should be unique per record.

    Returns:
        dict with keys:
            scores       - { "composite_key": uniqueness_% }
            overall      - uniqueness score (same as composite score)
            failed_rows  - index list of duplicate rows
            duplicate_keys - list of duplicate key values found
    """
    total = len(df)
    if total == 0:
        return {"scores": {}, "overall": 100.0, "failed_rows": [], "duplicate_keys": []}

    key_cols_present = [c for c in key_columns if c in df.columns]
    if not key_cols_present:
        return {"scores": {}, "overall": 100.0, "failed_rows": [], "duplicate_keys": []}

    dup_mask       = df.duplicated(subset=key_cols_present, keep=False)
    dup_count      = int(dup_mask.sum())
    score          = round(((total - dup_count) / total) * 100, 2)
    key_label      = "+".join(key_cols_present)

    # Collect the actual duplicate key values for reporting
    dup_keys = (
        df.loc[dup_mask, key_cols_present]
        .drop_duplicates()
        .apply(lambda r: " | ".join(r.astype(str)), axis=1)
        .tolist()
    )

    return {
        "scores":        {key_label: score},
        "overall":       score,
        "failed_rows":   df.index[dup_mask].tolist(),
        "duplicate_keys": dup_keys[:50],  # cap at 50 for reporting
    }
