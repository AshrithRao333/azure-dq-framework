"""
Completeness DQ Check
=====================
Measures the percentage of non-null values per column.
A completeness score of 100% means no missing values exist.

Databricks / PySpark equivalent:
    df.select([
        (count(col(c)) / count("*") * 100).alias(c)
        for c in df.columns
    ])
"""

import pandas as pd
from typing import Dict, List, Optional


def check_completeness(
    df: pd.DataFrame,
    columns: Optional[List[str]] = None,
    required_columns: Optional[List[str]] = None,
) -> Dict:
    """
    Calculate completeness score for each column.

    Args:
        df: Input DataFrame (Bronze layer record batch).
        columns: Columns to check. Defaults to all columns.
        required_columns: Columns that must be 100% complete.
                          Any null in these columns flags the record.

    Returns:
        dict with keys:
            scores       - {column: completeness_%} for each checked column
            overall      - weighted average completeness score
            failed_rows  - index list of rows with nulls in required columns
            details      - null counts per column
    """
    if columns is None:
        columns = df.columns.tolist()

    total = len(df)
    if total == 0:
        return {"scores": {}, "overall": 100.0, "failed_rows": [], "details": {}}

    scores  = {}
    details = {}

    for col in columns:
        null_count = int(df[col].isna().sum())
        score      = round(((total - null_count) / total) * 100, 2)
        scores[col]  = score
        details[col] = {"null_count": null_count, "total": total, "score": score}

    overall = round(sum(scores.values()) / len(scores), 2) if scores else 100.0

    # Flag rows missing any required column
    failed_rows = []
    if required_columns:
        req_cols_present = [c for c in required_columns if c in df.columns]
        mask = df[req_cols_present].isna().any(axis=1)
        failed_rows = df.index[mask].tolist()

    return {
        "scores":      scores,
        "overall":     overall,
        "failed_rows": failed_rows,
        "details":     details,
    }
