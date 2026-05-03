"""
Accuracy DQ Check
=================
Validates that column values conform to defined business rules:
  - Numeric range  : value must be within [min, max]
  - Allowed values : value must be in a defined set
  - Regex pattern  : value must match a regular expression

Databricks / PySpark equivalent:
    df.withColumn("amount_valid", col("amount").between(0.01, 1_000_000))
      .withColumn("type_valid",   col("transaction_type").isin(allowed_types))
"""

import re
import pandas as pd
from typing import Dict, List, Optional


def check_accuracy(df: pd.DataFrame, column_rules: Dict) -> Dict:
    """
    Validate column values against configured accuracy rules.

    Args:
        df: Input DataFrame.
        column_rules: Dict from dq_rules.json "columns" section.
                      Each key is a column name; value is a dict of rules:
                        { "min": 0.01, "max": 1000000, "allowed_values": [...] }

    Returns:
        dict with keys:
            scores      - {column: accuracy_%} for each validated column
            overall     - average accuracy score across all checked columns
            failed_rows - index list of rows failing any accuracy rule
            violations  - { column: { rule: count } } breakdown
    """
    all_failed = set()
    scores     = {}
    violations = {}
    total      = len(df)

    if total == 0:
        return {"scores": {}, "overall": 100.0, "failed_rows": [], "violations": {}}

    for col, rules in column_rules.items():
        if col not in df.columns:
            continue

        col_failed  = pd.Series([False] * total, index=df.index)
        col_violations: Dict[str, int] = {}
        series = df[col].dropna()

        # Numeric range check
        if "min" in rules and pd.api.types.is_numeric_dtype(df[col]):
            mask = df[col].notna() & (df[col] < rules["min"])
            col_failed |= mask
            col_violations["below_min"] = int(mask.sum())

        if "max" in rules and pd.api.types.is_numeric_dtype(df[col]):
            mask = df[col].notna() & (df[col] > rules["max"])
            col_failed |= mask
            col_violations["above_max"] = int(mask.sum())

        # Allowed values check
        if "allowed_values" in rules:
            allowed = set(rules["allowed_values"])
            mask = df[col].notna() & (~df[col].isin(allowed))
            col_failed |= mask
            col_violations["invalid_value"] = int(mask.sum())

        # Regex pattern check
        if "pattern" in rules:
            pattern = re.compile(rules["pattern"])
            mask = df[col].notna() & (~df[col].astype(str).str.match(pattern))
            col_failed |= mask
            col_violations["pattern_mismatch"] = int(mask.sum())

        fail_count = int(col_failed.sum())
        scores[col]     = round(((total - fail_count) / total) * 100, 2)
        violations[col] = col_violations
        all_failed.update(df.index[col_failed].tolist())

    overall = round(sum(scores.values()) / len(scores), 2) if scores else 100.0

    return {
        "scores":      scores,
        "overall":     overall,
        "failed_rows": list(all_failed),
        "violations":  violations,
    }
