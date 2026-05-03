"""
Consistency DQ Check
====================
Validates cross-field and referential integrity rules.
Ensures that combinations of column values make logical sense.

Examples:
  - FAILED transactions should not have a merchant_name
  - DEBIT amounts must be positive
  - Pending transactions should not have a completion timestamp

Databricks / PySpark equivalent:
    df.withColumn("consistent",
        when((col("status") == "FAILED") & col("merchant_name").isNotNull(), False)
        .otherwise(True)
    )
"""

import pandas as pd
from typing import Dict, List


def check_consistency(df: pd.DataFrame, consistency_rules: List[Dict]) -> Dict:
    """
    Evaluate cross-field consistency rules defined in dq_rules.json.

    Each rule is a dict with:
        rule        : rule name identifier
        description : human-readable description
        condition   : pandas query string for the rows to check
        check       : pandas query string that must be True for valid rows

    Args:
        df: Input DataFrame.
        consistency_rules: List of rule dicts from dq_rules.json.

    Returns:
        dict with keys:
            scores      - { rule_name: consistency_% }
            overall     - average consistency score
            failed_rows - index list of rows violating any rule
            violations  - { rule_name: { count, description } }
    """
    total      = len(df)
    scores     = {}
    violations = {}
    all_failed = set()

    if total == 0 or not consistency_rules:
        return {"scores": {}, "overall": 100.0, "failed_rows": [], "violations": {}}

    for rule in consistency_rules:
        rule_name   = rule.get("rule", "unnamed_rule")
        description = rule.get("description", "")
        condition   = rule.get("condition", "")
        check       = rule.get("check", "")

        try:
            # Rows that are in scope for this rule
            if condition:
                in_scope = df.query(condition, engine="python")
            else:
                in_scope = df

            if len(in_scope) == 0:
                scores[rule_name] = 100.0
                violations[rule_name] = {"count": 0, "description": description}
                continue

            # Within those rows, how many violate the check?
            passing   = in_scope.query(check, engine="python")
            fail_count = len(in_scope) - len(passing)

            # Score is relative to the full dataset
            score = round(((total - fail_count) / total) * 100, 2)
            scores[rule_name] = score
            violations[rule_name] = {"count": fail_count, "description": description}

            # Collect failing row indices
            failing_idx = in_scope.index.difference(passing.index)
            all_failed.update(failing_idx.tolist())

        except Exception as e:
            # Rule evaluation error — log and skip without crashing
            scores[rule_name]     = None
            violations[rule_name] = {"count": -1, "description": f"Rule error: {e}"}

    valid_scores = [s for s in scores.values() if s is not None]
    overall      = round(sum(valid_scores) / len(valid_scores), 2) if valid_scores else 100.0

    return {
        "scores":      scores,
        "overall":     overall,
        "failed_rows": list(all_failed),
        "violations":  violations,
    }
