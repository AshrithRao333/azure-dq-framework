"""
Timeliness DQ Check
===================
Measures data freshness — the percentage of records whose timestamp
falls within an acceptable age window.

Databricks / PySpark equivalent:
    df.withColumn("age_hours",
        (unix_timestamp(current_timestamp()) - unix_timestamp(col("transaction_date"))) / 3600
    ).withColumn("is_timely", col("age_hours") <= max_age_hours)
"""

import pandas as pd
from datetime import datetime, timezone
from typing import Dict, List, Optional


def check_timeliness(
    df: pd.DataFrame,
    timestamp_columns: List[str],
    max_age_hours: float = 48.0,
    reference_time: Optional[datetime] = None,
) -> Dict:
    """
    Check whether timestamp columns contain sufficiently fresh data.

    Args:
        df: Input DataFrame.
        timestamp_columns: Columns containing datetime values to check.
        max_age_hours: Maximum acceptable age in hours (default 48h).
        reference_time: Point-in-time to measure freshness against.
                        Defaults to UTC now.

    Returns:
        dict with keys:
            scores      - { column: timeliness_% }
            overall     - average timeliness score
            failed_rows - index list of stale records
            details     - age stats per column
    """
    if reference_time is None:
        reference_time = datetime.utcnow()

    total      = len(df)
    scores     = {}
    details    = {}
    all_failed = set()

    if total == 0:
        return {"scores": {}, "overall": 100.0, "failed_rows": [], "details": {}}

    for col in timestamp_columns:
        if col not in df.columns:
            continue

        ts = pd.to_datetime(df[col], errors="coerce")
        # Strip timezone if present for consistent comparison
        if ts.dt.tz is not None:
            ts = ts.dt.tz_localize(None)

        age_hours = (reference_time - ts).dt.total_seconds() / 3600
        stale_mask = ts.isna() | (age_hours > max_age_hours)
        stale_count = int(stale_mask.sum())

        score = round(((total - stale_count) / total) * 100, 2)
        scores[col] = score
        details[col] = {
            "stale_count":    stale_count,
            "max_age_hours":  max_age_hours,
            "avg_age_hours":  round(age_hours.mean(), 1) if not age_hours.isna().all() else None,
            "score":          score,
        }
        all_failed.update(df.index[stale_mask].tolist())

    overall = round(sum(scores.values()) / len(scores), 2) if scores else 100.0

    return {
        "scores":      scores,
        "overall":     overall,
        "failed_rows": list(all_failed),
        "details":     details,
    }
