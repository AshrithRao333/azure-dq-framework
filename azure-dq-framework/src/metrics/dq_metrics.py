"""
DQ Metrics Store
=================
Stores DQ scores across pipeline runs and streaming batches.
Provides aggregated views for the DQ Metrics Dashboard (Notebook 03).

In production, metrics are written to Azure Cosmos DB (Data Hub)
for low-latency retrieval by Power BI and leadership dashboards.

Cosmos DB write example (Databricks):
    cosmos_cfg = {
        "spark.cosmos.accountEndpoint": os.getenv("COSMOS_ENDPOINT"),
        "spark.cosmos.accountKey":      os.getenv("COSMOS_KEY"),
        "spark.cosmos.database":        "dq_metrics",
        "spark.cosmos.container":       "scores",
    }
    spark.createDataFrame([report_summary]) \
         .write.format("cosmos.oltp").options(**cosmos_cfg).mode("append").save()
"""

from datetime import datetime
from typing import Dict, List, Optional
import pandas as pd


class DQMetricsStore:
    """
    In-memory DQ metrics store for local and notebook execution.
    Mirrors the schema written to Azure Cosmos DB in production.
    """

    def __init__(self):
        self._records: List[Dict] = []

    def record(self, report: Dict) -> None:
        """Append a DQ Engine report's scores to the metrics store."""
        self._records.append({
            "run_timestamp":  report.get("run_timestamp", datetime.utcnow().isoformat()),
            "dataset":        report.get("dataset", "unknown"),
            "total_records":  report.get("total_records", 0),
            "passed_records": report.get("passed_records", 0),
            "failed_records": report.get("failed_records", 0),
            "overall_score":  report.get("overall_score", 0),
            **{f"{dim}_score": score
               for dim, score in report.get("dimension_scores", {}).items()},
            "alert_count":    len(report.get("alerts", [])),
        })

    def to_dataframe(self) -> pd.DataFrame:
        """Return all recorded metrics as a DataFrame."""
        return pd.DataFrame(self._records)

    def latest(self) -> Optional[Dict]:
        """Return the most recent recorded report."""
        return self._records[-1] if self._records else None

    def print_summary(self) -> None:
        """Print a summary of all recorded metrics."""
        if not self._records:
            print("  No metrics recorded.")
            return

        df = self.to_dataframe()
        dims = ["completeness", "accuracy", "consistency", "uniqueness", "timeliness"]
        print(f"  Total batches processed : {len(df)}")
        print(f"  Total events processed  : {df['total_records'].sum():,}")
        print(f"\n  Average DQ Scores Across All Batches:")
        for dim in dims:
            col = f"{dim}_score"
            if col in df.columns:
                print(f"    {dim.capitalize():<14}: {df[col].mean():.1f}%")
        print(f"    {'Overall':<14}: {df['overall_score'].mean():.1f}%")
        total_alerts = df["alert_count"].sum()
        print(f"\n  Total alerts triggered  : {int(total_alerts)}")
