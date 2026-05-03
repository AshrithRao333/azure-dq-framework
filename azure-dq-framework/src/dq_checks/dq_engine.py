"""
DQ Engine — Main Orchestrator
==============================
Runs all five DQ dimension checks against a DataFrame,
computes weighted overall DQ scores, and returns a structured report.

This is the core module of the Azure Enterprise Data Quality Framework.
On Databricks, this would be invoked as a Databricks Workflow job step,
reading from Azure Data Lake Gen2 (Bronze layer) and writing DQ scores
to Azure Cosmos DB (Data Hub) after validation.

Databricks usage:
    # In a Databricks notebook cell:
    df = spark.read.format("delta").load("abfss://bronze@<storage>.dfs.core.windows.net/transactions/")
    pandas_df = df.toPandas()
    report = DQEngine(config).run(pandas_df)
    # Write scores to Cosmos DB or Synapse
"""

import json
import os
import logging
from datetime import datetime
from typing import Dict, Optional

import pandas as pd

from .completeness import check_completeness
from .accuracy     import check_accuracy
from .consistency  import check_consistency
from .uniqueness   import check_uniqueness
from .timeliness   import check_timeliness

logging.basicConfig(level=logging.INFO, format="%(asctime)s [DQEngine] %(message)s")
logger = logging.getLogger(__name__)

CONFIG_DIR = os.path.join(os.path.dirname(__file__), "..", "..", "config")


class DQEngine:
    """
    Orchestrates all DQ dimension checks for a dataset.

    Usage:
        engine = DQEngine()
        report = engine.run(df)
        print(report["overall_score"])
    """

    def __init__(self, config_path: Optional[str] = None):
        rules_path      = config_path or os.path.join(CONFIG_DIR, "dq_rules.json")
        thresholds_path = os.path.join(CONFIG_DIR, "alert_thresholds.json")

        with open(rules_path) as f:
            self.rules = json.load(f)

        with open(thresholds_path) as f:
            self.thresholds = json.load(f)["thresholds"]

        self.weights = self.rules.get("dimension_weights", {
            "completeness": 0.25,
            "accuracy":     0.25,
            "consistency":  0.20,
            "uniqueness":   0.20,
            "timeliness":   0.10,
        })

    def run(self, df: pd.DataFrame) -> Dict:
        """
        Execute all DQ checks and return a structured report.

        Args:
            df: Input DataFrame from the Bronze layer.

        Returns:
            Structured DQ report dict with dimension scores,
            overall score, failed rows, and alert flags.
        """
        logger.info(f"Starting DQ checks on {len(df):,} records...")
        run_ts   = datetime.utcnow().isoformat()
        col_rules = self.rules.get("columns", {})

        required_cols = [c for c, r in col_rules.items() if r.get("required")]
        unique_cols   = [c for c, r in col_rules.items() if r.get("unique")]
        ts_cols       = [c for c, r in col_rules.items() if "max_age_hours" in r]
        max_age       = next(
            (r["max_age_hours"] for r in col_rules.values() if "max_age_hours" in r), 48
        )

        # ── Run each dimension ──
        completeness = check_completeness(df, required_columns=required_cols)
        accuracy     = check_accuracy(df, col_rules)
        consistency  = check_consistency(df, self.rules.get("consistency_rules", []))
        uniqueness   = check_uniqueness(df, unique_cols)
        timeliness   = check_timeliness(df, ts_cols, max_age_hours=max_age)

        dimension_scores = {
            "completeness": completeness["overall"],
            "accuracy":     accuracy["overall"],
            "consistency":  consistency["overall"],
            "uniqueness":   uniqueness["overall"],
            "timeliness":   timeliness["overall"],
        }

        # ── Weighted overall score ──
        overall = round(sum(
            dimension_scores[dim] * self.weights.get(dim, 0.2)
            for dim in dimension_scores
        ), 2)

        # ── Aggregate all failed row indices ──
        all_failed = set()
        for result in [completeness, accuracy, consistency, uniqueness, timeliness]:
            all_failed.update(result.get("failed_rows", []))

        # ── Alert flags ──
        alerts = []
        for dim, score in dimension_scores.items():
            threshold = self.thresholds.get(dim, 90.0)
            if score < threshold:
                severity = self._severity(score)
                alerts.append({
                    "dimension": dim,
                    "score":     score,
                    "threshold": threshold,
                    "severity":  severity,
                    "message":   f"{dim.capitalize()} score {score}% is below threshold {threshold}%",
                })

        if overall < self.thresholds.get("overall", 92.0):
            alerts.append({
                "dimension": "overall",
                "score":     overall,
                "threshold": self.thresholds.get("overall", 92.0),
                "severity":  self._severity(overall),
                "message":   f"Overall DQ score {overall}% is below threshold {self.thresholds.get('overall', 92.0)}%",
            })

        report = {
            "dataset":          self.rules.get("dataset", "unknown"),
            "run_timestamp":    run_ts,
            "total_records":    len(df),
            "passed_records":   len(df) - len(all_failed),
            "failed_records":   len(all_failed),
            "overall_score":    overall,
            "dimension_scores": dimension_scores,
            "dimension_details": {
                "completeness": completeness,
                "accuracy":     accuracy,
                "consistency":  consistency,
                "uniqueness":   uniqueness,
                "timeliness":   timeliness,
            },
            "alerts":      alerts,
            "failed_rows": list(all_failed),
        }

        logger.info(f"DQ check complete. Overall score: {overall}% | Alerts: {len(alerts)}")
        return report

    def _severity(self, score: float) -> str:
        thresholds = self.thresholds
        if score < 70.0:
            return "CRITICAL"
        elif score < 85.0:
            return "WARNING"
        else:
            return "INFO"

    def print_report(self, report: Dict) -> None:
        """Print a formatted DQ report to console."""
        sep = "=" * 62
        print(f"\n{sep}")
        print("  AZURE DATA QUALITY FRAMEWORK — BATCH PIPELINE REPORT")
        print(sep)
        print(f"  Dataset        : {report['dataset']}")
        print(f"  Records        : {report['total_records']:,}")
        print(f"  Run timestamp  : {report['run_timestamp']}")
        print(f"\n  LAYER SUMMARY")
        print(f"    Bronze (raw ingested)   : {report['total_records']:,} records")
        print(f"    Silver (DQ validated)   : {report['passed_records']:,} records  (passed)")
        print(f"    Rejected to quarantine  : {report['failed_records']:,} records  ({report['failed_records']/max(report['total_records'],1)*100:.1f}%)")
        print(f"\n  DQ DIMENSION SCORES")
        for dim, score in report["dimension_scores"].items():
            threshold = self.thresholds.get(dim, 90.0)
            flag = "✓" if score >= threshold else "⚠ "
            print(f"    {dim.capitalize():<14}: {score:>6.1f} %   {flag}")
        print(f"\n  Overall DQ Score : {report['overall_score']} %")
        if report["alerts"]:
            print(f"\n  ALERTS")
            for alert in report["alerts"]:
                print(f"    [{alert['severity']}] {alert['message']}")
        else:
            print(f"\n  No alerts triggered. All scores within thresholds.")
        print(sep + "\n")
