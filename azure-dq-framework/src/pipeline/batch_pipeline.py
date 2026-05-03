"""
Batch Pipeline Orchestrator
============================
Full Bronze → Silver → Gold pipeline for batch data services.
Mirrors a Databricks Workflow with three tasks:
  Task 1: ingest()    → Bronze layer (Azure Data Lake Gen2)
  Task 2: validate()  → Silver layer (DQ Engine + Quarantine)
  Task 3: aggregate() → Gold layer  (Azure Synapse Analytics)

Run:
    python src/pipeline/batch_pipeline.py
"""

import os
import sys
import logging

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")

# Allow running from project root
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", ".."))

from src.pipeline.bronze_layer import ingest
from src.pipeline.silver_layer import validate
from src.pipeline.gold_layer   import aggregate
from src.alerting.alert_engine import AlertEngine
from src.dq_checks.dq_engine   import DQEngine


def run_batch_pipeline(source_path: str = None) -> dict:
    """
    Execute the full batch DQ pipeline end-to-end.

    Args:
        source_path: Path to raw input file.
                     Defaults to data/generated/raw_transactions.csv.

    Returns:
        DQ report dict from the Silver layer validation.
    """
    if source_path is None:
        source_path = os.path.join(
            os.path.dirname(__file__), "..", "..", "data", "generated", "raw_transactions.csv"
        )

    if not os.path.exists(source_path):
        print(f"\n[!] Sample data not found at: {source_path}")
        print("    Run:  python data/sample/generate_sample_data.py\n")
        sys.exit(1)

    print("\n" + "=" * 62)
    print("  AZURE ENTERPRISE DATA QUALITY FRAMEWORK — BATCH PIPELINE")
    print("=" * 62)

    # ── Task 1: Bronze — Ingest raw data ──
    print("\n[1/3] Bronze Layer — Ingesting raw data...")
    bronze_df = ingest(source_path)
    print(f"      {len(bronze_df):,} records ingested from source")

    # ── Task 2: Silver — DQ Validation ──
    print("\n[2/3] Silver Layer — Running DQ validation engine...")
    silver_df, quarantine_df, report = validate(bronze_df)

    # ── Task 3: Gold — Aggregation ──
    print("\n[3/3] Gold Layer — Building aggregates for Synapse Analytics...")
    gold_tables = aggregate(silver_df)
    print(f"      {len(gold_tables)} aggregated tables written to Gold zone")

    # ── Print DQ Report ──
    engine = DQEngine()
    engine.print_report(report)

    # ── Trigger Alerts ──
    if report["alerts"]:
        alert_engine = AlertEngine()
        alert_engine.process(report["alerts"])

    return report


if __name__ == "__main__":
    src = sys.argv[1] if len(sys.argv) > 1 else None
    run_batch_pipeline(src)
