"""
Streaming DQ Pipeline
======================
Applies DQ checks to each micro-batch from Azure Event Hub.
Triggers alerts in real-time when DQ scores drop below thresholds.

In production on Databricks:
    stream_df = (spark.readStream
                      .format("eventhubs")
                      .options(**ehConf)
                      .load()
                      .select(from_json(col("body").cast("string"), schema).alias("data"))
                      .select("data.*"))

    def process_batch(batch_df, batch_id):
        pandas_df = batch_df.toPandas()
        report    = DQEngine().run(pandas_df)
        AlertEngine().process(report["alerts"])
        # Write DQ scores to Cosmos DB (Data Hub)
        write_to_cosmos(report)

    stream_df.writeStream.foreachBatch(process_batch).start()

Run:
    python src/streaming/streaming_pipeline.py
"""

import os
import sys
import logging
import pandas as pd
from datetime import datetime

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", ".."))

from src.streaming.event_generator import stream
from src.dq_checks.dq_engine       import DQEngine
from src.alerting.alert_engine     import AlertEngine
from src.metrics.dq_metrics        import DQMetricsStore


def run_streaming_pipeline(
    batch_size: int   = 100,
    num_batches: int  = 8,
    interval_secs: float = 0.5,
) -> None:
    """
    Process a simulated Azure Event Hub stream through the DQ Engine.

    Args:
        batch_size    : Events per micro-batch.
        num_batches   : Number of micro-batches to process.
        interval_secs : Pause between batches (simulates Event Hub trigger).
    """
    engine       = DQEngine()
    alert_engine = AlertEngine()
    metrics      = DQMetricsStore()

    print("\n" + "=" * 62)
    print("  AZURE ENTERPRISE DATA QUALITY FRAMEWORK — STREAMING")
    print("  Simulating Azure Event Hub → Databricks Structured Streaming")
    print("=" * 62)
    print(f"  Batch size : {batch_size} events/batch")
    print(f"  Batches    : {num_batches}")
    print(f"  Interval   : {interval_secs}s\n")

    for batch_num, batch_events in enumerate(
        stream(batch_size=batch_size, num_batches=num_batches,
               interval_secs=interval_secs), start=1
    ):
        df     = pd.DataFrame(batch_events)
        report = engine.run(df)
        metrics.record(report)

        overall = report["overall_score"]
        alerts  = report["alerts"]
        flag    = "⚠ " if alerts else "✓"
        print(
            f"  Batch {batch_num:>2}/{num_batches} | "
            f"Events: {len(df):>4} | "
            f"DQ Score: {overall:>5.1f}% | "
            f"Alerts: {len(alerts)} {flag}"
        )

        if alerts:
            for a in alerts:
                print(f"           [{a['severity']}] {a['message']}")
            alert_engine.process(alerts)

    print("\n" + "-" * 62)
    print("  STREAMING SESSION SUMMARY")
    metrics.print_summary()
    print("=" * 62 + "\n")


if __name__ == "__main__":
    run_streaming_pipeline()
