"""
Azure Event Hub Simulator — Streaming Event Generator
======================================================
Simulates the real-time event stream that Azure Event Hub delivers
to Databricks Structured Streaming in production.

In production:
    - Events arrive via Azure Event Hub at configurable throughput
    - Databricks reads them using:
        spark.readStream
             .format("eventhubs")
             .options(**ehConf)
             .load()

This module generates synthetic transaction events as micro-batches
to enable local testing of the streaming DQ pipeline without Azure.
"""

import random
import string
import time
from datetime import datetime, timedelta
from typing import Iterator, List, Dict


TRANSACTION_TYPES = ["DEBIT", "CREDIT", "TRANSFER"]
STATUSES          = ["COMPLETED", "PENDING", "FAILED"]
CURRENCIES        = ["USD", "EUR", "GBP"]
MERCHANTS         = ["Amazon", "Walmart", "Target", "Shell Gas",
                     "Starbucks", "McDonald's", "Navy Federal ATM", ""]

# Injected DQ issue rates for streaming (mirrors batch generator)
DQ_ISSUE_RATE = {
    "null_account":    0.02,
    "invalid_type":    0.01,
    "negative_amount": 0.01,
    "stale_timestamp": 0.03,
}


def _random_id(prefix: str, length: int = 8) -> str:
    return prefix + "".join(random.choices(string.digits, k=length))


def generate_event(inject_issues: bool = True) -> Dict:
    """Generate a single synthetic transaction event."""
    now    = datetime.utcnow()
    t_type = random.choices(TRANSACTION_TYPES, weights=[0.5, 0.35, 0.15])[0]
    status = random.choices(STATUSES,          weights=[0.80, 0.15, 0.05])[0]
    amount = round(random.uniform(1.0, 5000.0), 2)

    event = {
        "transaction_id":   _random_id("TXN"),
        "account_id":       _random_id("ACC"),
        "amount":           amount,
        "transaction_type": t_type,
        "status":           status,
        "currency":         random.choices(CURRENCIES, weights=[0.88, 0.07, 0.05])[0],
        "merchant_name":    "" if status == "FAILED" else random.choice(MERCHANTS),
        "transaction_date": now.strftime("%Y-%m-%d %H:%M:%S"),
        "created_at":       now.strftime("%Y-%m-%d %H:%M:%S"),
        "_event_source":    "azure_event_hub",
    }

    if inject_issues:
        r = random.random()
        if r < DQ_ISSUE_RATE["null_account"]:
            event["account_id"] = None
        elif r < DQ_ISSUE_RATE["null_account"] + DQ_ISSUE_RATE["invalid_type"]:
            event["transaction_type"] = random.choice(["WIRE", "ACH", "REFUND"])
        elif r < 0.04:
            event["amount"] = round(random.uniform(-500, -0.01), 2)
        elif r < 0.07:
            stale = now - timedelta(hours=random.uniform(50, 100))
            event["transaction_date"] = stale.strftime("%Y-%m-%d %H:%M:%S")

    return event


def stream(batch_size: int = 50,
           num_batches: int = 10,
           interval_secs: float = 1.0,
           inject_issues: bool = True) -> Iterator[List[Dict]]:
    """
    Yield micro-batches of events at configurable intervals.
    Mirrors Databricks Structured Streaming micro-batch trigger.

    Args:
        batch_size    : Events per micro-batch.
        num_batches   : Total micro-batches to yield (None = infinite).
        interval_secs : Simulated interval between batches.
        inject_issues : Whether to inject DQ issues into the stream.

    Yields:
        List of event dicts (one micro-batch).
    """
    batch_num = 0
    while num_batches is None or batch_num < num_batches:
        batch = [generate_event(inject_issues) for _ in range(batch_size)]
        yield batch
        batch_num += 1
        if interval_secs > 0 and (num_batches is None or batch_num < num_batches):
            time.sleep(interval_secs)
