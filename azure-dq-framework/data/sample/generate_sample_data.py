"""
Generate synthetic financial transaction data with intentional DQ issues
for testing the Azure Enterprise Data Quality Framework.

Simulates the kind of multi-source data ingested from Azure Event Hub
and batch file drops into Azure Data Lake Gen2.
"""

import pandas as pd
import numpy as np
import os
from datetime import datetime, timedelta
import random
import string

RANDOM_SEED = 42
np.random.seed(RANDOM_SEED)
random.seed(RANDOM_SEED)

N_RECORDS    = 10_000
OUTPUT_DIR   = os.path.join(os.path.dirname(__file__), "..", "generated")
OUTPUT_FILE  = os.path.join(OUTPUT_DIR, "raw_transactions.csv")


def random_id(prefix, length=8):
    return prefix + "".join(random.choices(string.digits, k=length))


def generate_clean_records(n):
    now = datetime.utcnow()
    types    = ["DEBIT", "CREDIT", "TRANSFER"]
    statuses = ["COMPLETED", "PENDING", "FAILED"]
    currencies = ["USD", "EUR", "GBP"]
    merchants = ["Amazon", "Walmart", "Target", "Costco", "Best Buy",
                 "Shell Gas", "Starbucks", "McDonald's", "Navy Federal ATM", ""]

    records = []
    for _ in range(n):
        t_type   = random.choices(types,    weights=[0.5, 0.35, 0.15])[0]
        status   = random.choices(statuses, weights=[0.80, 0.15, 0.05])[0]
        merchant = "" if status == "FAILED" else random.choice(merchants)
        amount   = round(random.uniform(1.0, 5000.0), 2)
        age_hrs  = random.uniform(0, 36)

        records.append({
            "transaction_id":   random_id("TXN"),
            "account_id":       random_id("ACC"),
            "amount":           amount,
            "transaction_type": t_type,
            "status":           status,
            "currency":         random.choices(currencies, weights=[0.88, 0.07, 0.05])[0],
            "merchant_name":    merchant,
            "transaction_date": (now - timedelta(hours=age_hrs)).strftime("%Y-%m-%d %H:%M:%S"),
            "created_at":       now.strftime("%Y-%m-%d %H:%M:%S"),
        })
    return records


def inject_dq_issues(records):
    """Inject realistic DQ issues across all five dimensions."""
    n = len(records)
    indices = list(range(n))
    random.shuffle(indices)

    # Completeness issues — null account_ids and amounts (~4%)
    for i in indices[:int(n * 0.02)]:
        records[i]["account_id"] = None
    for i in indices[int(n * 0.02):int(n * 0.04)]:
        records[i]["amount"] = None

    # Accuracy issues — out-of-range amounts and invalid types (~3%)
    for i in indices[int(n * 0.04):int(n * 0.06)]:
        records[i]["amount"] = round(random.uniform(-500, -0.01), 2)
    for i in indices[int(n * 0.06):int(n * 0.07)]:
        records[i]["transaction_type"] = random.choice(["WIRE", "ACH", "REFUND"])
    for i in indices[int(n * 0.07):int(n * 0.08)]:
        records[i]["currency"] = random.choice(["JPY", "CAD", "INR"])

    # Uniqueness issues — duplicate transaction_ids (~1%)
    dup_ids = [records[i]["transaction_id"] for i in indices[:int(n * 0.01)]]
    for j, i in enumerate(indices[int(n * 0.09):int(n * 0.10)]):
        records[i]["transaction_id"] = dup_ids[j % len(dup_ids)]

    # Timeliness issues — stale records older than 48h (~4%)
    now = datetime.utcnow()
    for i in indices[int(n * 0.10):int(n * 0.14)]:
        stale_hrs = random.uniform(50, 200)
        records[i]["transaction_date"] = (now - timedelta(hours=stale_hrs)).strftime("%Y-%m-%d %H:%M:%S")

    # Consistency issues — FAILED records with merchant names (~2%)
    for i in indices[int(n * 0.14):int(n * 0.16)]:
        records[i]["status"]        = "FAILED"
        records[i]["merchant_name"] = random.choice(["Amazon", "Walmart", "Target"])

    return records


def main():
    os.makedirs(OUTPUT_DIR, exist_ok=True)
    print(f"Generating {N_RECORDS:,} synthetic financial transaction records...")

    records = generate_clean_records(N_RECORDS)
    records = inject_dq_issues(records)
    random.shuffle(records)

    df = pd.DataFrame(records)
    df.to_csv(OUTPUT_FILE, index=False)

    print(f"Sample data saved to: {OUTPUT_FILE}")
    print(f"\nInjected DQ issues summary:")
    print(f"  Null account_ids    : {df['account_id'].isna().sum():>5}")
    print(f"  Null amounts        : {df['amount'].isna().sum():>5}")
    print(f"  Negative amounts    : {(df['amount'].dropna() < 0).sum():>5}")
    print(f"  Invalid types       : {(~df['transaction_type'].isin(['DEBIT','CREDIT','TRANSFER'])).sum():>5}")
    print(f"  Invalid currencies  : {(~df['currency'].isin(['USD','EUR','GBP'])).sum():>5}")
    print(f"  Duplicate txn IDs   : {df['transaction_id'].duplicated().sum():>5}")
    print(f"  Total records       : {len(df):>5}")


if __name__ == "__main__":
    main()
