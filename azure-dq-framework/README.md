# Azure Enterprise Data Quality Framework

A production-style Data Quality monitoring framework built on Azure Cloud, implementing configurable DQ checks across batch and streaming data pipelines using a **Bronze → Silver → Gold** lakehouse architecture — mirroring the enterprise Data Quality engineering stack used at financial institutions.

---

## Architecture

```mermaid
graph TD
    A1[Batch Files\nCSV / JSON / Parquet] --> B[Bronze Layer\nAzure Data Lake Gen2\nRaw Ingestion]
    A2[Streaming Events\nAzure Event Hub] --> B
    B --> C[Silver Layer\nDQ Validation Engine\nAll 5 DQ Dimensions]
    C --> D{DQ Score\nCheck}
    D -- Below threshold --> E[Alert Engine\nDQ Alerts + Notifications]
    D -- Above threshold --> F[Gold Layer\nAzure Synapse Analytics\nClean Aggregated Data]
    C --> G[DQ Metrics Hub\nAzure Cosmos DB\nReal-Time DQ Scores]
    F --> H[Power BI Dashboard\nDQ Drill-Down Score Views\nFor Business & Leadership]
    G --> H
```

---

## DQ Dimensions Covered

| Dimension | What It Checks | Module |
|-----------|---------------|--------|
| **Completeness** | % non-null values per column | `src/dq_checks/completeness.py` |
| **Accuracy** | Value ranges, formats, allowed values | `src/dq_checks/accuracy.py` |
| **Consistency** | Cross-field and referential integrity | `src/dq_checks/consistency.py` |
| **Uniqueness** | Duplicate detection on key columns | `src/dq_checks/uniqueness.py` |
| **Timeliness** | Data freshness within configurable windows | `src/dq_checks/timeliness.py` |

---

## Project Structure

```
azure-dq-framework/
├── config/
│   ├── dq_rules.json              # Per-column DQ rules and weights
│   └── alert_thresholds.json      # Score thresholds that trigger alerts
├── src/
│   ├── dq_checks/
│   │   ├── dq_engine.py           # Main DQ orchestrator
│   │   ├── completeness.py        # Null / missing value checks
│   │   ├── accuracy.py            # Range, format, allowed-value checks
│   │   ├── consistency.py         # Cross-field integrity checks
│   │   ├── uniqueness.py          # Duplicate detection
│   │   └── timeliness.py          # Data freshness checks
│   ├── pipeline/
│   │   ├── bronze_layer.py        # Raw ingestion → Data Lake
│   │   ├── silver_layer.py        # DQ validation → cleaned records
│   │   ├── gold_layer.py          # Aggregation → Synapse Analytics
│   │   └── batch_pipeline.py      # Full batch orchestrator
│   ├── streaming/
│   │   ├── event_generator.py     # Simulates Azure Event Hub events
│   │   └── streaming_pipeline.py  # Real-time DQ checks on streaming data
│   ├── alerting/
│   │   └── alert_engine.py        # DQ alert generation and routing
│   └── metrics/
│       └── dq_metrics.py          # DQ score computation and reporting
├── notebooks/
│   ├── 01_Batch_DQ_Pipeline.ipynb      # Batch pipeline walkthrough
│   ├── 02_Streaming_DQ_Pipeline.ipynb  # Streaming pipeline walkthrough
│   └── 03_DQ_Metrics_Dashboard.ipynb   # Interactive DQ score dashboard
├── data/sample/
│   └── generate_sample_data.py    # Generates synthetic transaction data
└── tests/
    ├── test_completeness.py
    ├── test_accuracy.py
    ├── test_uniqueness.py
    └── test_dq_engine.py
```

---

## Quick Start (Local)

```bash
# 1. Clone and install dependencies
git clone https://github.com/AshrithRao333/azure-dq-framework.git
cd azure-dq-framework
pip install -r requirements.txt

# 2. Generate sample financial transaction data
python data/sample/generate_sample_data.py

# 3. Run the full batch DQ pipeline
python src/pipeline/batch_pipeline.py

# 4. Run the streaming DQ simulation
python src/streaming/streaming_pipeline.py

# 5. Open the metrics dashboard notebook
jupyter notebook notebooks/03_DQ_Metrics_Dashboard.ipynb
```

---

## Running on Databricks Community Edition

1. Sign up free at [community.cloud.databricks.com](https://community.cloud.databricks.com)
2. Import notebooks from `notebooks/` using **Workspace → Import**
3. Install dependencies: `%pip install pandas numpy matplotlib seaborn`
4. Run notebooks in order: `01` → `02` → `03`
5. For Azure connectivity, update `config/dq_rules.json` with your storage account and connection string

> **Databricks note:** The pipeline modules use pandas DataFrames and are structured to mirror PySpark DataFrame API patterns, making them directly portable to Databricks with minimal refactoring. PySpark equivalents are commented inline throughout the source.

---

## Sample Output

```
============================================================
  AZURE DATA QUALITY FRAMEWORK — BATCH PIPELINE REPORT
============================================================
Dataset        : financial_transactions
Records        : 10,000
Run timestamp  : 2025-09-15 14:32:07

LAYER SUMMARY
  Bronze (raw ingested)   : 10,000 records
  Silver (DQ validated)   : 9,412 records  (passed)
  Rejected to quarantine  :   588 records  (5.9%)

DQ DIMENSION SCORES
  Completeness  :  94.2 %   ✓
  Accuracy      :  91.8 %   ✓
  Consistency   :  96.5 %   ✓
  Uniqueness    :  99.1 %   ✓
  Timeliness    :  87.3 %   ⚠  ALERT TRIGGERED

Overall DQ Score : 93.8 %

ALERTS
  [WARN] Timeliness score 87.3% is below threshold 90.0%
         Affected column : transaction_date
         Recommendation  : Investigate upstream data pipeline delay
============================================================
```

---

## Configuration

### `config/dq_rules.json`
Define rules per column — no code changes needed to add new checks:

```json
{
  "transaction_id": { "unique": true, "required": true },
  "amount":         { "required": true, "min": 0.01, "max": 1000000 },
  "transaction_type": { "allowed_values": ["DEBIT", "CREDIT", "TRANSFER"] },
  "transaction_date":  { "max_age_hours": 48 }
}
```

### `config/alert_thresholds.json`
Configure score thresholds per dimension:

```json
{
  "completeness": 95.0,
  "accuracy":     90.0,
  "consistency":  95.0,
  "uniqueness":   99.0,
  "timeliness":   90.0,
  "overall":      92.0
}
```

---

## Technologies

| Layer | Technology |
|-------|-----------|
| Compute | Databricks (PySpark / Python) |
| Enterprise Data Lake | Azure Data Lake Gen2 |
| Data Warehouse | Azure Synapse Analytics |
| Data Hub | Azure Cosmos DB |
| Streaming Ingestion | Azure Event Hub |
| Orchestration | Databricks Workflows |
| Visualization | Power BI / Matplotlib |
| Language | Python 3.10+, SQL |

---

## Author

**Ashrith Simha Rao Velmula**
[linkedin.com/in/vashrithrao](https://linkedin.com/in/vashrithrao) · [github.com/AshrithRao333](https://github.com/AshrithRao333)
