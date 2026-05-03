"""Unit tests for the Uniqueness DQ check module."""

import sys, os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

import pandas as pd
import pytest
from src.dq_checks.uniqueness import check_uniqueness


def test_all_unique_scores_100():
    df = pd.DataFrame({"transaction_id": ["T001", "T002", "T003", "T004"]})
    result = check_uniqueness(df, ["transaction_id"])
    assert result["overall"] == 100.0
    assert result["failed_rows"] == []


def test_duplicates_detected():
    df = pd.DataFrame({"transaction_id": ["T001", "T001", "T002", "T003"]})
    result = check_uniqueness(df, ["transaction_id"])
    # T001 appears twice → 2 of 4 rows flagged → 50% unique
    assert result["overall"] == 50.0
    assert len(result["failed_rows"]) == 2


def test_duplicate_keys_reported():
    df = pd.DataFrame({"transaction_id": ["T001", "T001", "T002"]})
    result = check_uniqueness(df, ["transaction_id"])
    assert "T001" in result["duplicate_keys"]


def test_empty_dataframe():
    df = pd.DataFrame(columns=["transaction_id"])
    result = check_uniqueness(df, ["transaction_id"])
    assert result["overall"] == 100.0


def test_composite_key_uniqueness():
    df = pd.DataFrame({
        "account_id":   ["A1", "A1", "A2"],
        "txn_date":     ["2025-01-01", "2025-01-02", "2025-01-01"],
    })
    result = check_uniqueness(df, ["account_id", "txn_date"])
    # All composite keys are distinct → 100%
    assert result["overall"] == 100.0
