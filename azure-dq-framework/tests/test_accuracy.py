"""Unit tests for the Accuracy DQ check module."""

import sys, os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

import pandas as pd
import pytest
from src.dq_checks.accuracy import check_accuracy


RULES = {
    "amount":           {"min": 0.01, "max": 1_000_000},
    "transaction_type": {"allowed_values": ["DEBIT", "CREDIT", "TRANSFER"]},
    "currency":         {"allowed_values": ["USD", "EUR", "GBP"]},
}


def make_clean_df():
    return pd.DataFrame({
        "amount":           [100.0, 250.0, 50.0, 999.99],
        "transaction_type": ["DEBIT", "CREDIT", "TRANSFER", "DEBIT"],
        "currency":         ["USD", "EUR", "GBP", "USD"],
    })


def make_dirty_df():
    return pd.DataFrame({
        "amount":           [100.0, -50.0, 250.0, 2_000_000],
        "transaction_type": ["DEBIT", "WIRE", "CREDIT", "ACH"],
        "currency":         ["USD", "JPY", "GBP", "CAD"],
    })


def test_clean_data_scores_100():
    result = check_accuracy(make_clean_df(), RULES)
    for col, score in result["scores"].items():
        assert score == 100.0, f"Expected 100% for {col}, got {score}"


def test_dirty_data_detects_violations():
    result = check_accuracy(make_dirty_df(), RULES)
    # amount: -50 and 2,000,000 are both out of range
    assert result["scores"]["amount"] < 100.0
    # transaction_type: WIRE and ACH are invalid
    assert result["scores"]["transaction_type"] < 100.0
    # currency: JPY and CAD are invalid
    assert result["scores"]["currency"] < 100.0


def test_failed_rows_identified():
    result = check_accuracy(make_dirty_df(), RULES)
    assert len(result["failed_rows"]) > 0


def test_overall_is_average_of_scores():
    result = check_accuracy(make_dirty_df(), RULES)
    expected = round(sum(result["scores"].values()) / len(result["scores"]), 2)
    assert result["overall"] == expected


def test_empty_dataframe():
    df     = pd.DataFrame(columns=["amount", "transaction_type"])
    result = check_accuracy(df, RULES)
    assert result["overall"] == 100.0
    assert result["failed_rows"] == []
