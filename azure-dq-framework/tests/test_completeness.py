"""Unit tests for the Completeness DQ check module."""

import sys, os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

import pandas as pd
import pytest
from src.dq_checks.completeness import check_completeness


def make_df():
    return pd.DataFrame({
        "id":     ["T001", "T002", "T003", "T004", "T005"],
        "amount": [100.0,  None,   250.0,  None,   50.0],
        "status": ["COMPLETED", "PENDING", None, "FAILED", "COMPLETED"],
    })


def test_completeness_scores_range():
    df     = make_df()
    result = check_completeness(df)
    for col, score in result["scores"].items():
        assert 0.0 <= score <= 100.0, f"Score for {col} out of range: {score}"


def test_completeness_known_values():
    df     = make_df()
    result = check_completeness(df)
    # "id" has no nulls → 100%
    assert result["scores"]["id"] == 100.0
    # "amount" has 2 nulls out of 5 → 60%
    assert result["scores"]["amount"] == 60.0
    # "status" has 1 null out of 5 → 80%
    assert result["scores"]["status"] == 80.0


def test_completeness_required_columns_flags_failed_rows():
    df     = make_df()
    result = check_completeness(df, required_columns=["id", "amount"])
    # Rows at index 1 and 3 have null amount → should be in failed_rows
    assert 1 in result["failed_rows"]
    assert 3 in result["failed_rows"]


def test_completeness_empty_dataframe():
    df     = pd.DataFrame(columns=["id", "amount"])
    result = check_completeness(df)
    assert result["overall"] == 100.0
    assert result["failed_rows"] == []


def test_completeness_overall_average():
    df     = make_df()
    result = check_completeness(df)
    expected = round(sum(result["scores"].values()) / len(result["scores"]), 2)
    assert result["overall"] == expected
