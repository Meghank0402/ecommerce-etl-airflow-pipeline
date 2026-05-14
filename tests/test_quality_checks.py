"""Tests for src.quality.checks — individual checks and the run_checks runner."""

from __future__ import annotations

import pandas as pd
import pytest

from src.quality.checks import (
    DataQualityError,
    DataQualityReport,
    QualityCheck,
    check_no_nulls,
    check_not_empty,
    check_range,
    check_referential_integrity,
    check_unique,
    check_value_in_set,
    run_checks,
)

# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------


@pytest.fixture()
def simple_df() -> pd.DataFrame:
    """Small, clean DataFrame used by most positive-path tests."""
    return pd.DataFrame(
        {
            "id": ["A", "B", "C", "D"],
            "category": ["X", "Y", "X", "Z"],
            "score": [10.0, 20.0, 30.0, 40.0],
            "value": [1.0, 2.0, 3.0, 4.0],
        }
    )


@pytest.fixture()
def df_with_nulls() -> pd.DataFrame:
    """DataFrame with NaN values in the ``id`` and ``score`` columns."""
    return pd.DataFrame(
        {
            "id": ["A", None, "C", None],
            "category": ["X", "Y", "X", "Z"],
            "score": [10.0, None, 30.0, None],
            "value": [1.0, 2.0, 3.0, 4.0],
        }
    )


@pytest.fixture()
def df_with_duplicates() -> pd.DataFrame:
    """DataFrame with duplicate values in the ``id`` column."""
    return pd.DataFrame(
        {
            "id": ["A", "B", "A", "C"],
            "value": [1, 2, 3, 4],
        }
    )


@pytest.fixture()
def df_out_of_range() -> pd.DataFrame:
    """DataFrame where some scores fall outside [0, 100]."""
    return pd.DataFrame(
        {
            "id": ["A", "B", "C", "D"],
            "score": [-5.0, 50.0, 110.0, 25.0],
        }
    )


@pytest.fixture()
def df_bad_category() -> pd.DataFrame:
    """DataFrame with category values not in the allowed set."""
    return pd.DataFrame(
        {
            "id": ["A", "B", "C"],
            "category": ["allowed", "INVALID", "allowed"],
        }
    )


# ---------------------------------------------------------------------------
# check_not_empty
# ---------------------------------------------------------------------------


def test_check_not_empty_passes(simple_df: pd.DataFrame) -> None:
    """check_not_empty should pass when the DataFrame has enough rows."""
    check = check_not_empty(min_rows=1)
    result = check(simple_df)
    assert isinstance(result, QualityCheck)
    assert result.passed is True
    assert result.name == "not_empty"
    assert result.metric == len(simple_df)


def test_check_not_empty_fails() -> None:
    """check_not_empty should fail on an empty DataFrame."""
    check = check_not_empty(min_rows=1)
    result = check(pd.DataFrame())
    assert result.passed is False
    assert result.severity == "error"
    assert result.metric == 0


def test_check_not_empty_min_rows_threshold() -> None:
    """check_not_empty should respect the min_rows parameter."""
    df = pd.DataFrame({"x": [1, 2]})
    assert check_not_empty(min_rows=2)(df).passed is True
    assert check_not_empty(min_rows=3)(df).passed is False


# ---------------------------------------------------------------------------
# check_no_nulls
# ---------------------------------------------------------------------------


def test_check_no_nulls_passes(simple_df: pd.DataFrame) -> None:
    """check_no_nulls should pass when specified columns contain no nulls."""
    check = check_no_nulls(["id", "category", "score"])
    result = check(simple_df)
    assert result.passed is True
    assert result.metric == 0.0


def test_check_no_nulls_fails(df_with_nulls: pd.DataFrame) -> None:
    """check_no_nulls should fail when a required column contains nulls."""
    check = check_no_nulls(["id"])
    result = check(df_with_nulls)
    assert result.passed is False
    assert result.severity == "error"
    # 2 nulls out of 4 rows = 0.5 null ratio
    assert result.metric is not None
    assert float(result.metric) == pytest.approx(0.5, rel=1e-3)


def test_check_no_nulls_missing_column(simple_df: pd.DataFrame) -> None:
    """check_no_nulls should fail immediately if the column doesn't exist."""
    check = check_no_nulls(["nonexistent_column"])
    result = check(simple_df)
    assert result.passed is False
    assert "missing from dataframe" in result.message


def test_check_no_nulls_empty_df_passes() -> None:
    """check_no_nulls on an empty DataFrame should pass (vacuously true)."""
    check = check_no_nulls(["id"])
    result = check(pd.DataFrame({"id": pd.Series([], dtype=object)}))
    assert result.passed is True


def test_check_no_nulls_with_threshold(df_with_nulls: pd.DataFrame) -> None:
    """A permissive null threshold should allow some nulls through."""
    check = check_no_nulls(["id"], max_null_pct=0.6)
    result = check(df_with_nulls)
    # 50 % null is within the 60 % threshold → should pass
    assert result.passed is True


# ---------------------------------------------------------------------------
# check_unique
# ---------------------------------------------------------------------------


def test_check_unique_passes(simple_df: pd.DataFrame) -> None:
    """check_unique should pass when values in the column are unique."""
    check = check_unique(["id"])
    result = check(simple_df)
    assert result.passed is True
    assert result.metric == 0


def test_check_unique_fails(df_with_duplicates: pd.DataFrame) -> None:
    """check_unique should fail when duplicate values are present."""
    check = check_unique(["id"])
    result = check(df_with_duplicates)
    assert result.passed is False
    assert result.severity == "error"
    assert result.metric == 1  # one duplicate row


def test_check_unique_composite_key() -> None:
    """check_unique should handle composite (multi-column) uniqueness."""
    df = pd.DataFrame(
        {
            "order_id": ["O1", "O1", "O2"],
            "product_id": ["P1", "P2", "P1"],  # (O1,P1) and (O1,P2) are distinct
        }
    )
    result = check_unique(["order_id", "product_id"])(df)
    assert result.passed is True

    df_dup = pd.DataFrame(
        {
            "order_id": ["O1", "O1", "O2"],
            "product_id": ["P1", "P1", "P1"],  # (O1,P1) duplicated
        }
    )
    result_dup = check_unique(["order_id", "product_id"])(df_dup)
    assert result_dup.passed is False


def test_check_unique_missing_column(simple_df: pd.DataFrame) -> None:
    """check_unique should fail if a required column is missing."""
    result = check_unique(["missing_col"])(simple_df)
    assert result.passed is False


# ---------------------------------------------------------------------------
# check_value_in_set
# ---------------------------------------------------------------------------


def test_check_value_in_set_passes(simple_df: pd.DataFrame) -> None:
    """check_value_in_set should pass when all values are in the allowed set."""
    check = check_value_in_set("category", {"X", "Y", "Z"})
    result = check(simple_df)
    assert result.passed is True
    assert result.metric == 0


def test_check_value_in_set_fails(df_bad_category: pd.DataFrame) -> None:
    """check_value_in_set should fail when out-of-set values are present."""
    check = check_value_in_set("category", {"allowed"})
    result = check(df_bad_category)
    assert result.passed is False
    assert result.metric == 1
    assert "INVALID" in result.message


def test_check_value_in_set_missing_column() -> None:
    """check_value_in_set should fail when the target column is absent."""
    df = pd.DataFrame({"x": [1, 2]})
    result = check_value_in_set("category", {"a", "b"})(df)
    assert result.passed is False


def test_check_value_in_set_empty_df() -> None:
    """check_value_in_set on an empty DataFrame with column present should pass."""
    df = pd.DataFrame({"category": pd.Series([], dtype=str)})
    result = check_value_in_set("category", {"X", "Y"})(df)
    assert result.passed is True


# ---------------------------------------------------------------------------
# check_range
# ---------------------------------------------------------------------------


def test_check_range_passes(simple_df: pd.DataFrame) -> None:
    """check_range should pass when all numeric values are within bounds."""
    check = check_range("score", min_value=0.0, max_value=100.0)
    result = check(simple_df)
    assert result.passed is True
    assert result.metric == 0


def test_check_range_fails(df_out_of_range: pd.DataFrame) -> None:
    """check_range should fail when values fall outside [min, max]."""
    check = check_range("score", min_value=0.0, max_value=100.0)
    result = check(df_out_of_range)
    assert result.passed is False
    # -5 and 110 are both out of range
    assert result.metric == 2


def test_check_range_only_min() -> None:
    """check_range with only min_value specified should ignore upper bound."""
    df = pd.DataFrame({"score": [0.0, 50.0, 1000.0]})
    result = check_range("score", min_value=0.0)(df)
    assert result.passed is True


def test_check_range_only_max() -> None:
    """check_range with only max_value specified should ignore lower bound."""
    df = pd.DataFrame({"score": [-100.0, 0.0, 99.0]})
    result = check_range("score", max_value=100.0)(df)
    assert result.passed is True


def test_check_range_missing_column() -> None:
    """check_range should fail gracefully if the column is absent."""
    df = pd.DataFrame({"x": [1, 2, 3]})
    result = check_range("score", min_value=0.0)(df)
    assert result.passed is False


# ---------------------------------------------------------------------------
# check_referential_integrity
# ---------------------------------------------------------------------------


def test_check_referential_integrity_passes() -> None:
    """All FK values exist in the reference set — check should pass."""
    df = pd.DataFrame({"customer_id": ["C001", "C002", "C003"]})
    check = check_referential_integrity("customer_id", {"C001", "C002", "C003", "C004"})
    result = check(df)
    assert result.passed is True
    assert result.metric == 0


def test_check_referential_integrity_fails() -> None:
    """FK values not in the reference set — check should fail."""
    df = pd.DataFrame({"customer_id": ["C001", "C999", "C003"]})
    check = check_referential_integrity("customer_id", {"C001", "C002", "C003"})
    result = check(df)
    assert result.passed is False
    assert result.metric == 1


def test_check_referential_integrity_warning_severity() -> None:
    """Referential integrity can be configured as a warning instead of an error."""
    df = pd.DataFrame({"customer_id": ["C001", "C999"]})
    check = check_referential_integrity("customer_id", {"C001"}, severity="warning")
    result = check(df)
    assert result.passed is False
    assert result.severity == "warning"


# ---------------------------------------------------------------------------
# run_checks — raises on failure
# ---------------------------------------------------------------------------


def test_run_checks_raises_on_failure() -> None:
    """run_checks should raise DataQualityError when a check fails and raise_on_failure=True."""
    empty_df = pd.DataFrame()
    checks = [check_not_empty(min_rows=1)]
    with pytest.raises(DataQualityError) as exc_info:
        run_checks("test_dataset", empty_df, checks, raise_on_failure=True)
    assert "test_dataset" in str(exc_info.value)
    assert "not_empty" in str(exc_info.value)


def test_run_checks_no_raise_returns_report(simple_df: pd.DataFrame) -> None:
    """run_checks should return a DataQualityReport when all checks pass."""
    checks = [
        check_not_empty(min_rows=1),
        check_no_nulls(["id", "category"]),
        check_unique(["id"]),
    ]
    report = run_checks("my_dataset", simple_df, checks, raise_on_failure=True)
    assert isinstance(report, DataQualityReport)
    assert report.is_ok is True
    assert len(report.results) == 3


def test_run_checks_no_raise_on_failure(simple_df: pd.DataFrame) -> None:
    """run_checks with raise_on_failure=False must not raise even when checks fail."""
    checks = [
        check_not_empty(min_rows=1000),  # will fail — only 4 rows
        check_unique(["id"]),
    ]
    # Should not raise
    report = run_checks("my_dataset", simple_df, checks, raise_on_failure=False)
    assert isinstance(report, DataQualityReport)
    assert not report.is_ok
    assert len(report.failed) == 1


def test_run_checks_no_raise_on_warning() -> None:
    """Warning-severity failures must not cause run_checks to raise."""
    df = pd.DataFrame({"customer_id": ["C001", "ORPHAN"]})
    checks = [
        check_referential_integrity("customer_id", {"C001"}, severity="warning")
    ]
    # raise_on_failure=True — but the only failure is a warning, so no raise
    report = run_checks("warnings_only", df, checks, raise_on_failure=True)
    assert report.is_ok is True  # no *error* failures
    assert len(report.warnings) == 1


def test_run_checks_collects_all_results(df_with_nulls: pd.DataFrame) -> None:
    """run_checks should run every check and collect all results, not short-circuit."""
    checks = [
        check_not_empty(min_rows=1),  # passes
        check_no_nulls(["id"]),       # fails
        check_unique(["id"]),         # fails (null appears twice)
    ]
    report = run_checks("multi_fail", df_with_nulls, checks, raise_on_failure=False)
    assert len(report.results) == 3
    assert len(report.failed) == 2


# ---------------------------------------------------------------------------
# DataQualityReport
# ---------------------------------------------------------------------------


def test_report_summary_string() -> None:
    """DataQualityReport.summary() must return a non-empty, informative string."""
    report = DataQualityReport(
        dataset="orders",
        row_count=500,
        results=[
            QualityCheck(name="not_empty", passed=True, severity="error", message="ok", metric=500),
            QualityCheck(name="no_nulls[order_id]", passed=False, severity="error", message="1 null", metric=1),
            QualityCheck(name="unique[order_id]", passed=False, severity="warning", message="3 dups", metric=3),
        ],
    )
    summary = report.summary()
    assert isinstance(summary, str)
    assert len(summary) > 0
    assert "orders" in summary
    assert "3" in summary  # total checks
    assert "500" in summary  # row count


def test_report_is_ok_false_on_error() -> None:
    """is_ok should be False when any error-severity check has failed."""
    report = DataQualityReport(
        dataset="products",
        row_count=10,
        results=[
            QualityCheck(name="not_empty", passed=False, severity="error", message="empty"),
        ],
    )
    assert report.is_ok is False


def test_report_is_ok_true_when_only_warnings() -> None:
    """is_ok should be True when failures are all warning-severity."""
    report = DataQualityReport(
        dataset="products",
        row_count=10,
        results=[
            QualityCheck(name="fk[customer_id]", passed=False, severity="warning", message="1 orphan", metric=1),
        ],
    )
    assert report.is_ok is True


def test_report_failed_and_warnings_properties() -> None:
    """.failed returns only error failures; .warnings returns only warning failures."""
    results = [
        QualityCheck(name="check_a", passed=False, severity="error", message="x"),
        QualityCheck(name="check_b", passed=False, severity="warning", message="y"),
        QualityCheck(name="check_c", passed=True, severity="error", message="ok"),
    ]
    report = DataQualityReport(dataset="x", row_count=1, results=results)
    assert len(report.failed) == 1
    assert report.failed[0].name == "check_a"
    assert len(report.warnings) == 1
    assert report.warnings[0].name == "check_b"


def test_report_empty_results() -> None:
    """A report with no checks should be considered ok."""
    report = DataQualityReport(dataset="empty_run", row_count=0)
    assert report.is_ok is True
    assert len(report.failed) == 0
    assert len(report.warnings) == 0
    summary = report.summary()
    assert "empty_run" in summary
