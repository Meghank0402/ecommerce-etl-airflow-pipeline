"""Declarative data-quality checks.

Each check is a callable that takes a DataFrame and returns a
:class:`QualityCheck` result. The :func:`run_checks` helper aggregates the
results into a :class:`DataQualityReport`; if any check fails, it raises
:class:`DataQualityError` so the orchestrator can fail the DAG hard.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Callable, Iterable

import pandas as pd

from src.logger import get_logger

log = get_logger(__name__)


class DataQualityError(Exception):
    """Raised when one or more quality checks fail."""


@dataclass(frozen=True)
class QualityCheck:
    """Result of a single quality check."""

    name: str
    passed: bool
    severity: str  # "error" | "warning"
    message: str
    metric: float | int | None = None


@dataclass
class DataQualityReport:
    """Aggregated report from running multiple checks."""

    dataset: str
    row_count: int
    results: list[QualityCheck] = field(default_factory=list)

    @property
    def failed(self) -> list[QualityCheck]:
        return [r for r in self.results if not r.passed and r.severity == "error"]

    @property
    def warnings(self) -> list[QualityCheck]:
        return [r for r in self.results if not r.passed and r.severity == "warning"]

    @property
    def is_ok(self) -> bool:
        return not self.failed

    def summary(self) -> str:
        return (
            f"[{self.dataset}] {len(self.results)} checks "
            f"({len(self.failed)} failed, {len(self.warnings)} warnings) "
            f"over {self.row_count:,} rows"
        )


# ---------------------------------------------------------------------------
# Built-in checks
# ---------------------------------------------------------------------------
def check_not_empty(min_rows: int = 1) -> Callable[[pd.DataFrame], QualityCheck]:
    """Fail if the DataFrame has fewer than ``min_rows`` rows."""

    def _inner(df: pd.DataFrame) -> QualityCheck:
        ok = len(df) >= min_rows
        return QualityCheck(
            name="not_empty",
            passed=ok,
            severity="error",
            message=f"Got {len(df)} rows, expected ≥ {min_rows}",
            metric=len(df),
        )

    return _inner


def check_no_nulls(columns: Iterable[str], max_null_pct: float = 0.0) -> Callable[[pd.DataFrame], QualityCheck]:
    """Fail if any of ``columns`` has > ``max_null_pct`` proportion of nulls."""

    cols = list(columns)

    def _inner(df: pd.DataFrame) -> QualityCheck:
        if df.empty:
            return QualityCheck(
                name=f"no_nulls[{','.join(cols)}]",
                passed=True,
                severity="error",
                message="empty dataframe — skipping null check",
                metric=0,
            )
        present = [c for c in cols if c in df.columns]
        missing = [c for c in cols if c not in df.columns]
        if missing:
            return QualityCheck(
                name=f"no_nulls[{','.join(cols)}]",
                passed=False,
                severity="error",
                message=f"columns missing from dataframe: {missing}",
            )
        worst = max((df[c].isna().mean() for c in present), default=0.0)
        ok = worst <= max_null_pct
        return QualityCheck(
            name=f"no_nulls[{','.join(cols)}]",
            passed=ok,
            severity="error",
            message=f"max null ratio {worst:.4f} (threshold {max_null_pct})",
            metric=worst,
        )

    return _inner


def check_unique(columns: Iterable[str]) -> Callable[[pd.DataFrame], QualityCheck]:
    """Fail if the combination of ``columns`` has duplicates."""

    cols = list(columns)

    def _inner(df: pd.DataFrame) -> QualityCheck:
        if df.empty:
            return QualityCheck(
                name=f"unique[{','.join(cols)}]",
                passed=True,
                severity="error",
                message="empty dataframe — skipping uniqueness check",
            )
        missing = [c for c in cols if c not in df.columns]
        if missing:
            return QualityCheck(
                name=f"unique[{','.join(cols)}]",
                passed=False,
                severity="error",
                message=f"columns missing from dataframe: {missing}",
            )
        dup_count = int(df.duplicated(subset=cols).sum())
        ok = dup_count == 0
        return QualityCheck(
            name=f"unique[{','.join(cols)}]",
            passed=ok,
            severity="error",
            message=f"found {dup_count} duplicate rows over {cols}",
            metric=dup_count,
        )

    return _inner


def check_value_in_set(column: str, allowed: Iterable[str]) -> Callable[[pd.DataFrame], QualityCheck]:
    """Fail if ``column`` contains any value outside ``allowed``."""

    allowed_set = set(allowed)

    def _inner(df: pd.DataFrame) -> QualityCheck:
        if df.empty or column not in df.columns:
            return QualityCheck(
                name=f"in_set[{column}]",
                passed=column in df.columns,
                severity="error",
                message=f"column {column!r} not present" if column not in df.columns else "empty",
            )
        bad = ~df[column].isin(allowed_set)
        bad_count = int(bad.sum())
        ok = bad_count == 0
        sample = df.loc[bad, column].head(5).tolist()
        return QualityCheck(
            name=f"in_set[{column}]",
            passed=ok,
            severity="error",
            message=f"{bad_count} rows with disallowed values; samples: {sample}",
            metric=bad_count,
        )

    return _inner


def check_range(
    column: str, *, min_value: float | None = None, max_value: float | None = None
) -> Callable[[pd.DataFrame], QualityCheck]:
    """Fail if numeric ``column`` falls outside ``[min_value, max_value]``."""

    def _inner(df: pd.DataFrame) -> QualityCheck:
        if df.empty or column not in df.columns:
            return QualityCheck(
                name=f"range[{column}]",
                passed=column in df.columns,
                severity="error",
                message=f"column {column!r} not present" if column not in df.columns else "empty",
            )
        col = pd.to_numeric(df[column], errors="coerce")
        bad = pd.Series(False, index=col.index)
        if min_value is not None:
            bad |= col < min_value
        if max_value is not None:
            bad |= col > max_value
        bad_count = int(bad.sum())
        ok = bad_count == 0
        return QualityCheck(
            name=f"range[{column}]",
            passed=ok,
            severity="error",
            message=(
                f"{bad_count} rows outside [{min_value}, {max_value}]"
            ),
            metric=bad_count,
        )

    return _inner


def check_referential_integrity(
    column: str, reference_values: Iterable[str], severity: str = "error"
) -> Callable[[pd.DataFrame], QualityCheck]:
    """Fail if ``column`` contains values not present in ``reference_values``."""

    ref = set(reference_values)

    def _inner(df: pd.DataFrame) -> QualityCheck:
        if df.empty or column not in df.columns:
            return QualityCheck(
                name=f"fk[{column}]",
                passed=column in df.columns,
                severity=severity,
                message=f"column {column!r} not present" if column not in df.columns else "empty",
            )
        missing_mask = ~df[column].astype(str).isin(ref)
        missing_count = int(missing_mask.sum())
        return QualityCheck(
            name=f"fk[{column}]",
            passed=missing_count == 0,
            severity=severity,
            message=f"{missing_count} unmatched values in {column!r}",
            metric=missing_count,
        )

    return _inner


# ---------------------------------------------------------------------------
# Runner
# ---------------------------------------------------------------------------
def run_checks(
    dataset: str,
    df: pd.DataFrame,
    checks: Iterable[Callable[[pd.DataFrame], QualityCheck]],
    raise_on_failure: bool = True,
) -> DataQualityReport:
    """Run all checks and return a report.

    Parameters
    ----------
    dataset
        Logical name of the dataset under test (used in logs/errors).
    df
        DataFrame to validate.
    checks
        Iterable of single-arg callables returning a :class:`QualityCheck`.
    raise_on_failure
        When ``True`` (default), raises :class:`DataQualityError` if any
        check has ``severity == "error"`` and ``passed is False``.

    Returns
    -------
    DataQualityReport
    """
    report = DataQualityReport(dataset=dataset, row_count=len(df))
    for check in checks:
        result = check(df)
        report.results.append(result)
        emoji = "✅" if result.passed else ("⚠️" if result.severity == "warning" else "❌")
        log.info("%s [%s] %s — %s", emoji, dataset, result.name, result.message)

    log.info(report.summary())

    if raise_on_failure and report.failed:
        failed_names = ", ".join(r.name for r in report.failed)
        raise DataQualityError(
            f"Dataset {dataset!r} failed {len(report.failed)} checks: {failed_names}"
        )
    return report
