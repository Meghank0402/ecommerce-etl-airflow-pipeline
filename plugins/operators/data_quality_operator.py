"""Data Quality Operator.

Pulls a DataFrame from XCom, runs a configurable suite of quality checks,
and either passes the task or fails the DAG depending on severity.
"""

from __future__ import annotations

import json
import logging
from typing import Any, Callable

import pandas as pd
from airflow.models import BaseOperator
from airflow.utils.context import Context

from src.quality.checks import (
    DataQualityError,
    QualityCheck,
    check_no_nulls,
    check_not_empty,
    check_unique,
    run_checks,
)

log = logging.getLogger(__name__)


class DataQualityOperator(BaseOperator):
    """Run data-quality checks against an XCom DataFrame.

    Parameters
    ----------
    dataset_name
        Human-readable name for the dataset (used in logs and error messages).
    source_task_id
        ``task_id`` of the upstream task that pushed the DataFrame to XCom.
    source_xcom_key
        XCom key used by the upstream task. Defaults to ``source_task_id``.
    checks
        List of callables that each accept a ``pd.DataFrame`` and return a
        :class:`~src.quality.checks.QualityCheck`.  If ``None``, a default
        suite is applied (not-empty, no nulls on all columns, unique PK).
    pk_column
        Primary-key column for the default uniqueness check (required when
        ``checks`` is ``None``).
    required_columns
        Columns that must be non-null in the default check suite.
    raise_on_failure
        If ``True`` (default) a failed check raises and fails the task.
    """

    template_fields = ("source_task_id",)
    ui_color = "#fff3e0"

    def __init__(
        self,
        dataset_name: str,
        source_task_id: str,
        source_xcom_key: str | None = None,
        checks: list[Callable[[pd.DataFrame], QualityCheck]] | None = None,
        pk_column: str | None = None,
        required_columns: list[str] | None = None,
        raise_on_failure: bool = True,
        **kwargs: Any,
    ) -> None:
        super().__init__(**kwargs)
        self.dataset_name = dataset_name
        self.source_task_id = source_task_id
        self.source_xcom_key = source_xcom_key or source_task_id
        self.custom_checks = checks
        self.pk_column = pk_column
        self.required_columns = required_columns or []
        self.raise_on_failure = raise_on_failure

    def _build_default_checks(
        self,
    ) -> list[Callable[[pd.DataFrame], QualityCheck]]:
        suite: list[Callable[[pd.DataFrame], QualityCheck]] = [check_not_empty(min_rows=1)]
        if self.required_columns:
            suite.append(check_no_nulls(self.required_columns))
        if self.pk_column:
            suite.append(check_unique([self.pk_column]))
        return suite

    def execute(self, context: Context) -> dict[str, Any]:
        ti = context["ti"]
        raw = ti.xcom_pull(task_ids=self.source_task_id, key=self.source_xcom_key)

        if raw is None:
            raise ValueError(
                f"DataQualityOperator: no XCom value from task '{self.source_task_id}' "
                f"key '{self.source_xcom_key}'"
            )

        if isinstance(raw, str):
            records = json.loads(raw)
            df = pd.DataFrame(records)
        elif isinstance(raw, list):
            df = pd.DataFrame(raw)
        elif isinstance(raw, pd.DataFrame):
            df = raw
        else:
            raise TypeError(f"Unexpected XCom type: {type(raw)}")

        checks = self.custom_checks or self._build_default_checks()

        try:
            report = run_checks(
                dataset=self.dataset_name,
                df=df,
                checks=checks,
                raise_on_failure=self.raise_on_failure,
            )
        except DataQualityError as exc:
            log.error("Data quality gate FAILED for %s: %s", self.dataset_name, exc)
            raise

        summary = {
            "dataset": self.dataset_name,
            "row_count": report.row_count,
            "checks_run": len(report.results),
            "checks_failed": len(report.failed),
            "checks_warned": len(report.warnings),
            "passed": report.is_ok,
        }
        log.info("Quality report: %s", summary)
        return summary
