"""CSV Extract Operator.

Reads one CSV file, runs an extraction-time quality check, then pushes the
resulting JSON-serialised DataFrame to XCom so downstream tasks can consume it
without touching the filesystem directly.
"""

from __future__ import annotations

import logging
from pathlib import Path
from typing import Any, Mapping

import pandas as pd
from airflow.models import BaseOperator
from airflow.utils.context import Context

log = logging.getLogger(__name__)

# XCom size guard — warn if serialised payload exceeds this (bytes).
_XCOM_SIZE_WARN = 50 * 1024 * 1024  # 50 MB


class CSVExtractOperator(BaseOperator):
    """Extract a CSV file and push the DataFrame to XCom.

    Parameters
    ----------
    filepath_template
        Path to the CSV file. Supports Airflow Jinja templates
        (e.g. ``/data/raw/orders_{{ ds }}.csv``).
    required_columns
        Columns that must exist in the CSV. Missing columns raise immediately.
    dtypes
        Optional mapping of column name → pandas dtype.
    parse_dates
        Optional list of columns to parse as ``datetime``.
    xcom_key
        XCom key under which the DataFrame (as JSON) is pushed.
        Defaults to the task's ``task_id``.
    encoding
        CSV file encoding. Default ``utf-8``.
    """

    template_fields = ("filepath_template",)
    ui_color = "#e8f0fe"

    def __init__(
        self,
        filepath_template: str,
        required_columns: list[str],
        dtypes: Mapping[str, str] | None = None,
        parse_dates: list[str] | None = None,
        xcom_key: str | None = None,
        encoding: str = "utf-8",
        **kwargs: Any,
    ) -> None:
        super().__init__(**kwargs)
        if not required_columns:
            raise ValueError("required_columns must be non-empty")
        self.filepath_template = filepath_template
        self.required_columns = list(required_columns)
        self.dtypes = dict(dtypes) if dtypes else None
        self.parse_dates = list(parse_dates) if parse_dates else None
        self.xcom_key = xcom_key
        self.encoding = encoding

    def execute(self, context: Context) -> str:
        """Read the CSV, validate columns, push to XCom, return XCom key."""
        path = Path(self.filepath_template)

        if not path.exists():
            raise FileNotFoundError(
                f"CSVExtractOperator: source file not found: {path}\n"
                "Run  python data/generate_sample_data.py  first."
            )

        size_kb = path.stat().st_size / 1024
        log.info("Extracting %s (%.1f KB)", path.name, size_kb)

        try:
            df = pd.read_csv(
                path,
                dtype=self.dtypes,
                parse_dates=self.parse_dates,
                encoding=self.encoding,
                low_memory=False,
            )
        except pd.errors.EmptyDataError as exc:
            raise ValueError(f"CSV is empty: {path}") from exc

        missing = [c for c in self.required_columns if c not in df.columns]
        if missing:
            raise ValueError(
                f"CSV {path.name} missing required columns: {missing}. "
                f"Found: {list(df.columns)}"
            )

        log.info("Extracted %d rows × %d cols from %s", len(df), len(df.columns), path.name)

        json_payload = df.to_json(orient="records", date_format="iso", default_handler=str)

        payload_size = len(json_payload.encode("utf-8"))
        if payload_size > _XCOM_SIZE_WARN:
            log.warning(
                "XCom payload for %s is %.1f MB — consider chunking for large datasets",
                path.name,
                payload_size / 1024 / 1024,
            )

        xcom_key = self.xcom_key or self.task_id
        context["ti"].xcom_push(key=xcom_key, value=json_payload)
        log.info("Pushed %d rows to XCom key '%s'", len(df), xcom_key)
        return xcom_key
