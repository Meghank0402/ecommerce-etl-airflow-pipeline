"""CSV extraction layer.

The :class:`CSVExtractor` provides a thin, well-tested wrapper around
``pandas.read_csv`` that:

* validates that required columns are present
* coerces dtypes early (so transformations don't silently degrade)
* logs row counts and file sizes for observability
* fails loudly on malformed files rather than producing partial DataFrames
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Mapping

import pandas as pd

from src.logger import get_logger

log = get_logger(__name__)


@dataclass(frozen=True)
class ExtractResult:
    """Outcome of a single CSV extraction."""

    source_path: Path
    row_count: int
    column_count: int
    bytes_read: int
    dataframe: pd.DataFrame


class CSVExtractor:
    """Read CSV files into typed pandas DataFrames.

    Parameters
    ----------
    required_columns
        Columns that MUST be present in the file. Missing columns raise.
    dtypes
        Optional mapping of column name → pandas dtype string.
    parse_dates
        Optional list of columns to parse as dates.
    encoding
        File encoding (default ``utf-8``).
    """

    def __init__(
        self,
        required_columns: list[str],
        dtypes: Mapping[str, str] | None = None,
        parse_dates: list[str] | None = None,
        encoding: str = "utf-8",
    ) -> None:
        if not required_columns:
            raise ValueError("required_columns must be non-empty")
        self.required_columns = list(required_columns)
        self.dtypes = dict(dtypes) if dtypes else None
        self.parse_dates = list(parse_dates) if parse_dates else None
        self.encoding = encoding

    def extract(self, path: str | Path) -> ExtractResult:
        """Read ``path`` and return an :class:`ExtractResult`.

        Raises
        ------
        FileNotFoundError
            If the CSV file does not exist.
        ValueError
            If a required column is missing or the file is empty.
        """
        source_path = Path(path)
        if not source_path.exists():
            raise FileNotFoundError(f"CSV not found: {source_path}")

        size = source_path.stat().st_size
        log.info("Reading CSV %s (%.1f KB)", source_path.name, size / 1024)

        try:
            df = pd.read_csv(
                source_path,
                dtype=self.dtypes,
                parse_dates=self.parse_dates,
                encoding=self.encoding,
                low_memory=False,
            )
        except pd.errors.EmptyDataError as exc:
            raise ValueError(f"CSV is empty: {source_path}") from exc
        except pd.errors.ParserError as exc:
            raise ValueError(f"Malformed CSV {source_path}: {exc}") from exc

        missing = [c for c in self.required_columns if c not in df.columns]
        if missing:
            raise ValueError(
                f"CSV {source_path.name} is missing required columns: {missing}. "
                f"Found columns: {list(df.columns)}"
            )

        log.info(
            "Extracted %s — %d rows × %d cols",
            source_path.name,
            len(df),
            len(df.columns),
        )
        return ExtractResult(
            source_path=source_path,
            row_count=len(df),
            column_count=len(df.columns),
            bytes_read=size,
            dataframe=df,
        )
