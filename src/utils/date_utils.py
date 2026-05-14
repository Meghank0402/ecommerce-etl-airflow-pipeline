"""Date utilities used across the pipeline.

The warehouse stores dates as integer surrogate keys in the form ``YYYYMMDD``
(e.g. ``20260514``). This keeps the fact tables compact while remaining
human-readable.
"""

from __future__ import annotations

from datetime import date, datetime, timedelta
from typing import Iterable

import pandas as pd


def to_date_key(d: date | datetime | str | pd.Timestamp) -> int:
    """Convert any common date-like value into an integer ``YYYYMMDD`` key.

    Parameters
    ----------
    d
        A date, datetime, ISO-8601 string, or pandas Timestamp.

    Returns
    -------
    int
        The date in ``YYYYMMDD`` form (e.g. ``20260514``).

    Raises
    ------
    ValueError
        If the value cannot be parsed as a date.
    """
    if isinstance(d, str):
        d = datetime.fromisoformat(d)
    if isinstance(d, pd.Timestamp):
        d = d.to_pydatetime()
    if isinstance(d, datetime):
        d = d.date()
    if not isinstance(d, date):
        raise ValueError(f"Unsupported date type: {type(d)!r}")
    return d.year * 10_000 + d.month * 100 + d.day


def daterange(start: date, end: date) -> Iterable[date]:
    """Yield each date in ``[start, end]`` inclusive."""
    if end < start:
        raise ValueError("end date must be >= start date")
    current = start
    while current <= end:
        yield current
        current += timedelta(days=1)


def generate_date_dimension(start: date, end: date) -> pd.DataFrame:
    """Build a fully-populated date dimension between two dates (inclusive).

    The resulting DataFrame matches the ``dim_date`` table schema and includes
    common analytical attributes (day-of-week, quarter, fiscal week, etc.).
    """
    rows = []
    for d in daterange(start, end):
        rows.append(
            {
                "date_key": to_date_key(d),
                "full_date": d,
                "day": d.day,
                "month": d.month,
                "month_name": d.strftime("%B"),
                "quarter": (d.month - 1) // 3 + 1,
                "year": d.year,
                "day_of_week": d.isoweekday(),
                "day_name": d.strftime("%A"),
                "week_of_year": int(d.strftime("%V")),
                "is_weekend": d.isoweekday() >= 6,
            }
        )
    return pd.DataFrame(rows)
