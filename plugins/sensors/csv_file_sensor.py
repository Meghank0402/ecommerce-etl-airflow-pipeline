"""CSV File Sensor.

Waits until the expected source CSV files exist on the shared volume before
allowing downstream extraction tasks to proceed.
"""

from __future__ import annotations

import logging
import os
from pathlib import Path

from airflow.sensors.base import BaseSensorOperator
from airflow.utils.context import Context

log = logging.getLogger(__name__)


class CSVFileSensor(BaseSensorOperator):
    """Poke a directory until all required CSV files are present.

    Parameters
    ----------
    data_dir
        Filesystem path to the directory containing raw CSV files.
    filenames
        List of filename strings (relative to ``data_dir``) that must
        exist before the sensor succeeds.
    min_size_bytes
        Optional minimum file size. Files smaller than this are treated as
        absent (guards against partially written files).
    """

    template_fields = ("data_dir",)
    ui_color = "#e8f7e0"

    def __init__(
        self,
        data_dir: str,
        filenames: list[str],
        min_size_bytes: int = 1,
        **kwargs: object,
    ) -> None:
        super().__init__(**kwargs)
        if not filenames:
            raise ValueError("filenames must be non-empty")
        self.data_dir = data_dir
        self.filenames = list(filenames)
        self.min_size_bytes = min_size_bytes

    def poke(self, context: Context) -> bool:
        missing: list[str] = []
        for fname in self.filenames:
            fpath = Path(self.data_dir) / fname
            if not fpath.exists():
                missing.append(fname)
                continue
            size = fpath.stat().st_size
            if size < self.min_size_bytes:
                missing.append(f"{fname} (size {size} < {self.min_size_bytes})")

        if missing:
            log.info(
                "CSVFileSensor: waiting for %d file(s): %s",
                len(missing),
                ", ".join(missing),
            )
            return False

        log.info(
            "CSVFileSensor: all %d file(s) present in %s",
            len(self.filenames),
            self.data_dir,
        )
        return True
