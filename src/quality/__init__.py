"""Data-quality gates."""

from src.quality.checks import (
    DataQualityError,
    DataQualityReport,
    QualityCheck,
    run_checks,
)

__all__ = [
    "DataQualityError",
    "DataQualityReport",
    "QualityCheck",
    "run_checks",
]
