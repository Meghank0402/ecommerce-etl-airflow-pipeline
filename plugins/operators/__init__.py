"""Custom Airflow operators."""

from plugins.operators.csv_extract_operator import CSVExtractOperator
from plugins.operators.data_quality_operator import DataQualityOperator
from plugins.operators.postgres_upsert_operator import PostgresUpsertOperator

__all__ = ["CSVExtractOperator", "DataQualityOperator", "PostgresUpsertOperator"]
