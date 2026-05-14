"""Postgres Upsert Operator.

Reads a transformed DataFrame from XCom and performs an idempotent
``INSERT … ON CONFLICT DO UPDATE`` into the target warehouse table.
"""

from __future__ import annotations

import json
import logging
from typing import Any, Sequence

import pandas as pd
from airflow.models import BaseOperator
from airflow.utils.context import Context

from plugins.hooks.postgres_warehouse_hook import PostgresWarehouseHook

log = logging.getLogger(__name__)


class PostgresUpsertOperator(BaseOperator):
    """Upsert XCom DataFrame into a PostgreSQL warehouse table.

    Parameters
    ----------
    table
        Target table name (without schema prefix).
    conflict_columns
        Columns forming the unique constraint for conflict resolution.
    source_task_id
        ``task_id`` of the upstream task that pushed the transformed DataFrame.
    source_xcom_key
        XCom key. Defaults to ``source_task_id``.
    update_columns
        Columns to set on conflict. Defaults to all non-conflict columns.
    schema
        Postgres schema. Default ``public``.
    conn_id
        Airflow connection ID for the warehouse.
    chunk_size
        Rows per INSERT batch.
    date_columns
        Column names that should be parsed back as dates from JSON.
    """

    template_fields = ("table", "schema")
    ui_color = "#e8f5e9"

    def __init__(
        self,
        table: str,
        conflict_columns: list[str],
        source_task_id: str,
        source_xcom_key: str | None = None,
        update_columns: list[str] | None = None,
        schema: str = "public",
        conn_id: str = "warehouse_postgres",
        chunk_size: int = 5_000,
        date_columns: list[str] | None = None,
        **kwargs: Any,
    ) -> None:
        super().__init__(**kwargs)
        self.table = table
        self.conflict_columns = conflict_columns
        self.source_task_id = source_task_id
        self.source_xcom_key = source_xcom_key or source_task_id
        self.update_columns = update_columns
        self.schema = schema
        self.conn_id = conn_id
        self.chunk_size = chunk_size
        self.date_columns = date_columns or []

    def execute(self, context: Context) -> int:
        ti = context["ti"]
        raw = ti.xcom_pull(task_ids=self.source_task_id, key=self.source_xcom_key)

        if raw is None:
            raise ValueError(
                f"PostgresUpsertOperator: no XCom from '{self.source_task_id}' "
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

        for col in self.date_columns:
            if col in df.columns:
                df[col] = pd.to_datetime(df[col], errors="coerce").dt.date

        log.info(
            "Loading %d rows into %s.%s (conflict on %s)",
            len(df),
            self.schema,
            self.table,
            self.conflict_columns,
        )

        hook = PostgresWarehouseHook(warehouse_conn_id=self.conn_id)
        rows_loaded = hook.upsert_dataframe(
            df=df,
            table=self.table,
            conflict_columns=self.conflict_columns,
            update_columns=self.update_columns,
            schema=self.schema,
            chunk_size=self.chunk_size,
        )

        log.info("Upserted %d rows into %s.%s", rows_loaded, self.schema, self.table)
        return rows_loaded
